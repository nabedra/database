use crate::ExactCount;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use std::fmt;

const FIRST_WIDE: &str = "18446744073709551616";

/// An exact query limit. Wide decimal input stays in decimal so admission does
/// not spend superlinear time converting a request-sized integer to binary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryLimit(Repr);

#[derive(Clone, Debug, Eq, PartialEq)]
enum Repr {
    Small(u64),
    Wide(String),
}

impl QueryLimit {
    /// Parse the canonical decimal digits of a nonnegative integer.
    pub fn from_decimal(text: &str) -> Result<Self, &'static str> {
        if text.is_empty()
            || (text.len() > 1 && text.starts_with('0'))
            || !text.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err("limit must be null or a nonnegative integer");
        }
        Ok(match text.parse::<u64>() {
            Ok(word) => Self::from(word),
            Err(_) => Self(Repr::Wide(text.to_owned())),
        })
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self.0 {
            Repr::Small(word) => Some(word),
            Repr::Wide(_) => None,
        }
    }

    pub fn is_zero(&self) -> bool {
        self.as_u64() == Some(0)
    }

    pub fn cap_count(&self, count: ExactCount) -> ExactCount {
        match &self.0 {
            Repr::Small(limit) => count.min((*limit).into()),
            Repr::Wide(limit) if count.as_u64().is_none() => {
                let digits = count.to_string();
                if (digits.len(), &digits) > (limit.len(), limit) {
                    limit.parse().expect("validated decimal query limit")
                } else {
                    count
                }
            }
            Repr::Wide(_) => count,
        }
    }

    /// Consume one matching row, returning false if the limit was exhausted.
    pub fn take_one(&mut self) -> bool {
        match &mut self.0 {
            Repr::Small(0) => return false,
            Repr::Small(word) => *word -= 1,
            Repr::Wide(digits) if digits.as_str() == FIRST_WIDE => self.0 = Repr::Small(u64::MAX),
            Repr::Wide(digits) => {
                let pivot = digits
                    .bytes()
                    .rposition(|digit| digit != b'0')
                    .expect("positive limit");
                let len = digits.len();
                let digit = char::from(digits.as_bytes()[pivot] - 1);
                digits.truncate(pivot);
                if pivot != 0 || digit != '0' {
                    digits.push(digit);
                }
                digits.extend(std::iter::repeat_n('9', len - pivot - 1));
            }
        }
        true
    }
}

impl From<u64> for QueryLimit {
    fn from(word: u64) -> Self {
        Self(Repr::Small(word))
    }
}

impl fmt::Display for QueryLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Repr::Small(word) => word.fmt(f),
            Repr::Wide(digits) => f.write_str(digits),
        }
    }
}

impl Serialize for QueryLimit {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match &self.0 {
            Repr::Small(word) => serializer.serialize_u64(*word),
            Repr::Wide(digits) => RawValue::from_string(digits.clone())
                .map_err(serde::ser::Error::custom)?
                .serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for QueryLimit {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = Box::<RawValue>::deserialize(deserializer)?;
        Self::from_decimal(raw.get().trim()).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_limit_is_round_tripped_as_an_integer_and_compared_exactly() {
        let total = ExactCount::from(u64::MAX) + &ExactCount::from(2);
        for (literal, expected) in [
            ("18446744073709551615", "18446744073709551615"),
            (FIRST_WIDE, FIRST_WIDE),
            ("18446744073709551618", "18446744073709551617"),
        ] {
            let limit: QueryLimit = serde_json::from_str(literal).unwrap();
            assert_eq!(serde_json::to_string(&limit).unwrap(), literal);
            assert_eq!(serde_json::to_value(&limit).unwrap().to_string(), literal);
            assert_eq!(limit.cap_count(total.clone()).to_string(), expected);
        }
        let huge = "9".repeat(4096);
        let limit: QueryLimit = serde_json::from_str(&huge).unwrap();
        assert_eq!(limit.cap_count(total.clone()), total);
        assert_eq!(serde_json::to_string(&limit).unwrap(), huge);
        for bad in [
            "-0",
            "1.5",
            "1e10",
            "\"4\"",
            r#"{"$serde_json::private::RawValue":"12"}"#,
        ] {
            assert!(serde_json::from_str::<QueryLimit>(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn wide_limits_borrow_digits_and_recover_the_small_representation() {
        for (start, remaining) in [
            (FIRST_WIDE, "18446744073709551615"),
            ("10000000000000000000001", "10000000000000000000000"),
            ("10000000000000000000000", "9999999999999999999999"),
            ("1", "0"),
        ] {
            let mut limit = QueryLimit::from_decimal(start).unwrap();
            assert!(limit.take_one());
            assert_eq!(limit.to_string(), remaining);
            assert_eq!(limit.as_u64(), remaining.parse().ok());
        }
        assert!(!QueryLimit::from(0).take_one());
    }
}
