use num_bigint::BigUint;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::{
    cmp::Ordering,
    fmt,
    ops::{Add, AddAssign},
    str::FromStr,
};

/// An exact nonnegative count with a word-sized, allocation-free fast path.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExactCount(Repr);

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Repr {
    Small(u64),
    Wide(BigUint),
}

impl ExactCount {
    pub const ZERO: Self = Self(Repr::Small(0));
    pub const ONE: Self = Self(Repr::Small(1));

    pub fn as_u64(&self) -> Option<u64> {
        match self.0 {
            Repr::Small(value) => Some(value),
            Repr::Wide(_) => None,
        }
    }

    pub fn is_zero(&self) -> bool {
        self.as_u64() == Some(0)
    }

    /// Round down this fraction of the count. The caller supplies a
    /// nonzero denominator and a numerator no larger than the denominator.
    pub fn proportional(&self, rank: u32, parts: u32) -> Self {
        assert!(parts != 0 && rank <= parts);
        match &self.0 {
            Repr::Small(value) => {
                let part = u128::from(*value) * u128::from(rank) / u128::from(parts);
                Self::from(part as u64)
            }
            Repr::Wide(value) => Self::from_big(value * u64::from(rank) / u64::from(parts)),
        }
    }

    /// Bytes in the heap-backed magnitude, rounded up to a 64-bit limb.
    pub fn heap_bytes(&self) -> u64 {
        match &self.0 {
            Repr::Small(_) => 0,
            Repr::Wide(value) => value.bits().div_ceil(64) * 8,
        }
    }

    pub fn checked_sub(&self, rhs: &Self) -> Option<Self> {
        if self < rhs {
            return None;
        }
        let value = match (&self.0, &rhs.0) {
            (Repr::Small(left), Repr::Small(right)) => Self::from(left - right),
            (Repr::Wide(left), Repr::Small(right)) => Self::from_big(left - *right),
            (Repr::Wide(left), Repr::Wide(right)) => Self::from_big(left - right),
            (Repr::Small(_), Repr::Wide(_)) => return None,
        };
        Some(value)
    }

    /// Decode an unsigned integer from its big-endian magnitude.
    pub fn from_be_bytes(bytes: &[u8]) -> Self {
        if bytes.len() <= 8 {
            let mut word = [0; 8];
            word[8 - bytes.len()..].copy_from_slice(bytes);
            Self::from(u64::from_be_bytes(word))
        } else {
            Self::from_big(BigUint::from_bytes_be(bytes))
        }
    }

    /// Encode the magnitude using the fewest big-endian bytes.
    pub fn to_be_bytes(&self) -> Vec<u8> {
        match &self.0 {
            Repr::Small(value) => {
                let bytes = value.to_be_bytes();
                bytes[(value.leading_zeros() as usize / 8).min(7)..].to_vec()
            }
            Repr::Wide(value) => value.to_bytes_be(),
        }
    }

    fn from_big(value: BigUint) -> Self {
        match u64::try_from(&value) {
            Ok(word) => Self::from(word),
            Err(_) => Self(Repr::Wide(value)),
        }
    }
}

impl Default for ExactCount {
    fn default() -> Self {
        Self::ZERO
    }
}

impl From<u64> for ExactCount {
    fn from(value: u64) -> Self {
        Self(Repr::Small(value))
    }
}

impl Ord for ExactCount {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.cmp(&other.0)
    }
}

impl PartialOrd for ExactCount {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl AddAssign<u64> for ExactCount {
    fn add_assign(&mut self, rhs: u64) {
        match &mut self.0 {
            Repr::Small(lhs) => {
                self.0 = match lhs.checked_add(rhs) {
                    Some(value) => Repr::Small(value),
                    None => Repr::Wide(BigUint::from(*lhs) + rhs),
                };
            }
            Repr::Wide(lhs) => *lhs += rhs,
        }
    }
}

impl AddAssign<&Self> for ExactCount {
    fn add_assign(&mut self, rhs: &Self) {
        match &rhs.0 {
            Repr::Small(rhs) => *self += *rhs,
            Repr::Wide(rhs) => match &mut self.0 {
                Repr::Small(lhs) => self.0 = Repr::Wide(rhs + *lhs),
                Repr::Wide(lhs) => *lhs += rhs,
            },
        }
    }
}

impl Add<&Self> for ExactCount {
    type Output = Self;

    fn add(mut self, rhs: &Self) -> Self {
        self += rhs;
        self
    }
}

impl fmt::Display for ExactCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Repr::Small(value) => value.fmt(f),
            Repr::Wide(value) => value.fmt(f),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParseExactCountError;

impl fmt::Display for ParseExactCountError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("expected a canonical nonnegative decimal integer")
    }
}

impl std::error::Error for ParseExactCountError {}

impl FromStr for ExactCount {
    type Err = ParseExactCountError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.is_empty()
            || (value.len() > 1 && value.starts_with('0'))
            || !value.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(ParseExactCountError);
        }
        if let Ok(word) = value.parse::<u64>() {
            return Ok(Self::from(word));
        }
        BigUint::parse_bytes(value.as_bytes(), 10)
            .map(|value| Self(Repr::Wide(value)))
            .ok_or(ParseExactCountError)
    }
}

impl Serialize for ExactCount {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ExactCount {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct CountVisitor;

        impl de::Visitor<'_> for CountVisitor {
            type Value = ExactCount;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&ParseExactCountError, f)
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<ExactCount, E> {
                value.parse().map_err(E::custom)
            }
        }

        deserializer.deserialize_str(CountVisitor)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn widens_and_round_trips_units_across_integer_boundaries() {
        let cases = [
            0,
            u32::MAX as u64,
            1 << 32,
            (1 << 53) - 1,
            1 << 53,
            u64::MAX,
        ];
        for word in cases {
            let count = ExactCount::from(word);
            assert_eq!(count.as_u64(), Some(word));
            let encoded = serde_json::to_string(&count).unwrap();
            assert_eq!(encoded, format!("\"{word}\""));
            assert_eq!(serde_json::from_str::<ExactCount>(&encoded).unwrap(), count);
            assert_eq!(ExactCount::from_be_bytes(&count.to_be_bytes()), count);
        }
        let edge = ExactCount::from(u64::MAX);
        let mut wide = edge.clone() + &ExactCount::ONE;
        assert!(wide > edge);
        assert_eq!(wide.to_string(), "18446744073709551616");
        assert_eq!(wide.as_u64(), None);
        wide += &wide.clone();
        assert_eq!(wide.to_string(), "36893488147419103232");
        let encoded = serde_json::to_string(&wide).unwrap();
        assert_eq!(serde_json::from_str::<ExactCount>(&encoded).unwrap(), wide);
        assert_eq!(ExactCount::from_be_bytes(&wide.to_be_bytes()), wide);
    }

    #[test]
    fn rejects_noncanonical_decimal_wire_values() {
        for input in [
            "0", "1.5", "null", "\"\"", "\"01\"", "\"-1\"", "\"+1\"", "\" 1\"", "\"1e0\"", "\"１\"",
        ] {
            assert!(
                serde_json::from_str::<ExactCount>(input).is_err(),
                "{input}"
            );
        }
    }
}
