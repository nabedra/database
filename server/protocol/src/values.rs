//! The text form of values, exact in both directions, and a reader for JSON columns.
//!
//! Decimals, dates and timestamps are text, bytes are base64, and a float that JSON has no number
//! for is `"NaN"`, `"Infinity"` or `"-Infinity"`. Nothing here knows the machine's time zone.
use crate::{
    protocol::Scalar,
    types::{ColumnType, Typed, shorten},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::value::RawValue;
use std::{borrow::Cow, fmt::Write};

pub const MIN_DATE: i32 = -719_162; // 0001-01-01
pub const MAX_DATE: i32 = 2_932_896; // 9999-12-31
pub const MICROS_PER_DAY: i64 = 86_400_000_000;
pub const MIN_TIMESTAMP: i64 = MIN_DATE as i64 * MICROS_PER_DAY;
pub const MAX_TIMESTAMP: i64 = (MAX_DATE as i64 + 1) * MICROS_PER_DAY - 1;

/// What is wrong with one value. The caller adds the column and the row.
pub type ValueResult<T> = Result<T, String>;

fn civil_from_days(days: i32) -> (i32, u32, u32) {
    // Howard Hinnant's algorithm, on years that start in March.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe as i32 + era * 400 + i32::from(month <= 2), month, day)
}

fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i32> {
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let longest = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => 28 + u32::from(leap),
        _ => return None,
    };
    if !(1..=9999).contains(&year) || !(1..=longest).contains(&day) {
        return None;
    }
    let y = year - i32::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400) as u32;
    let doy = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe as i32 - 719_468)
}

fn digits(text: &[u8]) -> Option<u32> {
    text.iter().try_fold(0u32, |sum, byte| {
        byte.is_ascii_digit()
            .then(|| sum * 10 + u32::from(byte - b'0'))
    })
}

fn date_part(text: &[u8]) -> Option<i32> {
    if text.len() != 10 || text[4] != b'-' || text[7] != b'-' {
        return None;
    }
    days_from_civil(
        digits(&text[..4])? as i32,
        digits(&text[5..7])?,
        digits(&text[8..])?,
    )
}

pub fn parse_date(text: &str) -> ValueResult<i32> {
    date_part(text.as_bytes()).ok_or_else(|| {
        format!(
            "\"{}\" isn't a date. Dates are written 2026-12-22, from year 0001 to 9999",
            shorten(text)
        )
    })
}

pub fn parse_timestamp(text: &str) -> ValueResult<i64> {
    fn parse(text: &[u8]) -> Option<i64> {
        let (date, time) = text.split_at_checked(10)?;
        let time = time.strip_prefix(b"T")?.strip_suffix(b"Z")?;
        let (clock, fraction) = time.split_at_checked(8)?;
        if clock[2] != b':' || clock[5] != b':' {
            return None;
        }
        let (hour, minute, second) = (
            digits(&clock[..2])?,
            digits(&clock[3..5])?,
            digits(&clock[6..])?,
        );
        if hour > 23 || minute > 59 || second > 59 {
            return None;
        }
        let micros = match fraction.split_first() {
            None => 0,
            Some((b'.', fraction)) if (1..=6).contains(&fraction.len()) => {
                digits(fraction)? * 10u32.pow(6 - fraction.len() as u32)
            }
            _ => return None,
        };
        Some(
            i64::from(date_part(date)?) * MICROS_PER_DAY
                + i64::from(hour * 3600 + minute * 60 + second) * 1_000_000
                + i64::from(micros),
        )
    }
    parse(text.as_bytes()).ok_or_else(|| {
        format!(
            "\"{}\" isn't a timestamp. Timestamps are in UTC and written \
             2026-12-22T10:00:00.000000Z, from year 0001 to 9999",
            shorten(text)
        )
    })
}

/// Append `2026-12-22`. False when the year doesn't have four digits.
#[must_use]
pub fn write_date(days: i32, out: &mut impl Write) -> bool {
    if !(MIN_DATE..=MAX_DATE).contains(&days) {
        return false;
    }
    let (year, month, day) = civil_from_days(days);
    write!(out, "{year:04}-{month:02}-{day:02}").is_ok()
}

/// Append `2026-12-22T10:00:00.000000Z`. False when the year doesn't have four digits.
#[must_use]
pub fn write_timestamp(micros: i64, out: &mut impl Write) -> bool {
    let days = micros.div_euclid(MICROS_PER_DAY);
    let Ok(days) = i32::try_from(days) else {
        return false;
    };
    let rest = micros.rem_euclid(MICROS_PER_DAY);
    let (seconds, micros) = (rest / 1_000_000, rest % 1_000_000);
    write_date(days, out)
        && write!(
            out,
            "T{:02}:{:02}:{:02}.{micros:06}Z",
            seconds / 3600,
            seconds / 60 % 60,
            seconds % 60
        )
        .is_ok()
}

struct DecimalText<'a> {
    negative: bool,
    whole: &'a str,
    fraction: &'a str,
}

fn decimal_text(text: &str) -> ValueResult<DecimalText<'_>> {
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (whole, fraction) = match unsigned.split_once('.') {
        Some((whole, fraction)) if !fraction.is_empty() => (whole, fraction),
        None => (unsigned, ""),
        _ => ("", ""),
    };
    if whole.is_empty()
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return Err(format!(
            "\"{}\" isn't a decimal. Decimals are written 1234.50",
            shorten(text)
        ));
    }
    Ok(DecimalText {
        negative,
        whole: whole.trim_start_matches('0'),
        fraction,
    })
}

impl DecimalText<'_> {
    /// The digits as one number, with `scale` of them after the point.
    fn unscaled(&self, scale: usize) -> i128 {
        let value = self
            .whole
            .bytes()
            .chain(
                self.fraction
                    .bytes()
                    .chain(std::iter::repeat(b'0'))
                    .take(scale),
            )
            .fold(0i128, |sum, byte| sum * 10 + i128::from(byte - b'0'));
        if self.negative { -value } else { value }
    }
}

/// The value of a decimal column, without rounding. Zeros after the last digit are fine.
pub fn parse_decimal(text: &str, digits: u8, scale: u8) -> ValueResult<i128> {
    let parsed = decimal_text(text)?;
    let (digits, scale) = (usize::from(digits), usize::from(scale));
    let fraction = parsed.fraction.trim_end_matches('0');
    if fraction.len() > scale || parsed.whole.len() > digits - scale {
        return Err(format!(
            "{} doesn't fit in decimal({digits},{scale})",
            shorten(text)
        ));
    }
    Ok(parsed.unscaled(scale))
}

/// A decimal written in a query has the digits it is written with, as in PySpark.
pub fn parse_decimal_literal(text: &str) -> ValueResult<(i128, u8, u8)> {
    let parsed = decimal_text(text)?;
    let scale = parsed.fraction.len();
    let digits = if parsed.whole.is_empty() {
        // PySpark counts neither the zero before the point nor the zeros after it.
        scale.max(1)
    } else {
        parsed.whole.len() + scale
    };
    if digits > usize::from(crate::types::MAX_DECIMAL_DIGITS) {
        return Err(format!("{} has more than 38 digits", shorten(text)));
    }
    Ok((parsed.unscaled(scale), digits as u8, scale as u8))
}

pub fn write_decimal(value: i128, scale: u8, out: &mut impl Write) {
    let scale = usize::from(scale);
    let sign = if value < 0 { "-" } else { "" };
    let unsigned = value.unsigned_abs();
    let result = if scale == 0 {
        write!(out, "{sign}{unsigned}")
    } else {
        let unit = 10u128.pow(scale as u32);
        write!(out, "{sign}{}.{:0scale$}", unsigned / unit, unsigned % unit)
    };
    result.expect("writing to memory");
}

pub fn parse_bytes(text: &str) -> ValueResult<Vec<u8>> {
    STANDARD
        .decode(text)
        .map_err(|_| "the bytes aren't base64 with its padding".into())
}

pub fn write_bytes(value: &[u8], out: &mut String) {
    STANDARD.encode_string(value, out);
}

/// `NaN`, `Infinity` and `-Infinity`, which JSON has no number for.
pub fn float_word(value: f64) -> Option<&'static str> {
    if value.is_finite() {
        None
    } else if value.is_nan() {
        Some("NaN")
    } else if value > 0.0 {
        Some("Infinity")
    } else {
        Some("-Infinity")
    }
}

pub fn parse_float_word(text: &str) -> Option<f64> {
    Some(match text {
        "NaN" => f64::NAN,
        "Infinity" => f64::INFINITY,
        "-Infinity" => f64::NEG_INFINITY,
        _ => return None,
    })
}

/// A cursor over JSON whose syntax serde_json has already accepted, as in a `RawValue`. It reads
/// values where they are, so a column becomes an Arrow array without a tree in between.
#[derive(Clone, Copy)]
pub struct JsonCursor<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> JsonCursor<'a> {
    pub fn new(raw: &'a RawValue) -> Self {
        Self {
            text: raw.get(),
            at: 0,
        }
    }

    /// The next byte that isn't space, without taking it. Zero at the end.
    pub fn peek(&mut self) -> u8 {
        let bytes = self.text.as_bytes();
        while let Some(byte) = bytes.get(self.at) {
            if !matches!(byte, b' ' | b'\n' | b'\r' | b'\t') {
                return *byte;
            }
            self.at += 1;
        }
        0
    }

    pub fn take(&mut self, wanted: u8) -> bool {
        let found = self.peek() == wanted;
        self.at += usize::from(found);
        found
    }

    pub fn null(&mut self) -> bool {
        let found = self.peek() == b'n';
        if found {
            self.at += 4;
        }
        found
    }

    pub fn boolean(&mut self) -> ValueResult<bool> {
        match self.peek() {
            b't' => {
                self.at += 4;
                Ok(true)
            }
            b'f' => {
                self.at += 5;
                Ok(false)
            }
            _ => Err(self.unexpected("true or false")),
        }
    }

    /// The digits of a number, as they were written.
    pub fn number(&mut self) -> ValueResult<&'a str> {
        if !matches!(self.peek(), b'-' | b'0'..=b'9') {
            return Err(self.unexpected("a number"));
        }
        let start = self.at;
        let bytes = self.text.as_bytes();
        while matches!(
            bytes.get(self.at),
            Some(b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E')
        ) {
            self.at += 1;
        }
        Ok(&self.text[start..self.at])
    }

    pub fn string(&mut self) -> ValueResult<Cow<'a, str>> {
        if self.peek() != b'"' {
            return Err(self.unexpected("text"));
        }
        let start = self.at;
        let bytes = self.text.as_bytes();
        let mut escaped = false;
        self.at += 1;
        while let Some(byte) = bytes.get(self.at) {
            match byte {
                b'"' => break,
                b'\\' => {
                    escaped = true;
                    self.at += 2;
                }
                _ => self.at += 1,
            }
        }
        self.at += 1;
        if escaped {
            serde_json::from_str(&self.text[start..self.at])
                .map(Cow::Owned)
                .map_err(|_| "the text has an escape that isn't a character".into())
        } else {
            Ok(Cow::Borrowed(&self.text[start + 1..self.at - 1]))
        }
    }

    /// The text of the next value, whatever it is.
    pub fn skip(&mut self) -> &'a str {
        self.peek();
        let start = self.at;
        let bytes = self.text.as_bytes();
        let mut depth = 0usize;
        while let Some(byte) = bytes.get(self.at) {
            match byte {
                b'"' => {
                    self.at += 1;
                    while bytes.get(self.at).is_some_and(|byte| *byte != b'"') {
                        self.at += if bytes[self.at] == b'\\' { 2 } else { 1 };
                    }
                }
                b'[' | b'{' => depth += 1,
                b']' | b'}' if depth == 0 => break,
                b']' | b'}' => depth -= 1,
                b',' if depth == 0 => break,
                _ => {}
            }
            self.at += 1;
            if depth == 0 && matches!(bytes.get(self.at), None | Some(b',' | b']' | b'}')) {
                break;
            }
        }
        self.text[start..self.at].trim_end()
    }

    pub fn integer(&mut self, low: i64, high: i64) -> ValueResult<i64> {
        let mut ahead = *self;
        let text = self.number()?;
        match text.parse::<i64>() {
            Ok(value) if (low..=high).contains(&value) => Ok(value),
            _ if text.contains(['.', 'e', 'E']) => Err(ahead.unexpected("a whole number")),
            _ => Err(format!(
                "{} doesn't fit: the type goes from {low} to {high}",
                shorten(text)
            )),
        }
    }

    pub fn float(&mut self) -> ValueResult<f64> {
        let mut ahead = *self;
        if self.peek() == b'"' {
            return parse_float_word(&self.string()?).ok_or_else(|| {
                ahead.unexpected("a number, \"NaN\", \"Infinity\" or \"-Infinity\"")
            });
        }
        let text = self.number()?;
        // Parsing the text rounds correctly. serde_json's own floats can be one bit off.
        match text.parse::<f64>() {
            Ok(value) if value.is_finite() => Ok(value),
            _ => Err(format!("{} doesn't fit in a float", shorten(text))),
        }
    }

    pub fn unexpected(&mut self, wanted: &str) -> String {
        format!("{} isn't {wanted}", shorten(self.clone().skip()))
    }
}

/// Check one JSON value against a type, as `insert`, `update` and `upsert` bring them.
pub fn check_json(cursor: &mut JsonCursor<'_>, typed: &Typed) -> ValueResult<()> {
    if cursor.null() {
        return if typed.nullable {
            Ok(())
        } else {
            Err(format!("it is empty, and {} can't be", typed.ty))
        };
    }
    match &typed.ty {
        ColumnType::Utf8 => cursor.string().map(drop),
        ColumnType::Int64 => cursor.integer(i64::MIN, i64::MAX).map(drop),
        ColumnType::Int32 => cursor.integer(i32::MIN.into(), i32::MAX.into()).map(drop),
        ColumnType::Int16 => cursor.integer(i16::MIN.into(), i16::MAX.into()).map(drop),
        ColumnType::Int8 => cursor.integer(i8::MIN.into(), i8::MAX.into()).map(drop),
        ColumnType::Float64 => cursor.float().map(drop),
        ColumnType::Float32 => cursor.float32().map(drop),
        ColumnType::Bool => cursor.boolean().map(drop),
        ColumnType::Decimal { digits, scale } => {
            parse_decimal(&cursor.string()?, *digits, *scale).map(drop)
        }
        ColumnType::Date => parse_date(&cursor.string()?).map(drop),
        ColumnType::Timestamp => parse_timestamp(&cursor.string()?).map(drop),
        ColumnType::Bytes => parse_bytes(&cursor.string()?).map(drop),
        ColumnType::List(item) => cursor.items(|cursor| check_json(cursor, item)),
        ColumnType::Record(fields) => cursor.fields(fields, |cursor, index| match cursor {
            Some(cursor) => check_json(cursor, &fields[index].1),
            None => missing_field(&fields[index]),
        }),
    }
}

/// A field left out of a record is an empty one, when it can be empty.
pub fn missing_field((name, typed): &(String, Typed)) -> ValueResult<()> {
    if typed.nullable {
        Ok(())
    } else {
        Err(format!("the record lacks its field \"{name}\""))
    }
}

impl JsonCursor<'_> {
    pub fn float32(&mut self) -> ValueResult<f32> {
        let mut ahead = *self;
        if self.peek() == b'"' {
            return self.float().map(|value| value as f32);
        }
        // Straight from the text: going through 64 bits would round twice.
        match self.number()?.parse::<f32>() {
            Ok(value) if value.is_finite() => Ok(value),
            _ => Err(ahead.unexpected("a number that fits in float32")),
        }
    }

    pub fn items(&mut self, mut each: impl FnMut(&mut Self) -> ValueResult<()>) -> ValueResult<()> {
        if !self.take(b'[') {
            return Err(self.unexpected("a list"));
        }
        if self.take(b']') {
            return Ok(());
        }
        loop {
            each(self)?;
            if !self.take(b',') {
                self.take(b']');
                return Ok(());
            }
        }
    }

    /// Visit every field once, in the order of the type. `None` stands for one that isn't there.
    pub fn fields(
        &mut self,
        fields: &[(String, Typed)],
        mut each: impl FnMut(Option<&mut Self>, usize) -> ValueResult<()>,
    ) -> ValueResult<()> {
        if !self.take(b'{') {
            return Err(self.unexpected("a record"));
        }
        let mut found: Vec<Option<Self>> = vec![None; fields.len()];
        if !self.take(b'}') {
            loop {
                let name = self.string()?;
                self.take(b':');
                let index = fields
                    .iter()
                    .position(|(field, _)| *field == name)
                    .ok_or_else(|| format!("the record has no field \"{}\"", shorten(&name)))?;
                if found[index].replace(*self).is_some() {
                    return Err(format!("the record has \"{name}\" twice"));
                }
                self.skip();
                if !self.take(b',') {
                    self.take(b'}');
                    break;
                }
            }
        }
        for (index, value) in found.iter_mut().enumerate() {
            each(value.as_mut(), index)?;
        }
        Ok(())
    }
}

/// A value of a row against its column's type, neither of them empty.
pub fn check_scalar(value: &Scalar, ty: &ColumnType) -> Result<(), String> {
    let json;
    let json = match value {
        Scalar::Nested(json) => json,
        Scalar::Utf8(text) => {
            match ty {
                ColumnType::Utf8 => return Ok(()),
                ColumnType::Decimal { digits, scale } => {
                    return parse_decimal(text, *digits, *scale).map(drop);
                }
                ColumnType::Date => return parse_date(text).map(drop),
                ColumnType::Timestamp => return parse_timestamp(text).map(drop),
                ColumnType::Bytes => return parse_bytes(text).map(drop),
                _ => {}
            }
            json = serde_json::to_string(text).map_err(|error| error.to_string())?;
            &json
        }
        other => {
            json = serde_json::to_string(other).map_err(|error| error.to_string())?;
            &json
        }
    };
    let raw: &RawValue = serde_json::from_str(json).map_err(|error| error.to_string())?;
    check_json(&mut JsonCursor::new(raw), &ty.clone().with(false))
}

/// Bytes of the values inside a JSON value that `check_json` accepts: the length of each text and of
/// each `bytes`, and `width` for the rest.
pub fn json_value_bytes(
    cursor: &mut JsonCursor<'_>,
    ty: &ColumnType,
    width: &impl Fn(&ColumnType) -> usize,
) -> usize {
    if cursor.null() {
        return 0;
    }
    let mut sum = 0;
    match ty {
        ColumnType::Utf8 => sum = cursor.string().map_or(0, |text| text.len()),
        ColumnType::Bytes => {
            sum = cursor
                .string()
                .ok()
                .and_then(|text| parse_bytes(&text).ok())
                .map_or(0, |bytes| bytes.len());
        }
        ColumnType::List(item) => {
            let _ = cursor.items(|cursor| {
                sum += json_value_bytes(cursor, &item.ty, width);
                Ok(())
            });
        }
        ColumnType::Record(fields) => {
            let _ = cursor.fields(fields, |cursor, index| {
                sum += cursor.map_or(0, |cursor| {
                    json_value_bytes(cursor, &fields[index].1.ty, width)
                });
                Ok(())
            });
        }
        _ => {
            cursor.skip();
            sum = width(ty);
        }
    }
    sum
}
