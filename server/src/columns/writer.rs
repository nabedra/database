//! What the system that wrote a Parquet file says about it besides its columns: which numbers are
//! something else, and which days are of the calendar that Spark used before its version 3.
use arrow_schema::{DataType, Field, Schema};
use base64::{Engine, prelude::BASE64_STANDARD};
use parquet::file::metadata::KeyValue;
use serde_json::Value;
use std::collections::HashMap;

const DAY: i64 = 86_400_000_000;
/// The first day of today's calendar, 1582-10-15. The day before it was 1582-10-04.
const FIRST_DAY: i32 = -141_427;
/// 1900-01-01. Since then every zone of Java's old clock agrees with its new one.
const SAME_CLOCK: i64 = -2_208_988_800_000_000;

/// The metadata of a file, which its writer chose.
pub(super) struct Writer<'a>(pub Option<&'a Vec<KeyValue>>);

impl<'a> Writer<'a> {
    fn get(&self, key: &str) -> Option<&'a str> {
        let mut all = self.0?.iter();
        let found = all.find(|one| one.key == key)?;
        Some(found.value.as_deref().unwrap_or_default())
    }

    /// Columns that Parquet has as numbers and that mean something there is no type for.
    pub fn odd_columns(&self) -> HashMap<String, String> {
        let mut odd = HashMap::new();
        if let Some(schema) = self.arrow() {
            for field in schema.fields() {
                if let Some(what) = arrow_meaning(field) {
                    odd.insert(field.name().clone(), what);
                }
            }
        }
        let json = |key| serde_json::from_str::<Value>(self.get(key)?).ok();
        if let Some(pandas) = json("pandas") {
            for column in pandas["columns"].as_array().into_iter().flatten() {
                let kind = column["numpy_type"].as_str().unwrap_or_default();
                let what = match kind {
                    _ if kind.starts_with("timedelta64") => "a duration",
                    _ if kind.starts_with("period") => "a period",
                    _ => continue,
                };
                let name = column["field_name"].as_str().or(column["name"].as_str());
                if let Some(name) = name {
                    odd.entry(name.to_owned())
                        .or_insert_with(|| what.to_owned());
                }
            }
        }
        if let Some(spark) = json("org.apache.spark.sql.parquet.row.metadata") {
            for field in spark["fields"].as_array().into_iter().flatten() {
                if let Some(name) = field["name"].as_str()
                    && has_interval(&field["type"])
                {
                    odd.insert(name.to_owned(), "an interval".to_owned());
                }
            }
        }
        odd
    }

    /// The Arrow schema that Arrow's writers add. One that can't be read says nothing.
    fn arrow(&self) -> Option<Schema> {
        let bytes = BASE64_STANDARD.decode(self.get("ARROW:schema")?).ok()?;
        let message = match bytes.strip_prefix(&[255; 4]) {
            Some(rest) => rest.get(4..)?,
            None => &bytes,
        };
        let message = arrow_ipc::root_as_message(message).ok()?;
        arrow_ipc::convert::try_fb_to_schema(message.header_as_schema()?).ok()
    }

    pub fn calendar(&self) -> Calendar {
        // Spark compares its versions the same way: before 3.0 it had the old calendar only.
        let version = self.get("org.apache.spark.version").and_then(|text| {
            let mut numbers = text.split('.').map(|part| part.parse::<u32>().ok());
            Some((numbers.next()??, numbers.next()??))
        });
        let before = |minor| version.is_some_and(|version| version < (3, minor));
        let says = |key| self.get(key).is_some();
        Calendar {
            old: before(0) || says("org.apache.spark.legacyDateTime"),
            old_96: before(1) || says("org.apache.spark.legacyINT96"),
            zone: self.get("org.apache.spark.timeZone").map(str::to_owned),
        }
    }
}

/// What an Arrow field is when its values are written as numbers that don't say so.
fn arrow_meaning(field: &Field) -> Option<String> {
    let ty = field.data_type();
    match field.extension_type_name() {
        Some("pandas.period") => return Some("a period".into()),
        Some(name) if ty.is_numeric() => return Some(format!("of Arrow's extension type {name}")),
        _ => {}
    }
    match ty {
        DataType::Duration(_) => Some("a duration".into()),
        DataType::Interval(_) => Some("an interval".into()),
        DataType::Dictionary(_, values) => arrow_meaning(&Field::new("", (**values).clone(), true)),
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _)
        | DataType::RunEndEncoded(_, item)
        | DataType::Map(item, _) => arrow_meaning(item),
        DataType::Struct(fields) => fields.iter().find_map(|field| arrow_meaning(field)),
        _ => None,
    }
}

/// Whether Spark's text of a type has an interval in it.
fn has_interval(ty: &Value) -> bool {
    match ty {
        Value::String(name) => name.starts_with("interval"),
        Value::Object(parts) => ["elementType", "keyType", "valueType", "sqlType"]
            .iter()
            .filter_map(|part| parts.get(*part))
            .chain(
                parts
                    .get("fields")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|field| field.get("type")),
            )
            .any(has_interval),
        _ => false,
    }
}

/// Which values of a file count days as people did: in the Julian calendar until 1582-10-04, where the
/// contract's calendar goes back without a change.
#[derive(Clone)]
pub(super) struct Calendar {
    /// Dates, and times in 64 bits.
    pub old: bool,
    /// Times in 96 bits.
    pub old_96: bool,
    /// Where the clocks of its times were.
    zone: Option<String>,
}

impl Calendar {
    /// The same year, month and day in the contract's calendar.
    pub fn day(day: i32) -> i32 {
        if day >= FIRST_DAY {
            return day;
        }
        // Years start in March, so that a leap day is their last. Day 0 is 0000-03-01 of the old calendar.
        let days = i64::from(day) + 719_470;
        let (cycle, rest) = (days.div_euclid(1461), days.rem_euclid(1461));
        let year = (rest - rest / 1460) / 365;
        let of_year = rest - 365 * year;
        let year = 4 * cycle + year;
        // The contract's calendar has no February 29 in 1500, so that one is March 1, as Spark reads it.
        let new = 365 * year + year.div_euclid(4) - year.div_euclid(100) + year.div_euclid(400);
        (new + of_year - 719_468) as i32
    }

    /// The same year, month, day and time, or why that can't be known.
    pub fn time(&self, micros: i64) -> Result<i64, String> {
        if micros >= SAME_CLOCK {
            return Ok(micros);
        }
        let zone = self.zone.as_deref();
        let offset = zone.and_then(fixed_offset).ok_or_else(|| {
            format!(
                "has a time before 1900 that Spark wrote with its old calendar in {}, and only one in UTC \
                 is exact; write the file again with spark.sql.parquet.datetimeRebaseModeInWrite and \
                 spark.sql.parquet.int96RebaseModeInWrite set to CORRECTED",
                zone.map_or("a time zone that the file doesn't name".into(), |zone| {
                    format!("the time zone {zone}")
                })
            )
        })?;
        let local = micros.saturating_add(offset);
        let day = local.div_euclid(DAY);
        // A day too far back is refused later, as every day outside the contract's years is.
        let new = i32::try_from(day).map_or(day, |day| Self::day(day).into());
        Ok(micros + (new - day) * DAY)
    }
}

/// Microseconds that a zone is ahead of UTC, when it always is. None for a place, whose clocks changed.
fn fixed_offset(zone: &str) -> Option<i64> {
    if ["UTC", "GMT", "UT", "Z"].contains(&zone.strip_prefix("Etc/").unwrap_or(zone)) {
        return Some(0);
    }
    let offset = ["UTC", "GMT", "UT"]
        .iter()
        .find_map(|name| zone.strip_prefix(name))
        .unwrap_or(zone);
    let (sign, rest) = match offset.split_at_checked(1)? {
        ("+", rest) => (1, rest),
        ("-", rest) => (-1, rest),
        _ => return None,
    };
    let (hours, minutes) = rest.split_once(':').unwrap_or((rest, "0"));
    let (hours, minutes): (u8, u8) = (hours.parse().ok()?, minutes.parse().ok()?);
    let minutes = i64::from(hours) * 60 + i64::from(minutes);
    (minutes <= 18 * 60).then_some(sign * minutes * 60_000_000)
}
