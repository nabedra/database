//! Dates and timestamps: the calendar, its parts, moving along it, and the default texts.
//!
//! The calendar is the one of today for every year, also before it was introduced. A timestamp
//! is a moment, and its parts are those of the clock in UTC.

use arrow_array::ArrayRef;
use arrow_array::types::{Date32Type, Int64Type, TimestampMicrosecondType};
use arrow_schema::DataType;

use super::bound::{Args, Bound, Function};
use super::convert::trimmed;
use super::kernel::{Value, Writer, each_valid, map, primitive, write_texts};
use super::pattern::Pattern;
use super::types::{is_time, timestamp};
use super::zone::Zone;
use crate::{Error, Result};

pub(super) const MICROS_OF_SECOND: i64 = 1_000_000;
pub(super) const MICROS_OF_DAY: i64 = 86_400 * MICROS_OF_SECOND;

macro_rules! part_of_day {
    ($name:literal, $f:expr) => {
        Function {
            name: $name,
            takes: "a date or a timestamp",
            bind: |args| part_of_day(args, $f),
        }
    };
}

macro_rules! part_of_time {
    ($name:literal, $f:expr) => {
        Function {
            name: $name,
            takes: "a timestamp",
            bind: |args| {
                args.count(1, 1)?;
                args.check(0, is_timestamp)?;
                args.strict(DataType::Int64, false, |values, rows, nulls| {
                    let part: fn(i64) -> i64 = $f;
                    let values = values[0].side::<TimestampMicrosecondType>();
                    let out = map(values, rows, |micros| {
                        part(micros.div_euclid(MICROS_OF_SECOND))
                    });
                    Ok(primitive::<Int64Type>(out, nulls, &DataType::Int64))
                })
            },
        }
    };
}

pub(super) const FUNCTIONS: &[Function] = &[
    Function {
        name: "trunc",
        takes: "a date or a timestamp, and year, quarter, month, week or day",
        bind: trunc,
    },
    Function {
        name: "trunc_time",
        takes: "a timestamp, and hour, minute or second",
        bind: trunc_time,
    },
    part_of_day!("year", |day| civil(day).0),
    part_of_day!("quarter", |day| (civil(day).1 + 2) / 3),
    part_of_day!("month", |day| civil(day).1),
    part_of_day!("week", iso_week),
    part_of_day!("day", |day| civil(day).2),
    part_of_day!("weekday", weekday),
    part_of_day!("day_of_year", day_of_year),
    part_of_time!("hour", |second| second.div_euclid(3600).rem_euclid(24)),
    part_of_time!("minute", |second| second.div_euclid(60).rem_euclid(60)),
    part_of_time!("second", |second| second.rem_euclid(60)),
    Function {
        name: "add_days",
        takes: "a date or a timestamp, and an int",
        bind: |args| {
            move_day(args, |micros_or_day, count, one| {
                micros_or_day.checked_add(count.checked_mul(one)?)
            })
        },
    },
    Function {
        name: "add_months",
        takes: "a date or a timestamp, and an int",
        bind: |args| {
            move_day(args, |value, count, one| {
                let day = add_months(value.div_euclid(one), count)?;
                day.checked_mul(one)?.checked_add(value.rem_euclid(one))
            })
        },
    },
    Function {
        name: "add_seconds",
        takes: "a timestamp and an int",
        bind: |mut args| {
            args.count(2, 2)?;
            args.check(0, is_timestamp)?;
            args.int(1)?;
            args.strict(timestamp(), false, |values, rows, nulls| {
                let moments = values[0].side::<TimestampMicrosecondType>();
                let seconds = values[1].side::<Int64Type>();
                let out = each_valid(rows, nulls.as_ref(), |row| {
                    seconds
                        .at(row)
                        .checked_mul(MICROS_OF_SECOND)
                        .and_then(|micros| moments.at(row).checked_add(micros))
                        .ok_or(Error::Overflow("add_seconds"))
                })?;
                Ok(primitive::<TimestampMicrosecondType>(
                    out,
                    nulls,
                    &timestamp(),
                ))
            })
        },
    },
    Function {
        name: "days_until",
        takes: "two dates or timestamps",
        bind: |args| {
            between(args, |from, to| {
                to.div_euclid(MICROS_OF_DAY) - from.div_euclid(MICROS_OF_DAY)
            })
        },
    },
    Function {
        name: "months_until",
        takes: "two dates or timestamps",
        bind: |args| between(args, months_until),
    },
    Function {
        name: "seconds_until",
        takes: "two timestamps",
        bind: |args| {
            args.count(2, 2)?;
            args.check(0, is_timestamp)?;
            args.check(1, is_timestamp)?;
            // The difference of two timestamps can need more than 64 bits, its seconds can't.
            between(args, |from, to| {
                ((to as i128 - from as i128) / MICROS_OF_SECOND as i128) as i64
            })
        },
    },
    Function {
        name: "last_day",
        takes: "a date or a timestamp",
        bind: |args| {
            args.count(1, 1)?;
            args.check(0, is_time)?;
            args.strict(DataType::Date32, false, |values, rows, nulls| {
                let days = Days::of(&values[0]);
                let out = each_valid(rows, nulls.as_ref(), |row| {
                    let (year, month, _) = civil(days.at(row));
                    to_day(days_of(year, month, days_in(year, month)), "last_day")
                })?;
                Ok(primitive::<Date32Type>(out, nulls, &DataType::Date32))
            })
        },
    },
    Function {
        name: "format",
        takes: "a date or a timestamp, and a pattern",
        bind: format,
    },
    Function {
        name: "in_zone",
        takes: "a timestamp and the name of a time zone",
        bind: in_zone,
    },
];

/// Year, month and day of a day counted from 1970-01-01.
#[inline(always)]
pub(super) fn civil(day: i64) -> (i64, i64, i64) {
    // Years that start in March, so the leap day is the last one of a year.
    let day = day + 719_468;
    let era = day.div_euclid(146_097);
    let of_era = day.rem_euclid(146_097);
    let year = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let month = (5 * of_year + 2) / 153;
    let date = of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    (year + era * 400 + (month <= 2) as i64, month, date)
}

/// The day counted from 1970-01-01 of a date.
#[inline(always)]
pub(super) fn days_of(year: i64, month: i64, date: i64) -> i64 {
    let year = year - (month <= 2) as i64;
    let era = year.div_euclid(400);
    let of_era = year.rem_euclid(400);
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + date - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

pub(super) fn is_leap(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

pub(super) fn days_in(year: i64, month: i64) -> i64 {
    match month {
        2 if is_leap(year) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Monday is 1.
pub(super) fn weekday(day: i64) -> i64 {
    // 1970-01-01 was a Thursday.
    (day + 3).rem_euclid(7) + 1
}

pub(super) fn day_of_year(day: i64) -> i64 {
    day - days_of(civil(day).0, 1, 1) + 1
}

/// The week with the Thursday of this week belongs to the year of that Thursday.
fn iso_week(day: i64) -> i64 {
    let thursday = day - weekday(day) + 4;
    (day_of_year(thursday) - 1) / 7 + 1
}

/// The same date some months later, or the last day of a month that is too short.
fn add_months(day: i64, count: i64) -> Option<i64> {
    let (year, month, date) = civil(day);
    let months = (year * 12 + month - 1).checked_add(count)?;
    let (year, month) = (months.div_euclid(12), months.rem_euclid(12) + 1);
    if year.abs() > 6_000_000 {
        return None;
    }
    Some(days_of(year, month, date.min(days_in(year, month))))
}

/// Whole months between two moments. Two last days of a month are whole months apart.
fn months_until(from: i64, to: i64) -> i64 {
    let split = |micros: i64| {
        let day = micros.div_euclid(MICROS_OF_DAY);
        let second = micros.rem_euclid(MICROS_OF_DAY) / MICROS_OF_SECOND;
        let (year, month, date) = civil(day);
        (
            year * 12 + month,
            date,
            date == days_in(year, month),
            second,
        )
    };
    let (months_a, date_a, last_a, second_a) = split(from);
    let (months_b, date_b, last_b, second_b) = split(to);
    let months = months_b - months_a;
    if date_a == date_b || last_a && last_b {
        return months;
    }
    // PySpark counts every month as 31 days for the part that isn't a whole month.
    let month = 31 * 86_400;
    let seconds = (date_b - date_a) * 86_400 + second_b - second_a;
    (months * month + seconds) / month
}

fn is_timestamp(data_type: &DataType) -> bool {
    matches!(data_type, DataType::Timestamp(..))
}

/// The day of each date or timestamp.
#[derive(Clone, Copy)]
enum Days<'a> {
    Dates(super::kernel::Side<'a, i32>),
    Moments(super::kernel::Side<'a, i64>),
}

impl<'a> Days<'a> {
    fn of(value: &'a Value) -> Self {
        match value.array().data_type() {
            DataType::Date32 => Self::Dates(value.side::<Date32Type>()),
            _ => Self::Moments(value.side::<TimestampMicrosecondType>()),
        }
    }

    #[inline(always)]
    fn at(&self, row: usize) -> i64 {
        match self {
            Self::Dates(days) => days.at(row) as i64,
            Self::Moments(moments) => moments.at(row).div_euclid(MICROS_OF_DAY),
        }
    }

    fn map<R>(self, rows: usize, f: impl Fn(i64) -> R) -> Vec<R> {
        match self {
            Self::Dates(days) => map(days, rows, |day| f(day as i64)),
            Self::Moments(moments) => {
                map(moments, rows, |micros| f(micros.div_euclid(MICROS_OF_DAY)))
            }
        }
    }
}

fn to_day(day: i64, function: &'static str) -> Result<i32> {
    day.try_into().map_err(|_| Error::Overflow(function))
}

fn part_of_day(args: Args, part: fn(i64) -> i64) -> Result<Bound> {
    args.count(1, 1)?;
    args.check(0, is_time)?;
    args.strict(DataType::Int64, false, move |values, rows, nulls| {
        let out = Days::of(&values[0]).map(rows, part);
        Ok(primitive::<Int64Type>(out, nulls, &DataType::Int64))
    })
}

fn trunc(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    args.check(0, is_time)?;
    let unit = args.text_option(1)?;
    let start: fn(i64) -> i64 = match unit.as_deref() {
        Some("year") => |day| days_of(civil(day).0, 1, 1),
        Some("quarter") => |day| {
            let (year, month, _) = civil(day);
            days_of(year, (month - 1) / 3 * 3 + 1, 1)
        },
        Some("month") => |day| day - civil(day).2 + 1,
        Some("week") => |day| day - weekday(day) + 1,
        Some("day") => |day| day,
        other => return Err(args.error(format_args!("the unit is '{}'", other.unwrap_or("")))),
    };
    args.keep(1);
    args.strict(DataType::Date32, false, move |values, rows, nulls| {
        let days = Days::of(&values[0]);
        let out = each_valid(rows, nulls.as_ref(), |row| {
            to_day(start(days.at(row)), "trunc")
        })?;
        Ok(primitive::<Date32Type>(out, nulls, &DataType::Date32))
    })
}

fn trunc_time(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    args.check(0, is_timestamp)?;
    let unit = match args.text_option(1)?.as_deref() {
        Some("hour") => 3600 * MICROS_OF_SECOND,
        Some("minute") => 60 * MICROS_OF_SECOND,
        Some("second") => MICROS_OF_SECOND,
        other => return Err(args.error(format_args!("the unit is '{}'", other.unwrap_or("")))),
    };
    args.keep(1);
    args.strict(timestamp(), false, move |values, rows, nulls| {
        let moments = values[0].side::<TimestampMicrosecondType>();
        let out = each_valid(rows, nulls.as_ref(), |row| {
            let micros = moments.at(row);
            micros
                .checked_sub(micros.rem_euclid(unit))
                .ok_or(Error::Overflow("trunc_time"))
        })?;
        Ok(primitive::<TimestampMicrosecondType>(
            out,
            nulls,
            &timestamp(),
        ))
    })
}

/// `add_days` and `add_months`. `change` gets the value, how far to move it, and how much of
/// the unit of the value one day is.
fn move_day(mut args: Args, change: fn(i64, i64, i64) -> Option<i64>) -> Result<Bound> {
    args.count(2, 2)?;
    args.check(0, is_time)?;
    args.int(1)?;
    let name = args.name();
    let data_type = args.data_type(0).clone();
    args.strict(data_type.clone(), false, move |values, rows, nulls| {
        let counts = values[1].side::<Int64Type>();
        if data_type == DataType::Date32 {
            let days = values[0].side::<Date32Type>();
            let out = each_valid(rows, nulls.as_ref(), |row| {
                change(days.at(row) as i64, counts.at(row), 1)
                    .and_then(|day| day.try_into().ok())
                    .ok_or(Error::Overflow(name))
            })?;
            return Ok(primitive::<Date32Type>(out, nulls, &data_type));
        }
        let moments = values[0].side::<TimestampMicrosecondType>();
        let out = each_valid(rows, nulls.as_ref(), |row| {
            change(moments.at(row), counts.at(row), MICROS_OF_DAY).ok_or(Error::Overflow(name))
        })?;
        Ok(primitive::<TimestampMicrosecondType>(
            out, nulls, &data_type,
        ))
    })
}

/// A count from one moment until another. A date is its midnight.
fn between(args: Args, count: fn(i64, i64) -> i64) -> Result<Bound> {
    args.count(2, 2)?;
    args.check(0, is_time)?;
    args.check(1, is_time)?;
    args.strict(DataType::Int64, false, move |values, rows, nulls| {
        let moment = |value: &Value| -> Result<Vec<i64>> {
            Ok(match value.array().data_type() {
                DataType::Date32 => {
                    // Midnight of a date outside the range of timestamps saturates.
                    map(value.side::<Date32Type>(), rows, |day| {
                        (day as i64).saturating_mul(MICROS_OF_DAY)
                    })
                }
                _ => map(value.side::<TimestampMicrosecondType>(), rows, |micros| {
                    micros
                }),
            })
        };
        let (from, to) = (moment(&values[0])?, moment(&values[1])?);
        let out = from.iter().zip(&to).map(|(from, to)| count(*from, *to));
        Ok(primitive::<Int64Type>(
            out.collect(),
            nulls,
            &DataType::Int64,
        ))
    })
}

fn format(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    args.check(0, is_time)?;
    let Some(pattern) = args.text_option(1)? else {
        return Err(args.error("there is no pattern"));
    };
    let pattern = Pattern::to_write(&pattern).map_err(|what| args.error(what))?;
    args.keep(1);
    args.strict(DataType::Utf8, false, move |values, rows, nulls| {
        write_texts("format", rows, nulls, rows * 10, |row, out| {
            match values[0].array().data_type() {
                DataType::Date32 => {
                    pattern.write(out, values[0].side::<Date32Type>().at(row) as i64, 0);
                }
                _ => {
                    let micros = values[0].side::<TimestampMicrosecondType>().at(row);
                    let day = micros.div_euclid(MICROS_OF_DAY);
                    pattern.write(out, day, micros.rem_euclid(MICROS_OF_DAY));
                }
            }
            Ok(())
        })
    })
}

fn in_zone(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    args.check(0, is_timestamp)?;
    let name = args.text_option(1)?.unwrap_or_default();
    let Some(zone) = Zone::parse(&name) else {
        return Err(args.error(format_args!("there is no time zone '{name}'")));
    };
    args.keep(1);
    args.strict(timestamp(), false, move |values, rows, nulls| {
        let moments = values[0].side::<TimestampMicrosecondType>();
        let out = each_valid(rows, nulls.as_ref(), |row| {
            zone.to_local(moments.at(row))
                .ok_or(Error::Overflow("in_zone"))
        })?;
        Ok(timestamps(out, nulls))
    })
}

fn timestamps(values: Vec<i64>, nulls: Option<arrow_buffer::NullBuffer>) -> ArrayRef {
    primitive::<TimestampMicrosecondType>(values, nulls, &timestamp())
}

/// `2026-12-22`. A year after 9999 has a plus in front.
pub(super) fn write_date(out: &mut Writer, day: i32) {
    let (year, month, date) = civil(day as i64);
    write_year(out, year);
    out.push("-");
    write_padded(out, month, 2);
    out.push("-");
    write_padded(out, date, 2);
}

pub(super) fn write_year(out: &mut Writer, year: i64) {
    match year {
        10_000.. => out.push("+"),
        ..0 => out.push("-"),
        _ => {}
    }
    write_padded(out, year.abs(), 4);
}

/// A number that isn't negative with at least `width` digits.
pub(super) fn write_padded(out: &mut Writer, number: i64, width: usize) {
    let mut digits = [b'0'; 20];
    let mut rest = number.unsigned_abs();
    let mut start = digits.len();
    while rest > 0 || digits.len() - start < width.min(20) {
        start -= 1;
        digits[start] = b'0' + (rest % 10) as u8;
        rest /= 10;
    }
    out.bytes.extend_from_slice(&digits[start..]);
}

/// `2026-12-22 10:00:00`, then the digits of the second that aren't trailing zeros.
pub(super) fn write_timestamp(out: &mut Writer, micros: i64) {
    let second = micros.rem_euclid(MICROS_OF_DAY) / MICROS_OF_SECOND;
    write_date(out, micros.div_euclid(MICROS_OF_DAY) as i32);
    for (before, number) in [
        (" ", second / 3600),
        (":", second / 60 % 60),
        (":", second % 60),
    ] {
        out.push(before);
        write_padded(out, number, 2);
    }
    let mut rest = micros.rem_euclid(MICROS_OF_SECOND);
    if rest > 0 {
        let mut width = 6;
        while rest % 10 == 0 {
            rest /= 10;
            width -= 1;
        }
        out.push(".");
        write_padded(out, rest, width);
    }
}

/// A date that exists, as a day.
pub(super) fn checked_day(year: i64, month: i64, date: i64) -> Option<i64> {
    let exists = (1..=12).contains(&month) && date >= 1 && date <= days_in(year, month);
    exists.then(|| days_of(year, month, date))
}

/// Up to `most` digits at the start of a text, and the rest.
fn digits(text: &str, least: usize, most: usize) -> Option<(i64, &str)> {
    let count = text.bytes().take_while(u8::is_ascii_digit).count();
    if count < least || count > most {
        return None;
    }
    Some((text[..count].parse().ok()?, &text[count..]))
}

/// The date at the start of a text: `2026`, `2026-12` or `2026-12-22`. Says how many parts it
/// had and what follows.
fn read_date(text: &str, year_digits: usize) -> Option<(i64, usize, &str)> {
    let (sign, rest) = match text.as_bytes().first()? {
        b'-' => (-1, &text[1..]),
        b'+' => (1, &text[1..]),
        _ => (1, text),
    };
    let (year, mut rest) = digits(rest, 4, year_digits)?;
    let mut parts = [year * sign, 1, 1];
    let mut count = 1;
    while count < 3 {
        let Some(after) = rest.strip_prefix('-') else {
            break;
        };
        (parts[count], rest) = digits(after, 1, 2)?;
        count += 1;
    }
    Some((checked_day(parts[0], parts[1], parts[2])?, count, rest))
}

/// Reads a date as PySpark's cast does. After a whole date and a space or a T, anything can
/// follow.
pub(super) fn parse_date(text: &str) -> Option<i32> {
    let (day, parts, rest) = read_date(trimmed(text), 7)?;
    let ends = rest.is_empty() || parts == 3 && rest.starts_with([' ', 'T']);
    ends.then(|| day.try_into().ok()).flatten()
}

/// Reads a timestamp as PySpark's cast does: a date, then perhaps hours, minutes, seconds, a
/// fraction and a zone. Without a zone it is in UTC.
pub(super) fn parse_timestamp(text: &str) -> Option<i64> {
    let (day, parts, rest) = read_date(trimmed(text), 6)?;
    let midnight = day.checked_mul(MICROS_OF_DAY)?;
    if rest.is_empty() {
        return Some(midnight);
    }
    if parts < 3 {
        return None;
    }
    let rest = rest.strip_prefix([' ', 'T'])?;
    let (hour, mut rest) = digits(rest, 1, 2)?;
    let (mut minute, mut second, mut micros) = (0, 0, 0);
    let mut zone = "";
    if let Some(after) = rest.strip_prefix(':') {
        (minute, rest) = digits(after, 1, 2)?;
        if let Some(after) = rest.strip_prefix(':') {
            (second, rest) = digits(after, 1, 2)?;
            if let Some(after) = rest.strip_prefix('.') {
                let count = after.bytes().take_while(u8::is_ascii_digit).count();
                // Digits after the sixth are dropped, not rounded.
                let kept = &after[..count.min(6)];
                micros = format!("{kept:0<6}").parse().ok()?;
                rest = &after[count..];
            }
            (zone, rest) = (rest, "");
        }
    }
    if !rest.is_empty() || hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    let local = midnight
        .checked_add(((hour * 60 + minute) * 60 + second) * MICROS_OF_SECOND)?
        .checked_add(micros)?;
    match trimmed(zone) {
        "" => Some(local),
        zone => Zone::parse(zone)?.to_utc(local),
    }
}
