//! Time zones: names of the time zone database, and fixed offsets such as `+02:00`.

use chrono::{DateTime, Offset, TimeZone};
use chrono_tz::Tz;

use super::dates::{MICROS_OF_SECOND, civil, days_of};

const SECONDS_OF_DAY: i64 = 86_400;
/// 1800-01-01. Before it every zone has its first offset.
const FIRST: i64 = -5_364_662_400;
/// The rules of `chrono-tz` are written out until this year. After it the last ones go on.
const LAST_YEAR: i64 = 2099;

#[derive(Clone, Copy)]
pub(super) enum Zone {
    /// Seconds east of UTC.
    Fixed(i64),
    Named(Tz),
}

impl Zone {
    /// Reads `Europe/Madrid`, `UTC`, `Z`, `+02:00`, `+2`, `-0330` or `UTC+1`.
    pub fn parse(text: &str) -> Option<Self> {
        if text == "Z" {
            return Some(Self::Fixed(0));
        }
        if text.starts_with(['+', '-']) {
            return parse_offset(text).map(Self::Fixed);
        }
        for name in ["UTC", "GMT", "UT"] {
            if let Some(rest) = text.strip_prefix(name) {
                if rest.is_empty() {
                    return Some(Self::Fixed(0));
                }
                if rest.starts_with(['+', '-']) {
                    return parse_offset(rest).map(Self::Fixed);
                }
            }
        }
        text.parse().ok().map(Self::Named)
    }

    /// Finds a name whatever its letters are, upper or lower case.
    pub fn in_any_case(name: &str) -> Option<Self> {
        if ["Z", "UTC", "GMT", "UT"]
            .iter()
            .any(|utc| utc.eq_ignore_ascii_case(name))
        {
            return Some(Self::Fixed(0));
        }
        let mut zones = chrono_tz::TZ_VARIANTS.iter();
        zones
            .find(|zone| zone.name().eq_ignore_ascii_case(name))
            .map(|zone| Self::Named(*zone))
    }

    /// Seconds east of UTC at a moment.
    fn offset(self, seconds: i64) -> i64 {
        let zone = match self {
            Self::Fixed(offset) => return offset,
            Self::Named(zone) => zone,
        };
        let moment = DateTime::from_timestamp(within_rules(seconds), 0).unwrap_or_default();
        let offset = zone.offset_from_utc_datetime(&moment.naive_utc());
        offset.fix().local_minus_utc() as i64
    }

    /// The clock on the wall at a moment.
    pub fn to_local(self, micros: i64) -> Option<i64> {
        let offset = self.offset(micros.div_euclid(MICROS_OF_SECOND));
        micros.checked_add(offset * MICROS_OF_SECOND)
    }

    /// The moment at which the clock on the wall shows this. A time that happens twice is the
    /// first one, and a time that is skipped moves forward by what was skipped.
    pub fn to_utc(self, local: i64) -> Option<i64> {
        let seconds = local.div_euclid(MICROS_OF_SECOND);
        let before = self.offset(seconds.saturating_sub(SECONDS_OF_DAY));
        let after = self.offset(seconds.saturating_add(SECONDS_OF_DAY));
        let holds = |offset: i64| self.offset(seconds.saturating_sub(offset)) == offset;
        let offset = if holds(before) || !holds(after) {
            before
        } else {
            after
        };
        local.checked_sub(offset * MICROS_OF_SECOND)
    }
}

/// A moment with the same rules, in the years the rules are written out for. Rules depend on
/// the month and the weekday, so a year that starts on the same weekday and is as long has the
/// same ones.
fn within_rules(seconds: i64) -> i64 {
    let day = seconds.div_euclid(SECONDS_OF_DAY);
    let (year, _, _) = civil(day);
    if year < LAST_YEAR {
        return seconds.max(FIRST);
    }
    let shape = |year| {
        let start = days_of(year, 1, 1);
        (start.rem_euclid(7), days_of(year + 1, 1, 1) - start)
    };
    let wanted = shape(year);
    let like = (LAST_YEAR - 28..LAST_YEAR)
        .find(|like| shape(*like) == wanted)
        .unwrap_or(LAST_YEAR - 1);
    seconds - (days_of(year, 1, 1) - days_of(like, 1, 1)) * SECONDS_OF_DAY
}

/// Reads an offset: `+h`, `+hh`, `+hhmm`, `+hhmmss`, or its parts with a colon between them.
fn parse_offset(text: &str) -> Option<i64> {
    let sign = match text.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let rest = text.get(1..)?;
    if !rest
        .bytes()
        .all(|byte| byte.is_ascii_digit() || byte == b':')
    {
        return None;
    }
    let parts: Vec<&str> = if rest.contains(':') {
        rest.split(':').collect()
    } else {
        match rest.len() {
            1 | 2 => vec![rest],
            4 => vec![&rest[..2], &rest[2..]],
            6 => vec![&rest[..2], &rest[2..4], &rest[4..]],
            _ => return None,
        }
    };
    if parts.len() > 3 || parts.iter().any(|part| !matches!(part.len(), 1 | 2)) {
        return None;
    }
    let mut numbers = [0; 3];
    for (number, part) in numbers.iter_mut().zip(&parts) {
        *number = part.parse::<i64>().ok()?;
    }
    let [hours, minutes, seconds] = numbers;
    let total = hours * 3600 + minutes * 60 + seconds;
    (minutes < 60 && seconds < 60 && total <= 18 * 3600).then_some(sign * total)
}
