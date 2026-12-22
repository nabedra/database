//! The patterns of `format`, `to_date` and `to_timestamp`: the letters PySpark takes, with
//! English names. A letter it doesn't take is refused by name.

use super::dates::{
    MICROS_OF_DAY, MICROS_OF_SECOND, checked_day, civil, day_of_year, days_of, is_leap, weekday,
    write_padded, write_year,
};
use super::kernel::Writer;
use super::zone::Zone;

const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];
const WEEKDAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];
const QUARTERS: [&str; 4] = ["1st quarter", "2nd quarter", "3rd quarter", "4th quarter"];

pub(super) struct Pattern(Vec<Item>);

enum Item {
    Literal(String),
    Number(Number),
    /// A month, weekday, quarter, half of the day or era by its name.
    Name {
        field: Field,
        full: bool,
    },
    /// Digits of the second after its point.
    Fraction(usize),
    /// `VV` or `z`: the zone by its name, which is always UTC when writing.
    ZoneName(&'static str),
    /// `O`: `GMT+8`, or `GMT+08:00` in full.
    FromGmt {
        full: bool,
    },
    /// `X`, `x` and `Z`: the text for UTC, and how it writes the others.
    Offset {
        zero: &'static str,
        form: Offset,
    },
    /// What stands in square brackets.
    Optional(Vec<Item>),
}

/// The parts of an offset after its two digits for the hour.
#[derive(Clone, Copy)]
struct Offset {
    colon: bool,
    needs_minute: bool,
    takes_second: bool,
}

impl Offset {
    /// The offset inside the name of a zone, such as `UTC+01:00`.
    const IN_NAME: Self = Self::new(5);

    /// The form that this many letters `X` ask for.
    const fn new(letters: usize) -> Self {
        Self {
            colon: letters == 3 || letters == 5,
            needs_minute: letters > 1,
            takes_second: letters > 3,
        }
    }

    /// Reads `+hh`, then perhaps minutes and seconds, and gives the seconds and the rest.
    fn read(self, text: &str) -> Option<(i64, &str)> {
        let sign = match text.as_bytes().first()? {
            b'+' => 1,
            b'-' => -1,
            _ => return None,
        };
        let (hours, mut rest) = two_digits(&text[1..])?;
        let mut parts = [0; 2];
        let count = 1 + self.takes_second as usize;
        for (place, part) in parts[..count].iter_mut().enumerate() {
            let after = match self.colon {
                true => rest.strip_prefix(':'),
                false => Some(rest),
            };
            match after.and_then(two_digits) {
                Some(found) => (*part, rest) = found,
                None if place == 0 && self.needs_minute => return None,
                None => break,
            }
        }
        offset(sign, hours, parts).map(|seconds| (seconds, rest))
    }
}

fn two_digits(text: &str) -> Option<(i64, &str)> {
    let digits = text.get(..2)?;
    let are_digits = digits.bytes().all(|byte| byte.is_ascii_digit());
    are_digits.then(|| Some((digits.parse().ok()?, &text[2..])))?
}

/// Seconds east of UTC, up to 18 hours.
fn offset(sign: i64, hours: i64, [minutes, seconds]: [i64; 2]) -> Option<i64> {
    let total = hours * 3600 + minutes * 60 + seconds;
    (minutes < 60 && seconds < 60 && total <= 18 * 3600).then_some(sign * total)
}

#[derive(Clone, Copy, PartialEq)]
enum Field {
    Year,
    YearOfEra,
    Era,
    Quarter,
    Month,
    Day,
    DayOfYear,
    WeekdayOfMonth,
    Weekday,
    HalfOfDay,
    /// `H`: 0 to 23.
    Hour,
    /// `k`: 1 to 24.
    HourFrom1,
    /// `K`: 0 to 11.
    HalfHour,
    /// `h`: 1 to 12.
    HalfHourFrom1,
    Minute,
    Second,
    Micro,
}

const FIELDS: usize = Field::Micro as usize + 1;

struct Number {
    field: Field,
    least: usize,
    most: usize,
    sign: Sign,
    /// Digits that the numbers right after this one need.
    reserved: usize,
    /// Right after another number, so it has exactly `least` digits.
    is_fixed: bool,
}

#[derive(Clone, Copy, PartialEq)]
enum Sign {
    /// Only a minus.
    Normal,
    /// Never one.
    Never,
    /// A plus too, when the number has more digits than the pattern asks for.
    ExceedsPad,
}

impl Pattern {
    pub fn to_write(pattern: &str) -> Result<Self, String> {
        compile(pattern, false).map(Self)
    }

    pub fn to_read(pattern: &str) -> Result<Self, String> {
        compile(pattern, true).map(Self)
    }

    /// Writes a day and the microseconds since its midnight.
    pub fn write(&self, out: &mut Writer, day: i64, micros: i64) {
        write_items(&self.0, out, &Moment::new(day, micros));
    }

    /// Reads a text and gives microseconds since 1970 in UTC. Parts the pattern doesn't have
    /// are those of 1970-01-01 at midnight.
    pub fn read(&self, text: &str) -> Option<i64> {
        let mut found = Found::default();
        let rest = read_items(&self.0, text, &mut found)?;
        rest.is_empty().then(|| found.resolve()).flatten()
    }
}

fn compile(pattern: &str, reading: bool) -> Result<Vec<Item>, String> {
    let chars: Vec<char> = pattern.chars().collect();
    let has_era = has_letter(&chars, 'G');
    // The open brackets, with what stands before each.
    let mut outer: Vec<Vec<Item>> = Vec::new();
    let mut items: Vec<Item> = Vec::new();
    let mut place = 0;
    while place < chars.len() {
        let char = chars[place];
        if char.is_ascii_alphabetic() {
            let count = chars[place..].iter().take_while(|c| **c == char).count();
            place += count;
            let item = letters(char, count, has_era, reading)?;
            add(&mut items, item);
            continue;
        }
        place += 1;
        match char {
            '\'' => {
                let mut text = String::new();
                loop {
                    match (chars.get(place), chars.get(place + 1)) {
                        (Some('\''), Some('\'')) => {
                            text.push('\'');
                            place += 2;
                        }
                        (Some('\''), _) => {
                            place += 1;
                            break;
                        }
                        (Some(char), _) => {
                            text.push(*char);
                            place += 1;
                        }
                        (None, _) => return Err("its pattern has a quote without an end".into()),
                    }
                }
                items.push(Item::Literal(if text.is_empty() {
                    "'".into()
                } else {
                    text
                }));
            }
            '[' => outer.push(std::mem::take(&mut items)),
            ']' => {
                let Some(before) = outer.pop() else {
                    return Err("its pattern has a ] without its [".into());
                };
                let inside = std::mem::replace(&mut items, before);
                items.push(Item::Optional(inside));
            }
            '{' | '}' | '#' => {
                return Err(format!("its pattern has {char}, which needs quotes"));
            }
            char => items.push(Item::Literal(char.into())),
        }
    }
    // A bracket may stay open until the end.
    while let Some(before) = outer.pop() {
        let inside = std::mem::replace(&mut items, before);
        items.push(Item::Optional(inside));
    }
    Ok(items)
}

fn has_letter(chars: &[char], letter: char) -> bool {
    let mut quoted = false;
    chars.iter().any(|char| {
        quoted ^= *char == '\'';
        !quoted && *char == letter
    })
}

/// Adds an item. A number of a fixed width right after another number takes its digits from it.
fn add(items: &mut Vec<Item>, mut item: Item) {
    if let Item::Number(number) = &mut item
        && number.least == number.most
        && number.sign == Sign::Never
    {
        let first = items
            .iter()
            .rposition(|item| !matches!(item, Item::Number(number) if number.is_fixed));
        if let Some(first) = first
            && let Item::Number(before) = &mut items[first]
        {
            before.reserved += number.most;
            number.is_fixed = true;
        }
    }
    items.push(item);
}

fn letters(letter: char, count: usize, has_era: bool, reading: bool) -> Result<Item, String> {
    let too_many = || {
        let letters: String = std::iter::repeat_n(letter, count).collect();
        Err(format!("its pattern has {letters}, which isn't supported"))
    };
    let number = |field, least, most, sign| {
        Item::Number(Number {
            field,
            least,
            most,
            sign,
            reserved: 0,
            is_fixed: false,
        })
    };
    // One letter takes any number of digits, two take exactly two.
    let one_or_two = |field| match count {
        1 => Ok(number(field, 1, 19, Sign::Normal)),
        2 => Ok(number(field, 2, 2, Sign::Never)),
        _ => too_many(),
    };
    let name = |field| match count {
        1..=3 => Ok(Item::Name { field, full: false }),
        4 => Ok(Item::Name { field, full: true }),
        _ => too_many(),
    };
    let only_written = || {
        Err(format!(
            "its pattern has the letter {letter}, which only works in format"
        ))
    };
    match letter {
        'y' => {
            let field = if has_era {
                Field::YearOfEra
            } else {
                Field::Year
            };
            match count {
                2 => Ok(number(field, 2, 2, Sign::Never)),
                1 | 3 => Ok(number(field, count, 19, Sign::Normal)),
                4..=10 => Ok(number(field, count, 19, Sign::ExceedsPad)),
                _ => too_many(),
            }
        }
        'M' | 'L' if count <= 2 => one_or_two(Field::Month),
        'M' | 'L' => name(Field::Month),
        'd' => one_or_two(Field::Day),
        'D' => match count {
            1 => Ok(number(Field::DayOfYear, 1, 19, Sign::Normal)),
            2 | 3 => Ok(number(Field::DayOfYear, count, 3, Sign::Never)),
            _ => too_many(),
        },
        'G' => name(Field::Era),
        'E' | 'F' | 'q' | 'Q' if reading => only_written(),
        'E' => name(Field::Weekday),
        'F' if count == 1 => Ok(number(Field::WeekdayOfMonth, 1, 19, Sign::Normal)),
        'q' | 'Q' if count <= 2 => one_or_two(Field::Quarter),
        'q' | 'Q' => name(Field::Quarter),
        'a' if count == 1 => Ok(Item::Name {
            field: Field::HalfOfDay,
            full: false,
        }),
        'H' => one_or_two(Field::Hour),
        'k' => one_or_two(Field::HourFrom1),
        'K' => one_or_two(Field::HalfHour),
        'h' => one_or_two(Field::HalfHourFrom1),
        'm' => one_or_two(Field::Minute),
        's' => one_or_two(Field::Second),
        'S' if count <= 9 => Ok(Item::Fraction(count)),
        'V' if count == 2 => Ok(Item::ZoneName("UTC")),
        'z' if reading => only_written(),
        'z' if count <= 3 => Ok(Item::ZoneName("UTC")),
        'z' if count == 4 => Ok(Item::ZoneName("Coordinated Universal Time")),
        'O' if count == 1 || count == 4 => Ok(Item::FromGmt { full: count == 4 }),
        'X' if count <= 5 => Ok(Item::Offset {
            zero: "Z",
            form: Offset::new(count),
        }),
        'x' if count <= 5 => Ok(Item::Offset {
            zero: ["+00", "+0000", "+00:00", "+0000", "+00:00"][count - 1],
            form: Offset::new(count),
        }),
        'Z' if count <= 3 => Ok(Item::Offset {
            zero: "+0000",
            form: Offset::new(2),
        }),
        'Z' if count == 4 => Ok(Item::FromGmt { full: true }),
        'Z' if count == 5 => Ok(Item::Offset {
            zero: "Z",
            form: Offset::new(5),
        }),
        'F' | 'a' | 'S' | 'V' | 'z' | 'O' | 'X' | 'x' | 'Z' => too_many(),
        _ => Err(format!(
            "its pattern has the letter {letter}, which isn't supported"
        )),
    }
}

/// The parts of a moment while it is written.
struct Moment {
    day: i64,
    year: i64,
    month: i64,
    date: i64,
    second: i64,
    micro: i64,
}

impl Moment {
    fn new(day: i64, micros: i64) -> Self {
        let (year, month, date) = civil(day);
        Self {
            day,
            year,
            month,
            date,
            second: micros / MICROS_OF_SECOND,
            micro: micros % MICROS_OF_SECOND,
        }
    }

    fn field(&self, field: Field) -> i64 {
        let hour = self.second / 3600;
        let or = |value: i64, zero: i64| if value == 0 { zero } else { value };
        match field {
            Field::Year => self.year,
            Field::YearOfEra if self.year < 1 => 1 - self.year,
            Field::YearOfEra => self.year,
            Field::Era => (self.year > 0) as i64,
            Field::Quarter => (self.month + 2) / 3,
            Field::Month => self.month,
            Field::Day => self.date,
            Field::DayOfYear => day_of_year(self.day),
            Field::WeekdayOfMonth => (self.date - 1) % 7 + 1,
            Field::Weekday => weekday(self.day),
            Field::HalfOfDay => hour / 12,
            Field::Hour => hour,
            Field::HourFrom1 => or(hour, 24),
            Field::HalfHour => hour % 12,
            Field::HalfHourFrom1 => or(hour % 12, 12),
            Field::Minute => self.second / 60 % 60,
            Field::Second => self.second % 60,
            Field::Micro => self.micro,
        }
    }
}

/// The name of a value, in full or short.
fn name_of(field: Field, value: i64, full: bool) -> &'static str {
    let short = |name: &'static str| if full { name } else { &name[..3] };
    match field {
        Field::Month => short(MONTHS[value as usize - 1]),
        Field::Weekday => short(WEEKDAYS[value as usize - 1]),
        Field::Quarter if full => QUARTERS[value as usize - 1],
        Field::Quarter => ["Q1", "Q2", "Q3", "Q4"][value as usize - 1],
        Field::HalfOfDay => ["AM", "PM"][value as usize],
        Field::Era if full => ["Before Christ", "Anno Domini"][value as usize],
        _ => ["BC", "AD"][value as usize],
    }
}

fn write_items(items: &[Item], out: &mut Writer, moment: &Moment) {
    for item in items {
        match item {
            Item::Literal(text) => out.push(text),
            Item::Number(number) => {
                let value = moment.field(number.field);
                let is_year = matches!(number.field, Field::Year | Field::YearOfEra);
                if is_year && number.most == 2 {
                    write_padded(out, value.abs() % 100, 2);
                } else if number.sign == Sign::ExceedsPad && number.least == 4 {
                    write_year(out, value);
                } else {
                    if value < 0 {
                        out.push("-");
                    } else if number.sign == Sign::ExceedsPad
                        && value >= 10i64.pow(number.least as u32)
                    {
                        out.push("+");
                    }
                    write_padded(out, value.abs(), number.least);
                }
            }
            Item::Name { field, full } => out.push(name_of(*field, moment.field(*field), *full)),
            Item::Fraction(digits) => {
                let nanos = moment.micro * 1000;
                write_padded(out, nanos / 10i64.pow(9 - *digits as u32), *digits);
            }
            Item::ZoneName(name) => out.push(name),
            Item::FromGmt { .. } => out.push("GMT"),
            Item::Offset { zero, .. } => out.push(zero),
            Item::Optional(items) => write_items(items, out, moment),
        }
    }
}

/// What was read so far.
#[derive(Clone, Default)]
struct Found {
    fields: [Option<i64>; FIELDS],
    zone: Option<Zone>,
}

fn read_items<'a>(items: &[Item], mut text: &'a str, found: &mut Found) -> Option<&'a str> {
    for item in items {
        text = match item {
            Item::Literal(literal) => {
                let start = text.get(..literal.len())?;
                if !start.eq_ignore_ascii_case(literal) {
                    return None;
                }
                &text[literal.len()..]
            }
            Item::Number(number) => {
                let (value, rest) = number.read(text)?;
                found.set(number.field, value)?;
                rest
            }
            Item::Name { field, full } => {
                let values = match field {
                    Field::Month => 1..13,
                    _ => 0..2,
                };
                let (value, name) = values
                    .map(|value| (value, name_of(*field, value, *full)))
                    .find(|(_, name)| {
                        text.get(..name.len())
                            .is_some_and(|start| start.eq_ignore_ascii_case(name))
                    })?;
                found.set(*field, value)?;
                &text[name.len()..]
            }
            Item::Fraction(most) => {
                let count = text
                    .bytes()
                    .take_while(u8::is_ascii_digit)
                    .count()
                    .min(*most);
                if count == 0 {
                    return None;
                }
                // Up to nine digits, of which a timestamp keeps six.
                let nanos: i64 = format!("{:0<9}", &text[..count]).parse().ok()?;
                found.set(Field::Micro, nanos / 1000)?;
                &text[count..]
            }
            Item::ZoneName(_) => {
                let (zone, rest) = read_zone(text)?;
                found.zone = Some(zone);
                rest
            }
            Item::FromGmt { full } => {
                let (offset, rest) = read_from_gmt(text, *full)?;
                found.zone = Some(Zone::Fixed(offset));
                rest
            }
            Item::Offset { zero, form } => {
                let (offset, rest) = match text.strip_prefix(['Z', 'z']) {
                    Some(rest) if *zero == "Z" => (0, rest),
                    _ => form.read(text)?,
                };
                found.zone = Some(Zone::Fixed(offset));
                rest
            }
            Item::Optional(items) => {
                let mut attempt = found.clone();
                match read_items(items, text, &mut attempt) {
                    Some(rest) => {
                        *found = attempt;
                        rest
                    }
                    None => text,
                }
            }
        };
    }
    Some(text)
}

/// The text without this start, in upper or lower case.
fn strip<'a>(text: &'a str, start: &str) -> Option<&'a str> {
    let same = text.get(..start.len())?.eq_ignore_ascii_case(start);
    same.then(|| &text[start.len()..])
}

/// A zone by its name, its offset, or both as in `UTC+01:00`.
fn read_zone(text: &str) -> Option<(Zone, &str)> {
    let end = |char: char| !char.is_ascii_alphanumeric() && !"/_+-".contains(char);
    let (name, rest) = text.split_at(text.find(end).unwrap_or(text.len()));
    let after = ["UTC", "GMT", "UT"]
        .iter()
        .find_map(|start| strip(text, start))
        .unwrap_or(text);
    if after.starts_with(['+', '-']) {
        let (offset, rest) = Offset::IN_NAME.read(after)?;
        return Some((Zone::Fixed(offset), rest));
    }
    Some((Zone::parse(name).or_else(|| Zone::in_any_case(name))?, rest))
}

/// `GMT`, and after it perhaps an offset: `+8` or `-3:30`, or always `+08:00` in full.
fn read_from_gmt(text: &str, full: bool) -> Option<(i64, &str)> {
    let rest = strip(text, "GMT")?;
    let sign = match rest.as_bytes().first() {
        Some(b'+') => 1,
        Some(b'-') => -1,
        _ => return Some((0, rest)),
    };
    if full {
        return Offset::IN_NAME.read(rest);
    }
    let digits = &rest[1..];
    let count = digits
        .bytes()
        .take(2)
        .take_while(u8::is_ascii_digit)
        .count();
    let hours = digits[..count].parse().ok()?;
    let mut rest = &digits[count..];
    let mut parts = [0; 2];
    for part in &mut parts {
        match rest.strip_prefix(':').and_then(two_digits) {
            Some(found) => (*part, rest) = found,
            None => break,
        }
    }
    offset(sign, hours, parts).map(|seconds| (seconds, rest))
}

impl Number {
    fn read<'a>(&self, text: &'a str) -> Option<(i64, &'a str)> {
        let (negative, plus, digits) = match text.as_bytes().first()? {
            b'-' => (true, false, &text[1..]),
            b'+' => (false, true, &text[1..]),
            _ => (false, false, text),
        };
        let allowed = match self.sign {
            Sign::Normal => !plus,
            Sign::Never => !plus && !negative,
            Sign::ExceedsPad => true,
        };
        if !allowed {
            return None;
        }
        let available = digits.bytes().take_while(u8::is_ascii_digit).count();
        let count = if self.is_fixed {
            self.most
        } else {
            // Leaves the digits of the numbers that follow without a sign between them.
            let all = available.min(self.most + self.reserved);
            all.saturating_sub(self.reserved).max(self.least)
        };
        if available < count || count > 18 {
            return None;
        }
        if self.sign == Sign::ExceedsPad && !negative && plus != (count > self.least) {
            return None;
        }
        let value: i64 = digits[..count].parse().ok()?;
        if negative && value == 0 {
            return None;
        }
        let is_year = matches!(self.field, Field::Year | Field::YearOfEra);
        let value = match self.most {
            2 if is_year => 2000 + value,
            _ if negative => -value,
            _ => value,
        };
        Some((value, &digits[count..]))
    }
}

impl Found {
    /// Keeps a value. A part that was read twice must be the same.
    fn set(&mut self, field: Field, value: i64) -> Option<()> {
        let known = &mut self.fields[field as usize];
        if known.is_some_and(|known| known != value) {
            return None;
        }
        *known = Some(value);
        Some(())
    }

    fn get(&self, field: Field) -> Option<i64> {
        self.fields[field as usize]
    }

    /// A part inside its range, or `None` as the outer value when it is outside.
    fn within(&self, field: Field, least: i64, most: i64) -> Option<Option<i64>> {
        match self.get(field) {
            Some(value) if !(least..=most).contains(&value) => None,
            value => Some(value),
        }
    }

    fn resolve(&self) -> Option<i64> {
        let year = match (self.get(Field::Year), self.get(Field::YearOfEra)) {
            (Some(year), _) => Some(year),
            (None, Some(year)) if year < 1 => return None,
            (None, Some(year)) if self.get(Field::Era) == Some(0) => Some(1 - year),
            (None, year) => year,
        };
        if year.is_some_and(|year| year.abs() > 300_000) {
            return None;
        }
        let month = self.within(Field::Month, 1, 12)?;
        let date = self.within(Field::Day, 1, 31)?;
        let of_year = self.within(Field::DayOfYear, 1, 366)?;
        let day = match (year, of_year) {
            (Some(year), Some(of_year)) => {
                if of_year == 366 && !is_leap(year) {
                    return None;
                }
                let day = days_of(year, 1, 1) + of_year - 1;
                let (_, real_month, real_date) = civil(day);
                if month.is_some_and(|month| month != real_month)
                    || date.is_some_and(|date| date != real_date)
                {
                    return None;
                }
                day
            }
            _ => checked_day(year.unwrap_or(1970), month.unwrap_or(1), date.unwrap_or(1))?,
        };

        let half = self.get(Field::HalfOfDay);
        let from_1 = self
            .within(Field::HalfHourFrom1, 1, 12)?
            .map(|hour| hour % 12);
        let half_hour = self.within(Field::HalfHour, 0, 11)?.or(from_1);
        let from_1 = self.within(Field::HourFrom1, 1, 24)?.map(|hour| hour % 24);
        let whole = self.within(Field::Hour, 0, 23)?.or(from_1);
        let hour = match (whole, half_hour) {
            (Some(hour), half_hour) => {
                if half_hour.is_some_and(|half_hour| half_hour != hour % 12)
                    || half.is_some_and(|half| half != hour / 12)
                {
                    return None;
                }
                hour
            }
            (None, half_hour) => half_hour.unwrap_or(0) + half.unwrap_or(0) * 12,
        };
        let minute = self.within(Field::Minute, 0, 59)?.unwrap_or(0);
        let second = self.within(Field::Second, 0, 59)?.unwrap_or(0);
        let micros = ((hour * 60 + minute) * 60 + second) * MICROS_OF_SECOND
            + self.get(Field::Micro).unwrap_or(0);
        let local = day.checked_mul(MICROS_OF_DAY)?.checked_add(micros)?;
        match self.zone {
            Some(zone) => zone.to_utc(local),
            None => Some(local),
        }
    }
}
