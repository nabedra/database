//! Regular expressions as Java writes them, which is what PySpark takes.
//!
//! The `regex` crate finds matches in linear time, whatever the pattern and the text. Its
//! syntax is nearly Java's, but `\d`, `\w`, `\s`, `.` and `(?i)` mean something else, so a
//! pattern is translated first. What can't be matched in linear time is refused by name:
//! looking ahead or behind, references to a group, and possessive or atomic parts.

use ::regex::Regex;

use super::kernel::Writer;

const DIGITS: &str = "0-9";
const WORD: &str = "0-9A-Za-z_";
const SPACE: &str = r"\t\n\x0B\f\r\x20";
const HORIZONTAL: &str = r"\t\x20\xA0\u{1680}\u{180E}\u{2000}-\u{200A}\u{202F}\u{205F}\u{3000}";
const VERTICAL: &str = r"\n\x0B\f\r\u{85}\u{2028}\u{2029}";
const NOT_END_OF_LINE: &str = r"[^\n\r\u{85}\u{2028}\u{2029}]";

/// The classes with a name in Java that hold only ASCII.
const NAMED: [(&str, &str); 13] = [
    ("Lower", "a-z"),
    ("Upper", "A-Z"),
    ("ASCII", r"\x00-\x7F"),
    ("Alpha", "A-Za-z"),
    ("Digit", DIGITS),
    ("Alnum", "0-9A-Za-z"),
    ("Punct", r"\x21-\x2F\x3A-\x40\x5B-\x60\x7B-\x7E"),
    ("Graph", r"\x21-\x7E"),
    ("Print", r"\x20-\x7E"),
    ("Blank", r"\x20\t"),
    ("Cntrl", r"\x00-\x1F\x7F"),
    ("XDigit", "0-9A-Fa-f"),
    ("Space", SPACE),
];

/// Compiles a pattern, or says what is wrong with it.
pub(super) fn compile(pattern: &str) -> Result<Regex, String> {
    let mut translator = Translator {
        chars: pattern.chars().collect(),
        place: 0,
        out: String::with_capacity(pattern.len() * 2),
        flags: Flags::default(),
    };
    translator.pattern()?;
    Regex::new(&translator.out).map_err(|error| {
        let text = error.to_string();
        let last = text.lines().last().unwrap_or_default();
        let reason = last.trim_start_matches("error: ");
        format!("the pattern '{pattern}' isn't valid: {reason}")
    })
}

#[derive(Clone, Copy, Default)]
struct Flags {
    any_case: bool,
    lines: bool,
    dot_all: bool,
}

struct Translator {
    chars: Vec<char>,
    place: usize,
    out: String,
    flags: Flags,
}

/// What an escape such as `\n` or `\d` stands for.
enum Escape {
    Char(char),
    /// The inside of a class, and whether it is everything else.
    Class(String, bool),
    /// Something that only stands outside a class.
    Other(&'static str),
}

fn unsupported<T>(what: &str) -> Result<T, String> {
    Err(format!("its pattern has {what}, which isn't supported"))
}

impl Translator {
    fn peek(&self) -> Option<char> {
        self.chars.get(self.place).copied()
    }

    fn next(&mut self) -> Option<char> {
        let char = self.peek();
        self.place += 1;
        char
    }

    fn take(&mut self, wanted: char) -> bool {
        let found = self.peek() == Some(wanted);
        self.place += found as usize;
        found
    }

    fn starts_with(&self, text: &str) -> bool {
        let mut rest = self.chars[self.place.min(self.chars.len())..].iter();
        text.chars().all(|char| rest.next() == Some(&char))
    }

    fn pattern(&mut self) -> Result<(), String> {
        let mut outer = Vec::new();
        while let Some(char) = self.next() {
            match char {
                '\\' if self.take('Q') => {
                    while self.place < self.chars.len() && !self.starts_with("\\E") {
                        let char = self.chars[self.place];
                        self.place += 1;
                        self.literal(char);
                    }
                    self.place += 2;
                }
                '\\' => match self.escape()? {
                    Escape::Char(char) => self.literal(char),
                    Escape::Class(class, negated) => self.class_of(&class, negated),
                    Escape::Other(text) => self.out.push_str(text),
                },
                '[' => self.class()?,
                '(' => {
                    outer.push(self.flags);
                    if self.group()? {
                        // Flags alone hold until the end of the group around them.
                        outer.pop();
                    }
                }
                ')' => {
                    self.flags = outer.pop().unwrap_or(self.flags);
                    self.out.push(')');
                }
                '.' if self.flags.dot_all => self.out.push_str("(?s:.)"),
                '.' => self.out.push_str(NOT_END_OF_LINE),
                '^' if self.flags.lines => self.out.push_str("(?m:^)"),
                '$' if self.flags.lines => self.out.push_str("(?m:$)"),
                '^' | '$' | '|' => self.out.push(char),
                '*' | '+' | '?' => {
                    self.out.push(char);
                    self.after_repeat()?;
                }
                '{' => {
                    self.out.push(char);
                    while let Some(char) = self.next() {
                        self.out.push(char);
                        if char == '}' {
                            break;
                        }
                    }
                    self.after_repeat()?;
                }
                char => self.literal(char),
            }
        }
        Ok(())
    }

    fn after_repeat(&mut self) -> Result<(), String> {
        if self.take('?') {
            self.out.push('?');
        } else if self.peek() == Some('+') {
            return unsupported("a possessive repetition");
        }
        match self.peek() {
            Some('*' | '+' | '?' | '{') => unsupported("a repetition of a repetition"),
            _ => Ok(()),
        }
    }

    /// The start of a group. Returns whether it was only flags.
    fn group(&mut self) -> Result<bool, String> {
        if !self.take('?') {
            self.out.push('(');
            return Ok(false);
        }
        match self.peek() {
            Some('=' | '!') => return unsupported("a look ahead"),
            Some('>') => return unsupported("an atomic group"),
            Some('<') => {
                self.place += 1;
                if matches!(self.peek(), Some('=' | '!')) {
                    return unsupported("a look behind");
                }
                self.out.push_str("(?P<");
                while let Some(char) = self.next() {
                    self.out.push(char);
                    if char == '>' {
                        break;
                    }
                }
                return Ok(false);
            }
            _ => {}
        }
        let mut on = true;
        loop {
            match self.next() {
                Some('-') => on = false,
                Some('i') => self.flags.any_case = on,
                Some('m') => self.flags.lines = on,
                Some('s') => self.flags.dot_all = on,
                Some(':') => {
                    self.out.push_str("(?:");
                    return Ok(false);
                }
                Some(')') => return Ok(true),
                Some(flag) => return unsupported(&format!("the flag {flag}")),
                None => return Err("its pattern has a group without an end".into()),
            }
        }
    }

    fn literal(&mut self, char: char) {
        if self.flags.any_case && char.is_ascii_alphabetic() {
            self.out.push('[');
            self.out.push(char);
            self.out.push(swapped(char));
            self.out.push(']');
        } else {
            self.out
                .push_str(&::regex::escape(char.encode_utf8(&mut [0; 4])));
        }
    }

    fn class_of(&mut self, class: &str, negated: bool) {
        self.out.push_str(if negated { "[^" } else { "[" });
        self.out.push_str(class);
        self.out.push(']');
    }

    /// A class after its opening bracket.
    fn class(&mut self) -> Result<(), String> {
        self.out.push('[');
        if self.take('^') {
            self.out.push('^');
        }
        let mut is_first = true;
        loop {
            let Some(char) = self.next() else {
                return Err("its pattern has a [ without its ]".into());
            };
            let start = match char {
                ']' if !is_first => {
                    self.out.push(']');
                    return Ok(());
                }
                '[' => {
                    self.class()?;
                    is_first = false;
                    continue;
                }
                '&' if self.peek() == Some('&') => {
                    self.place += 1;
                    self.out.push_str("&&");
                    continue;
                }
                '\\' => match self.escape()? {
                    Escape::Char(char) => char,
                    Escape::Class(class, negated) => {
                        self.class_of(&class, negated);
                        is_first = false;
                        continue;
                    }
                    Escape::Other(_) => return unsupported("a boundary inside a class"),
                },
                char => char,
            };
            is_first = false;
            let is_range = self.peek() == Some('-')
                && !matches!(self.chars.get(self.place + 1), None | Some(']' | '['));
            let end = if is_range {
                self.place += 1;
                match self.next() {
                    Some('\\') => match self.escape()? {
                        Escape::Char(char) => char,
                        _ => return Err("its pattern has a range that ends in a class".into()),
                    },
                    Some(char) => char,
                    None => start,
                }
            } else {
                start
            };
            if end < start {
                return Err(format!(
                    "its pattern has the range {start}-{end}, which is empty"
                ));
            }
            self.range(start, end);
            if self.flags.any_case {
                for (first, last) in [('a', 'z'), ('A', 'Z')] {
                    let (from, to) = (start.max(first), end.min(last));
                    if from <= to {
                        self.range(swapped(from), swapped(to));
                    }
                }
            }
        }
    }

    fn range(&mut self, start: char, end: char) {
        // Written as numbers, so no character has a meaning of its own.
        let text = if start == end {
            format!("\\x{{{:X}}}", start as u32)
        } else {
            format!("\\x{{{:X}}}-\\x{{{:X}}}", start as u32, end as u32)
        };
        self.out.push_str(&text);
    }

    /// An escape after its backslash.
    fn escape(&mut self) -> Result<Escape, String> {
        let Some(char) = self.next() else {
            return Err("its pattern ends in a backslash".into());
        };
        let class = |class: &str, negated| Ok(Escape::Class(class.into(), negated));
        match char {
            'd' | 'D' => class(DIGITS, char == 'D'),
            'w' | 'W' => class(WORD, char == 'W'),
            's' | 'S' => class(SPACE, char == 'S'),
            'h' | 'H' => class(HORIZONTAL, char == 'H'),
            'v' | 'V' => class(VERTICAL, char == 'V'),
            'p' | 'P' => self.property(char == 'P'),
            'b' => Ok(Escape::Other(r"\b")),
            'B' => Ok(Escape::Other(r"\B")),
            'A' => Ok(Escape::Other(r"\A")),
            'z' => Ok(Escape::Other(r"\z")),
            'R' => Ok(Escape::Other(
                r"(?:\r\n|[\n\x0B\f\r\u{85}\u{2028}\u{2029}])",
            )),
            't' => Ok(Escape::Char('\t')),
            'n' => Ok(Escape::Char('\n')),
            'r' => Ok(Escape::Char('\r')),
            'f' => Ok(Escape::Char('\x0C')),
            'a' => Ok(Escape::Char('\x07')),
            'e' => Ok(Escape::Char('\x1B')),
            '0' => {
                let most = match self.peek() {
                    Some('0'..='3') => 3,
                    _ => 2,
                };
                self.code(8, 1, most)
            }
            'x' if self.take('{') => {
                let code = self.code(16, 1, 6)?;
                match self.take('}') {
                    true => Ok(code),
                    false => Err("its pattern has \\x{ without its }".into()),
                }
            }
            'x' => self.code(16, 2, 2),
            'u' => self.code(16, 4, 4),
            'c' => match self.next() {
                Some(char) if char.is_ascii() => Ok(Escape::Char((char as u8 ^ 64) as char)),
                _ => Err("its pattern has \\c without a letter".into()),
            },
            '1'..='9' | 'k' => unsupported("a reference to a group"),
            char if char.is_ascii_alphabetic() => unsupported(&format!("\\{char}")),
            char => Ok(Escape::Char(char)),
        }
    }

    /// A character by its number.
    fn code(&mut self, base: u32, least: usize, most: usize) -> Result<Escape, String> {
        let mut code = 0;
        let mut count = 0;
        while count < most
            && let Some(digit) = self.peek().and_then(|char| char.to_digit(base))
        {
            code = code * base + digit;
            count += 1;
            self.place += 1;
        }
        match char::from_u32(code) {
            Some(char) if count >= least => Ok(Escape::Char(char)),
            _ => Err("its pattern has a character by a number that doesn't exist".into()),
        }
    }

    /// A property such as `\p{Alpha}`, `\p{Lu}`, `\p{IsLatin}` or `\pL`.
    fn property(&mut self, negated: bool) -> Result<Escape, String> {
        let mut name = String::new();
        if self.take('{') {
            loop {
                match self.next() {
                    Some('}') => break,
                    Some(char) => name.push(char),
                    None => return Err("its pattern has \\p{ without its }".into()),
                }
            }
        } else {
            name.extend(self.next());
        }
        if self.flags.any_case && (name == "Lower" || name == "Upper") {
            name = "Alpha".into();
        }
        if let Some((_, class)) = NAMED.iter().find(|(known, _)| *known == name) {
            return Ok(Escape::Class((*class).into(), negated));
        }
        let is_name = |char: char| char.is_ascii_alphanumeric() || "_= ".contains(char);
        if name.is_empty()
            || name.starts_with("In")
            || name.starts_with("java")
            || !name.chars().all(is_name)
        {
            return unsupported(&format!("\\p{{{name}}}"));
        }
        let known = name.strip_prefix("Is").unwrap_or(&name);
        Ok(Escape::Class(format!("\\p{{{known}}}"), negated))
    }
}

fn swapped(char: char) -> char {
    match char.is_ascii_lowercase() {
        true => char.to_ascii_uppercase(),
        false => char.to_ascii_lowercase(),
    }
}

/// What takes the place of a match: text, and `$1` or `${name}` for a group.
pub(super) struct Replacement(Vec<Part>);

enum Part {
    Text(String),
    Group(usize),
}

impl Replacement {
    pub fn parse(text: &str, regex: &Regex) -> Result<Self, String> {
        let mut parts = Vec::new();
        let mut plain = String::new();
        let mut chars = text.chars().peekable();
        while let Some(char) = chars.next() {
            let group = match char {
                '\\' => match chars.next() {
                    Some(char) => {
                        plain.push(char);
                        continue;
                    }
                    None => return Err("the replacement ends in a backslash".into()),
                },
                '$' if chars.next_if_eq(&'{').is_some() => {
                    let name: String = chars.by_ref().take_while(|char| *char != '}').collect();
                    let mut names = regex.capture_names();
                    names
                        .position(|known| known == Some(&name))
                        .ok_or_else(|| format!("the pattern has no group {name}"))?
                }
                '$' => {
                    let digit = chars.next().and_then(|char| char.to_digit(10));
                    let Some(digit) = digit else {
                        return Err("the replacement has a $ without a group, write \\$".into());
                    };
                    let mut group = digit as usize;
                    // More digits belong to the number as long as that group exists.
                    while let Some(digit) = chars.peek().and_then(|char| char.to_digit(10)) {
                        let longer = group * 10 + digit as usize;
                        if longer >= regex.captures_len() {
                            break;
                        }
                        group = longer;
                        chars.next();
                    }
                    if group >= regex.captures_len() {
                        return Err(format!("the pattern has no group {group}"));
                    }
                    group
                }
                char => {
                    plain.push(char);
                    continue;
                }
            };
            parts.push(Part::Text(std::mem::take(&mut plain)));
            parts.push(Part::Group(group));
        }
        parts.push(Part::Text(plain));
        Ok(Self(parts))
    }

    /// Writes the text with every match replaced.
    pub fn write(&self, regex: &Regex, text: &str, out: &mut Writer) {
        let mut captures = regex.capture_locations();
        let (mut copied, mut from) = (0, 0);
        while from <= text.len()
            && let Some(found) = regex.captures_read_at(&mut captures, text, from)
        {
            out.push(&text[copied..found.start()]);
            for part in &self.0 {
                match part {
                    Part::Text(text) => out.push(text),
                    Part::Group(group) => {
                        if let Some((start, end)) = captures.get(*group) {
                            out.push(&text[start..end]);
                        }
                    }
                }
            }
            copied = found.end();
            // After an empty match the next one starts a character later, as in Java.
            from = found.end();
            if found.is_empty() {
                from += text[from..].chars().next().map_or(1, char::len_utf8);
            }
        }
        out.push(&text[copied..]);
    }
}
