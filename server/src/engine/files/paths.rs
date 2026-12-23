//! Which files a path means, and which paths a user may name at all.
use crate::{columns::invalid, protocol::ProtocolError};
use std::sync::OnceLock;

/// The variable that says where users may read files and write them.
const ALLOWED: &str = "NABEDRA_FILES";
const LONGEST_PATH: usize = 1024;
/// Patterns that `{a,b}` stands for.
const MOST_CHOICES: usize = 256;
const MOST_WILD: usize = 32;

/// A bucket and the start of the keys in it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Prefix {
    bucket: String,
    /// Empty, or without the `/` at its end.
    key: String,
}

impl Prefix {
    fn parse(text: &str) -> Option<Self> {
        let (bucket, key) = match text.strip_prefix("s3://")?.split_once('/') {
            Some((bucket, key)) => (bucket, key.trim_end_matches('/')),
            None => (text.strip_prefix("s3://")?, ""),
        };
        let named = |byte: u8| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'.')
        };
        let is_bucket = (3..=63).contains(&bucket.len()) && bucket.bytes().all(named);
        is_bucket.then(|| Self {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
        })
    }

    fn has(&self, bucket: &str, key: &str) -> bool {
        self.bucket == bucket
            && (self.key.is_empty()
                || key
                    .strip_prefix(&self.key)
                    .is_some_and(|rest| rest.is_empty() || rest.starts_with('/')))
    }
}

impl std::fmt::Display for Prefix {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(out, "s3://{}/{}", self.bucket, self.key)
    }
}

/// Reads the settings, the first time that it is called.
pub(crate) fn prepare() -> Result<(), ProtocolError> {
    allowed().map(drop)
}

fn allowed() -> Result<&'static [Prefix], ProtocolError> {
    static PLACES: OnceLock<Vec<Prefix>> = OnceLock::new();
    if let Some(places) = PLACES.get() {
        return Ok(places);
    }
    let var = |name: &str| std::env::var(name).ok();
    let own = var("NABEDRA_S3_BUCKET").map(|bucket| Prefix {
        bucket,
        key: var("NABEDRA_S3_PREFIX")
            .unwrap_or_else(|| "nabedra-v0/".into())
            .trim_end_matches('/')
            .to_owned(),
    });
    let found = read_places(&var(ALLOWED).unwrap_or_default(), own.as_ref())?;
    Ok(PLACES.get_or_init(|| found))
}

fn read_places(text: &str, own: Option<&Prefix>) -> Result<Vec<Prefix>, ProtocolError> {
    let places = text.split(',').map(str::trim).filter(|one| !one.is_empty());
    places
        .map(|one| {
            let place = Prefix::parse(one).ok_or_else(|| {
                invalid(format!(
                    "{ALLOWED} has \"{one}\", which isn't like s3://bucket/folder"
                ))
            })?;
            // Whoever could write there could change tables without anybody noticing.
            if let Some(own) = own
                && (place.has(&own.bucket, &own.key) || own.has(&place.bucket, &place.key))
            {
                return Err(invalid(format!(
                    "{ALLOWED} has {place}, where the database keeps its own files ({own}). Give \
                     another folder or another bucket"
                )));
            }
            Ok(place)
        })
        .collect()
}

/// A path of a user, which this server may use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Path {
    pub bucket: String,
    pub key: String,
}

impl Path {
    pub fn parse(text: &str) -> Result<Self, ProtocolError> {
        let shown = nabedra_protocol::types::shorten(text);
        if text.len() > LONGEST_PATH {
            return Err(invalid(format!(
                "the path \"{shown}\" has more than {LONGEST_PATH} bytes"
            )));
        }
        let found = text
            .strip_prefix("s3://")
            .and_then(|rest| rest.split_once('/'));
        let Some((bucket, key)) = found.filter(|(bucket, _)| !bucket.is_empty()) else {
            return Err(invalid(format!(
                "\"{shown}\" is no path of files. The server reads them from a bucket: \
                 s3://bucket/folder/*.parquet"
            )));
        };
        let places = allowed()?;
        // What comes before the first part that can be anything.
        let fixed = fixed(key);
        if !places.iter().any(|place| place.has(bucket, fixed)) {
            let message = if places.is_empty() {
                format!(
                    "this server reads and writes no files outside its tables. Who runs it allows \
                     \"{shown}\" with {ALLOWED}=s3://{bucket}/..."
                )
            } else {
                let places: Vec<_> = places.iter().map(Prefix::to_string).collect();
                format!(
                    "\"{shown}\" is outside the places whose files this server may use: {}",
                    places.join(", ")
                )
            };
            return Err(invalid(message));
        }
        Ok(Self {
            bucket: bucket.to_owned(),
            key: key.to_owned(),
        })
    }

    pub fn fixed(&self) -> &str {
        fixed(&self.key)
    }

    pub fn is_pattern(&self) -> bool {
        self.fixed().len() < self.key.len()
    }
}

fn fixed(key: &str) -> &str {
    let end = key.find(['*', '?', '[', '{']).unwrap_or(key.len());
    &key[..end]
}

/// One of several names.
#[derive(Debug)]
enum Token {
    One(char),
    /// `?`
    Any,
    /// `[a-c]`, and whether it is `[!a-c]`.
    Set(Vec<(char, char)>, bool),
    /// `*`
    Many,
    /// `**`
    Everything,
    /// The two after it can be left out.
    Maybe,
}

/// A path with `*`, `?`, `[abc]`, `{a,b}` and `**` for any folders.
pub(crate) struct Pattern {
    choices: Vec<Vec<Token>>,
    /// It names files that start with `_` or `.` itself.
    hidden: bool,
}

impl Pattern {
    pub fn parse(key: &str) -> Result<Self, ProtocolError> {
        let wrong = |what: &str| invalid(format!("the pattern \"{key}\" {what}"));
        let mut open = vec![key.to_owned()];
        let mut flat = Vec::new();
        while let Some(one) = open.pop() {
            let Some(start) = one.find('{') else {
                flat.push(one);
                continue;
            };
            let mut depth = 0;
            let mut commas = vec![start];
            let mut end = None;
            for (at, char) in one.char_indices().skip_while(|(at, _)| *at < start) {
                match char {
                    '{' => depth += 1,
                    '}' => depth -= 1,
                    ',' if depth == 1 => commas.push(at),
                    _ => {}
                }
                if depth == 0 {
                    end = Some(at);
                    break;
                }
            }
            let end = end.ok_or_else(|| wrong("has a { without its }"))?;
            commas.push(end);
            for pair in commas.windows(2) {
                let choice = &one[pair[0] + 1..pair[1]];
                open.push(format!("{}{choice}{}", &one[..start], &one[end + 1..]));
            }
            if open.len() + flat.len() > MOST_CHOICES {
                return Err(wrong("has too many choices"));
            }
        }
        let choices = flat
            .iter()
            .map(|one| tokens(one).ok_or_else(|| wrong("has a [ without its ]")))
            .collect::<Result<Vec<_>, _>>()?;
        let wild = |one: &Vec<Token>| {
            let many = |token: &&Token| matches!(token, Token::Many | Token::Everything);
            one.iter().filter(many).count()
        };
        if choices.iter().any(|one| wild(one) > MOST_WILD) {
            return Err(wrong("has too many *"));
        }
        Ok(Self {
            choices,
            hidden: has_hidden(key),
        })
    }

    pub fn matches(&self, key: &str) -> bool {
        let chars: Vec<char> = key.chars().collect();
        (self.hidden || !has_hidden(key)) && self.choices.iter().any(|one| matches(one, &chars))
    }
}

/// Whether a file or a folder starts with `_` or `.`, as those that aren't data do.
pub(crate) fn has_hidden(key: &str) -> bool {
    key.split('/').any(|name| name.starts_with(['_', '.']))
}

fn tokens(pattern: &str) -> Option<Vec<Token>> {
    let mut found = Vec::new();
    let mut chars = pattern.chars().peekable();
    while let Some(char) = chars.next() {
        found.push(match char {
            '?' => Token::Any,
            '*' if chars.next_if_eq(&'*').is_some() => {
                while chars.next_if_eq(&'*').is_some() {}
                // `a/**/b` is `a/b` too.
                let whole = matches!(found.last(), None | Some(Token::One('/')));
                if whole && chars.next_if_eq(&'/').is_some() {
                    found.extend([Token::Maybe, Token::Everything, Token::One('/')]);
                    continue;
                }
                Token::Everything
            }
            '*' => Token::Many,
            '[' => {
                let not = chars.next_if(|char| matches!(char, '!' | '^')).is_some();
                let mut set = Vec::new();
                loop {
                    let from = chars.next()?;
                    if from == ']' && !set.is_empty() {
                        break;
                    }
                    let mut to = from;
                    let mut ahead = chars.clone();
                    if ahead.next() == Some('-') && ahead.peek().is_some_and(|next| *next != ']') {
                        chars.next();
                        to = chars.next()?;
                    }
                    set.push((from, to));
                }
                Token::Set(set, not)
            }
            other => Token::One(other),
        });
    }
    Some(found)
}

fn matches(tokens: &[Token], key: &[char]) -> bool {
    // Which tokens can come next after the characters so far.
    let mut now = vec![false; tokens.len() + 1];
    let through = |now: &mut Vec<bool>| {
        for at in 0..tokens.len() {
            match tokens[at] {
                Token::Many | Token::Everything => now[at + 1] |= now[at],
                Token::Maybe => {
                    now[at + 1] |= now[at];
                    now[at + 3] |= now[at];
                }
                _ => {}
            }
        }
    };
    now[0] = true;
    through(&mut now);
    for char in key {
        let mut next = vec![false; tokens.len() + 1];
        for (at, token) in tokens.iter().enumerate().filter(|(at, _)| now[*at]) {
            match token {
                Token::Everything => next[at] = true,
                Token::Maybe => {}
                Token::Many => next[at] |= *char != '/',
                Token::Any => next[at + 1] |= *char != '/',
                Token::One(one) => next[at + 1] |= one == char,
                Token::Set(set, not) => {
                    let inside = set.iter().any(|(from, to)| (from..=to).contains(&char));
                    next[at + 1] |= *char != '/' && inside != *not;
                }
            }
        }
        through(&mut next);
        now = next;
    }
    now[tokens.len()]
}
