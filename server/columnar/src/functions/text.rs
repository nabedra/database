//! Texts. Positions and lengths count characters, not bytes.

use std::sync::Arc;

use arrow_array::types::Int64Type;
use arrow_array::{Array, ListArray};
use arrow_buffer::{BooleanBuffer, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use sha2::{Digest, Sha256};

use super::bound::{Args, Bound, Function};
use super::kernel::{
    Side, Texts, Writer, bools, each_optional, each_valid, is_valid, map, primitive, write_texts,
};
use super::regex::{Replacement, compile};
use crate::{Error, Result};

/// A function that writes a text from one text.
macro_rules! rewrite {
    ($name:literal, $f:expr) => {
        Function {
            name: $name,
            takes: "a text",
            bind: |args| rewrite(args, $f),
        }
    };
}

/// A question about two texts.
macro_rules! question {
    ($name:literal, $f:expr) => {
        Function {
            name: $name,
            takes: "two texts",
            bind: |args| question(args, $f),
        }
    };
}

pub(super) const FUNCTIONS: &[Function] = &[
    rewrite!("lower", |text, out| {
        if text.is_ascii() {
            out.bytes
                .extend(text.bytes().map(|byte| byte.to_ascii_lowercase()));
        } else {
            out.push(&text.to_lowercase());
        }
    }),
    rewrite!("upper", |text, out| {
        if text.is_ascii() {
            out.bytes
                .extend(text.bytes().map(|byte| byte.to_ascii_uppercase()));
        } else {
            out.push(&text.to_uppercase());
        }
    }),
    rewrite!("title", title),
    rewrite!("trim", |text, out| out.push(text.trim_matches(' '))),
    rewrite!("trim_start", |text, out| out
        .push(text.trim_start_matches(' '))),
    rewrite!("trim_end", |text, out| out.push(text.trim_end_matches(' '))),
    Function {
        name: "length",
        takes: "a text",
        bind: |args| {
            args.count(1, 1)?;
            args.text(0)?;
            args.strict(DataType::Int64, false, |values, rows, nulls| {
                let texts = values[0].texts();
                let out = each_valid(rows, nulls.as_ref(), |row| Ok(length(texts.at(row))))?;
                Ok(primitive::<Int64Type>(out, nulls, &DataType::Int64))
            })
        },
    },
    question!("contains", |text, part| text.contains(part)),
    question!("starts_with", |text, part| text.starts_with(part)),
    question!("ends_with", |text, part| text.ends_with(part)),
    Function {
        name: "find",
        takes: "two texts",
        bind: |args| {
            args.count(2, 2)?;
            args.text(0)?;
            args.text(1)?;
            args.strict(DataType::Int64, false, |values, rows, nulls| {
                let (texts, parts) = (values[0].texts(), values[1].texts());
                let out = each_valid(rows, nulls.as_ref(), |row| {
                    let text = texts.at(row);
                    let place = text.find(parts.at(row));
                    Ok(place.map_or(-1, |place| length(&text[..place])))
                })?;
                Ok(primitive::<Int64Type>(out, nulls, &DataType::Int64))
            })
        },
    },
    Function {
        name: "matches",
        takes: "a text and a regular expression",
        bind: matches,
    },
    Function {
        name: "extract",
        takes: "a text, a regular expression and the number of one of its groups",
        bind: extract,
    },
    Function {
        name: "replace",
        takes: "three texts",
        bind: replace,
    },
    Function {
        name: "replace_matches",
        takes: "a text, a regular expression and a text",
        bind: replace_matches,
    },
    Function {
        name: "slice",
        takes: "a text, an int for the start and an int for the length",
        bind: slice,
    },
    Function {
        name: "split",
        takes: "two texts",
        bind: split,
    },
    Function {
        name: "concat",
        takes: "texts",
        bind: concat,
    },
    Function {
        name: "pad_start",
        takes: "a text, an int for the length and a text to fill with",
        bind: |args| pad(args, true),
    },
    Function {
        name: "pad_end",
        takes: "a text, an int for the length and a text to fill with",
        bind: |args| pad(args, false),
    },
    Function {
        name: "repeat",
        takes: "a text and an int",
        bind: |mut args| {
            args.count(2, 2)?;
            args.text(0)?;
            args.int(1)?;
            args.strict(DataType::Utf8, false, |values, rows, nulls| {
                let texts = values[0].texts();
                let counts = values[1].side::<Int64Type>();
                write_texts("repeat", rows, nulls, 0, |row, out| {
                    let text = texts.at(row);
                    let count = counts.at(row).max(0) as usize;
                    if text.is_empty() {
                        return Ok(());
                    }
                    out.check(text.len().saturating_mul(count), "repeat")?;
                    (0..count).for_each(|_| out.push(text));
                    Ok(())
                })
            })
        },
    },
    rewrite!("reverse", |text, out| {
        if text.is_ascii() {
            out.bytes.extend(text.bytes().rev());
        } else {
            text.chars().rev().for_each(|char| out.push_char(char));
        }
    }),
    rewrite!("sha256", |text, out| {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for byte in Sha256::digest(text.as_bytes()) {
            let digits = [HEX[(byte >> 4) as usize], HEX[(byte & 15) as usize]];
            out.bytes.extend_from_slice(&digits);
        }
    }),
];

/// How many characters a text has.
fn length(text: &str) -> i64 {
    // Every byte that doesn't continue a character starts one.
    text.bytes().map(|byte| (byte as i8 >= -64) as i64).sum()
}

/// The byte where the character `place` starts, or the end of a shorter text.
fn byte_of(text: &str, place: usize) -> usize {
    if place >= text.len() {
        return text.len();
    }
    if text.is_ascii() {
        return place;
    }
    text.char_indices()
        .nth(place)
        .map_or(text.len(), |(byte, _)| byte)
}

fn rewrite(args: Args, f: fn(&str, &mut Writer)) -> Result<Bound> {
    args.count(1, 1)?;
    args.text(0)?;
    let name = args.name();
    args.strict(DataType::Utf8, false, move |values, rows, nulls| {
        let texts = values[0].texts();
        write_texts(name, rows, nulls, rows * 8, |row, out| {
            f(texts.at(row), out);
            Ok(())
        })
    })
}

fn question(args: Args, f: fn(&str, &str) -> bool) -> Result<Bound> {
    args.count(2, 2)?;
    args.text(0)?;
    args.text(1)?;
    args.strict(DataType::Boolean, false, move |values, rows, nulls| {
        let (texts, parts) = (values[0].texts(), values[1].texts());
        Ok(bools(
            answers(rows, nulls.as_ref(), |row| f(texts.at(row), parts.at(row))),
            nulls,
        ))
    })
}

fn answers(rows: usize, nulls: Option<&NullBuffer>, f: impl Fn(usize) -> bool) -> BooleanBuffer {
    BooleanBuffer::collect_bool(rows, |row| is_valid(nulls, row) && f(row))
}

/// The first letter of each word in its title form and the others in lower case. Words stand
/// between spaces.
fn title(text: &str, out: &mut Writer) {
    for word in text.split_inclusive(' ') {
        let Some(first) = word.chars().next() else {
            continue;
        };
        title_char(first, out);
        // The whole word in lower case first: what a letter becomes can depend on the one before.
        let lower = word.to_lowercase();
        let skip = first.to_lowercase().map(char::len_utf8).sum();
        out.push(&lower[skip..]);
    }
}

/// The title form of a character. It differs from upper case for letters that are written as
/// two, such as `ǆ`, `ß` and Greek vowels with a small iota.
fn title_char(char: char, out: &mut Writer) {
    let single = match char {
        'Ǆ'..='ǆ' => 'ǅ',
        'Ǉ'..='ǉ' => 'ǈ',
        'Ǌ'..='ǌ' => 'ǋ',
        'Ǳ'..='ǳ' => 'ǲ',
        // Georgian has upper case, but not at the start of a word.
        'ა'..='ჿ' => char,
        'ᾀ'..='ᾯ' => char::from_u32(char as u32 | 8).unwrap_or(char),
        'ᾳ' | 'ᾼ' => 'ᾼ',
        'ῃ' | 'ῌ' => 'ῌ',
        'ῳ' | 'ῼ' => 'ῼ',
        _ => {
            let mut upper = char.to_uppercase();
            out.push_char(upper.next().unwrap_or(char));
            for rest in upper {
                match rest {
                    '\u{399}' => out.push_char('\u{345}'),
                    rest if char == 'ŉ' => out.push_char(rest),
                    rest => rest.to_lowercase().for_each(|rest| out.push_char(rest)),
                }
            }
            return;
        }
    };
    out.push_char(single);
}

fn matches(mut args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    let regex = regex(&args)?;
    args.keep(1);
    args.strict(DataType::Boolean, false, move |values, rows, nulls| {
        let texts = values[0].texts();
        Ok(bools(
            answers(rows, nulls.as_ref(), |row| regex.is_match(texts.at(row))),
            nulls,
        ))
    })
}

/// The pattern, which is the second argument, checked once.
fn regex(args: &Args) -> Result<::regex::Regex> {
    args.text(0)?;
    let Some(pattern) = args.text_option(1)? else {
        return Err(args.error("there is no pattern"));
    };
    compile(&pattern).map_err(|what| args.error(what))
}

fn extract(mut args: Args) -> Result<Bound> {
    args.count(2, 3)?;
    let regex = regex(&args)?;
    let groups = regex.captures_len() - 1;
    let group = match args.int_option(2)? {
        Some(group) if (0..=groups as i64).contains(&group) => group as usize,
        Some(group) => {
            return Err(args.error(format_args!(
                "group {group} was asked for and the pattern has {groups}"
            )));
        }
        None => groups.min(1),
    };
    args.keep(1);
    args.strict(DataType::Utf8, true, move |values, rows, nulls| {
        let texts = values[0].texts();
        let mut captures = regex.capture_locations();
        let (parts, nulls) = each_optional(rows, nulls, |row| {
            let text = texts.at(row);
            Ok(regex
                .captures_read(&mut captures, text)
                .and_then(|_| captures.get(group))
                .map(|(start, end)| &text[start..end]))
        })?;
        write_texts("extract", rows, nulls, rows * 8, |row, out| {
            out.push(parts[row]);
            Ok(())
        })
    })
}

fn replace(args: Args) -> Result<Bound> {
    args.count(3, 3)?;
    (0..3).try_for_each(|place| args.text(place))?;
    args.strict(DataType::Utf8, false, |values, rows, nulls| {
        let [texts, old, new]: [Texts; 3] = std::array::from_fn(|place| values[place].texts());
        write_texts("replace", rows, nulls, rows * 8, |row, out| {
            let (text, old, new) = (texts.at(row), old.at(row), new.at(row));
            if old.is_empty() {
                out.push(text);
                return Ok(());
            }
            let mut copied = 0;
            for (place, _) in text.match_indices(old) {
                out.push(&text[copied..place]);
                out.check(new.len(), "replace")?;
                out.push(new);
                copied = place + old.len();
            }
            out.push(&text[copied..]);
            Ok(())
        })
    })
}

fn replace_matches(args: Args) -> Result<Bound> {
    args.count(3, 3)?;
    let regex = regex(&args)?;
    args.text(2)?;
    // One replacement for every row is read once, and a mistake in it is found now.
    let constant = match args.text_option(2) {
        Ok(Some(text)) => Some(Replacement::parse(&text, &regex).map_err(|what| args.error(what))?),
        _ => None,
    };
    args.strict(DataType::Utf8, false, move |values, rows, nulls| {
        let (texts, replacements) = (values[0].texts(), values[2].texts());
        write_texts("replace_matches", rows, nulls, rows * 8, |row, out| {
            match &constant {
                Some(replacement) => replacement.write(&regex, texts.at(row), out),
                None => {
                    let text = replacements.at(row);
                    let replacement =
                        Replacement::parse(text, &regex).map_err(|_| Error::Invalid {
                            value: text.into(),
                            to: "replacement for this pattern",
                        })?;
                    replacement.write(&regex, texts.at(row), out);
                }
            }
            out.check(0, "replace_matches")
        })
    })
}

/// From a start and with a length, in characters. A negative start counts from the end.
fn slice(mut args: Args) -> Result<Bound> {
    args.count(2, 3)?;
    args.text(0)?;
    args.int(1)?;
    if args.len() == 3 {
        args.int(2)?;
    }
    args.strict(DataType::Utf8, false, |values, rows, nulls| {
        let texts = values[0].texts();
        let starts = values[1].side::<Int64Type>();
        let lengths = match values.get(2) {
            Some(lengths) => lengths.side::<Int64Type>(),
            None => Side::One(i64::MAX),
        };
        write_texts("slice", rows, nulls, rows * 8, |row, out| {
            let (text, start) = (texts.at(row), starts.at(row));
            let start = match start < 0 {
                true => start.saturating_add(length(text)),
                false => start,
            };
            // A start before the text uses up part of the length.
            let end = start.saturating_add(lengths.at(row)).max(0) as usize;
            let start = start.max(0) as usize;
            if start < end {
                let from = byte_of(text, start);
                let rest = &text[from..];
                out.push(&rest[..byte_of(rest, end - start)]);
            }
            Ok(())
        })
    })
}

fn split(args: Args) -> Result<Bound> {
    args.count(2, 2)?;
    args.text(0)?;
    args.text(1)?;
    let item = Arc::new(Field::new_list_field(DataType::Utf8, true));
    args.strict(
        DataType::List(item.clone()),
        false,
        move |values, rows, nulls| {
            let (texts, separators) = (values[0].texts(), values[1].texts());
            let mut writer = Writer::new(rows, rows * 8);
            let mut offsets = Vec::with_capacity(rows + 1);
            let mut count = 0;
            offsets.push(0);
            for row in 0..rows {
                if is_valid(nulls.as_ref(), row) {
                    let (text, separator) = (texts.at(row), separators.at(row));
                    let mut add = |part: &str| {
                        writer.push(part);
                        count += 1;
                        writer.end("split")
                    };
                    if separator.is_empty() && !text.is_empty() {
                        // Every character by itself.
                        for char in text.chars() {
                            add(char.encode_utf8(&mut [0; 4]))?;
                        }
                    } else if separator.is_empty() {
                        add("")?;
                    } else {
                        text.split(separator).try_for_each(add)?;
                    }
                }
                offsets.push(count);
            }
            let offsets = OffsetBuffer::new(offsets.into());
            let items = writer.texts(None)?;
            Ok(
                Arc::new(ListArray::try_new(item.clone(), offsets, items, nulls)?)
                    as Arc<dyn Array>,
            )
        },
    )
}

fn concat(args: Args) -> Result<Bound> {
    args.count(1, usize::MAX)?;
    (0..args.len()).try_for_each(|place| args.text(place))?;
    args.strict(DataType::Utf8, false, |values, rows, nulls| {
        let parts: Vec<_> = values.iter().map(|value| value.texts()).collect();
        write_texts("concat", rows, nulls, rows * 16, |row, out| {
            parts.iter().try_for_each(|part| {
                let part = part.at(row);
                out.check(part.len(), "concat")?;
                out.push(part);
                Ok(())
            })
        })
    })
}

fn pad(mut args: Args, at_start: bool) -> Result<Bound> {
    args.count(2, 3)?;
    args.text(0)?;
    args.int(1)?;
    if args.len() == 3 {
        args.text(2)?;
    }
    let name = args.name();
    args.strict(DataType::Utf8, false, move |values, rows, nulls| {
        let texts = values[0].texts();
        let lengths = values[1].side::<Int64Type>();
        let fills = values.get(2).map(|value| value.texts());
        let counts = map(lengths, rows, |length| length.max(0) as usize);
        write_texts(name, rows, nulls, rows * 8, |row, out| {
            let (text, wanted) = (texts.at(row), counts[row]);
            let fill = fills.map_or(" ", |fills| fills.at(row));
            let missing = wanted.saturating_sub(length(text) as usize);
            if missing == 0 || fill.is_empty() {
                out.push(&text[..byte_of(text, wanted)]);
                return Ok(());
            }
            let fill_length = length(fill) as usize;
            let whole = missing / fill_length;
            let rest = &fill[..byte_of(fill, missing % fill_length)];
            out.check(
                whole.saturating_mul(fill.len()).saturating_add(text.len()),
                name,
            )?;
            if !at_start {
                out.push(text);
            }
            (0..whole).for_each(|_| out.push(fill));
            out.push(rest);
            if at_start {
                out.push(text);
            }
            Ok(())
        })
    })
}
