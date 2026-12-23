//! The raw Snappy block format, which Spark, DuckDB and pandas compress their Parquet pages with unless
//! they are told otherwise. <https://github.com/google/snappy/blob/main/format_description.txt>

/// None when the block is damaged or doesn't hold `expected` bytes. It never holds more memory than that.
pub(super) fn decompress(input: &[u8], expected: usize) -> Option<Vec<u8>> {
    let mut at = 0;
    let mut length = 0u64;
    for shift in (0..35).step_by(7) {
        let byte = *input.get(at)?;
        at += 1;
        length |= u64::from(byte & 127) << shift;
        if byte & 128 == 0 {
            break;
        }
    }
    if length != expected as u64 {
        return None;
    }
    let mut out = Vec::new();
    out.try_reserve_exact(expected).ok()?;
    let number = |at: usize, bytes: usize| {
        input.get(at..at + bytes).map(|bytes| {
            bytes
                .iter()
                .rev()
                .fold(0usize, |number, byte| number << 8 | usize::from(*byte))
        })
    };
    while let Some(&tag) = input.get(at) {
        at += 1;
        let short = usize::from(tag >> 2);
        let (offset, length) = match tag & 3 {
            0 => {
                let length = match short {
                    ..60 => short,
                    _ => {
                        let bytes = short - 59;
                        at += bytes;
                        number(at - bytes, bytes)?
                    }
                } + 1;
                let literal = input.get(at..at.checked_add(length)?)?;
                if literal.len() > expected - out.len() {
                    return None;
                }
                out.extend_from_slice(literal);
                at += length;
                continue;
            }
            1 => {
                at += 1;
                (
                    usize::from(tag >> 5) << 8 | number(at - 1, 1)?,
                    (short & 7) + 4,
                )
            }
            2 => {
                at += 2;
                (number(at - 2, 2)?, short + 1)
            }
            _ => {
                at += 4;
                (number(at - 4, 4)?, short + 1)
            }
        };
        if offset == 0 || offset > out.len() || length > expected - out.len() {
            return None;
        }
        // A copy can reach into what it is writing, which repeats a pattern.
        let start = out.len() - offset;
        let mut left = length;
        while left != 0 {
            let piece = left.min(out.len() - start);
            out.extend_from_within(start..start + piece);
            left -= piece;
        }
    }
    (out.len() == expected).then_some(out)
}
