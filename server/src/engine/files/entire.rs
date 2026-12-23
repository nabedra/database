//! Reads the whole of one text file that is in memory, by the same steps as a query. For fuzzing.
use super::{
    TextSource,
    describe::columns_of,
    lines::{Chunks, Packed, Part, beginning},
};
use crate::protocol::ProtocolError;
use bytes::Bytes;
use nabedra_protocol::plan::FileFormat;
use std::sync::Arc;

const SAMPLE_BYTES: usize = 1 << 20;

/// How many rows there are and how many of them are bad, when the file is read in some parts. Nothing
/// when rows don't start where the parts do.
pub fn count_text(
    bytes: &[u8],
    json: bool,
    parts: u64,
) -> Result<Option<(usize, usize)>, ProtocolError> {
    let format = if json {
        FileFormat::Json
    } else {
        FileFormat::Csv
    };
    let bytes = Bytes::copy_from_slice(bytes);
    let columns = columns_of(&bytes, format)?;
    let packed = Packed::of(&bytes)?;
    let (sample, all) = beginning(&bytes, true, packed, SAMPLE_BYTES)?;
    let source = TextSource {
        format,
        wanted: vec![true; columns.len()],
        columns,
    };
    let file = source.open(&sample, all, packed)?;
    let size = bytes.len() as u64;
    let parts = if file.whole {
        1
    } else {
        parts.clamp(1, size.max(1))
    };
    let (mut rows, mut bad) = (0, 0);
    for part in 0..parts {
        let own = bytes.clone();
        let mut chunks = Chunks::new(
            Arc::new(move |range| {
                let piece = own.slice(range.start as usize..range.end as usize);
                Box::new(move || Ok(piece))
            }),
            Part {
                start: Bytes::new(),
                range: size * part / parts..size * (part + 1) / parts,
                size,
                packed,
                skip: if part == 0 { file.skip } else { 0 },
                skipped_lines: if part == 0 { file.skipped_lines } else { 0 },
            },
            file.dialect,
        );
        loop {
            match chunks.next() {
                Ok(Some(chunk)) => {
                    let found = source.rows(&file, &chunk)?;
                    for (row, _) in &found.bad {
                        found.line(&chunk, *row);
                        found.text(&chunk, *row);
                    }
                    rows += found.rows;
                    bad += found.bad.len();
                }
                Ok(None) => break,
                Err(None) => return Ok(None),
                Err(Some(error)) => return Err(error),
            }
        }
    }
    Ok(Some((rows, bad)))
}
