//! A result by column, as JSON or as an Arrow stream.
//!
//! ```json
//! {"columns": [["country", "text"], ["revenue", "decimal(38,2)"]], "values": [["ES", "PT"], ["1234.50", "20.00"]], "next": null}
//! ```
use super::{Cells, field, internal, too_large};
use crate::protocol::{ProtocolError, Typed};
use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema;
use nabedra_protocol::check::Column;
use std::{io, sync::Arc};

/// The batches as one JSON object. `next` asks for the part after them, and `limit` is the most bytes
/// the answer can have.
pub fn json(
    columns: &[Column],
    batches: &[RecordBatch],
    next: Option<&str>,
    limit: usize,
) -> Result<Vec<u8>, ProtocolError> {
    let described: Vec<(&str, Typed)> = columns
        .iter()
        .map(|column| (column.name.as_str(), column.typed()))
        .collect();
    let mut out = br#"{"columns":"#.to_vec();
    serde_json::to_writer(&mut out, &described).map_err(|_| internal("a result has no JSON"))?;
    out.extend_from_slice(br#","values":["#);
    for (index, column) in columns.iter().enumerate() {
        out.extend_from_slice(if index == 0 { b"[" } else { b",[" });
        let mut first = true;
        for batch in batches {
            let cells = batch
                .columns()
                .get(index)
                .and_then(|array| Cells::new(array, &column.ty))
                .ok_or_else(|| unlike(column))?;
            // Often enough to stop long before a result that is too large is built.
            for start in (0..batch.num_rows()).step_by(1024) {
                let end = batch.num_rows().min(start + 1024);
                cells.write_items(start..end, first, &mut out);
                first = false;
                if out.len() > limit {
                    return Err(over(limit));
                }
            }
        }
        out.push(b']');
    }
    out.extend_from_slice(br#"],"next":"#);
    serde_json::to_writer(&mut out, &next).map_err(|_| internal("a result has no JSON"))?;
    out.push(b'}');
    if out.len() > limit {
        return Err(over(limit));
    }
    Ok(out)
}

/// The batches as an Arrow stream, whose schema has the names and types of the result. It has no place
/// for `next`, which goes in the header `X-Nabedra-Next`.
pub fn arrow(
    columns: &[Column],
    batches: &[RecordBatch],
    limit: usize,
) -> Result<Vec<u8>, ProtocolError> {
    let fields: Vec<_> = columns
        .iter()
        .map(|column| field(&column.name, &column.typed()))
        .collect();
    let schema = Arc::new(Schema::new(fields));
    let mut sink = Bounded {
        bytes: Vec::new(),
        limit,
    };
    let written = (|| {
        let mut writer = StreamWriter::try_new(&mut sink, &schema)?;
        for batch in batches {
            writer.write(&RecordBatch::try_new(
                schema.clone(),
                batch.columns().to_vec(),
            )?)?;
        }
        writer.finish()
    })();
    match written {
        Ok(()) => Ok(sink.bytes),
        Err(_) if sink.limit == 0 => Err(over(limit)),
        Err(_) => Err(internal(
            "a result doesn't have the types it was checked for",
        )),
    }
}

fn over(limit: usize) -> ProtocolError {
    too_large(&format!(
        "this part of the result takes more than {limit} bytes; ask for fewer rows or columns"
    ))
}

fn unlike(column: &Column) -> ProtocolError {
    internal(&format!(
        "column \"{}\" of the result isn't {}",
        column.name, column.ty
    ))
}

/// Stops the writer at the limit, and then says so with a limit of zero.
struct Bounded {
    bytes: Vec<u8>,
    limit: usize,
}
impl io::Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.bytes.len() + bytes.len() > self.limit {
            self.limit = 0;
            return Err(io::Error::other("the result is too large"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
