//! The batch row count is independent of its encoding. Count past an over-cap
//! prefix so a short tail can still be discarded when drop_last is set.
use super::{BatchFormat, BatchOptions, PinnedScan, error, resource};
use crate::{
    columns::{self, Builder},
    protocol::{ColumnType, ErrorCode, ProtocolError, Row, Scalar},
};
use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{Field, Schema};
use serde::{Serialize, Serializer, ser::SerializeMap};
use std::{
    io::{self, Write},
    sync::Arc,
};

pub(super) struct BatchEncoder {
    options: BatchOptions,
    rows: usize,
    // None records a prefix that cannot fit the encoded byte cap.
    output: Option<Output>,
}

enum Output {
    Rows(BoundedSink),
    Arrow(ArrowBatch),
}

impl BatchEncoder {
    pub(super) fn budget(scan: &PinnedScan, options: BatchOptions) -> u64 {
        let multiplier = match options.format {
            BatchFormat::Rows => 2,
            // Arrow builders grow geometrically. Retain room for their buffers,
            // IPC message staging/alignment and the final encoded stream.
            BatchFormat::Arrow => 8,
        };
        (options.max_batch_bytes * multiplier + scan.output_columns().len() * 2048 + 65536) as u64
    }

    pub(super) fn new(scan: &PinnedScan, options: BatchOptions) -> Result<Self, ProtocolError> {
        let output = match options.format {
            BatchFormat::Rows => {
                let mut sink = BoundedSink::new(options.max_batch_bytes);
                match sink.write_all(b"{\"rows\":[") {
                    Ok(()) => Some(Output::Rows(sink)),
                    Err(_) if sink.exceeded => None,
                    Err(_) => return Err(sink.failure()),
                }
            }
            BatchFormat::Arrow => Some(Output::Arrow(ArrowBatch::new(scan))),
        };
        Ok(Self {
            options,
            rows: 0,
            output,
        })
    }

    pub(super) fn full(&self) -> bool {
        self.rows == self.options.batch_rows
    }

    pub(super) fn push(&mut self, scan: &PinnedScan, row: &Row) -> Result<(), ProtocolError> {
        let fits = match &mut self.output {
            Some(Output::Rows(sink)) => {
                let result = (|| {
                    if self.rows > 0 {
                        sink.write_all(b",")?;
                    }
                    serde_json::to_writer(&mut *sink, &ProjectedRow(scan.output_columns(), row))
                        .map_err(io::Error::from)
                })();
                if result.is_err() && !sink.exceeded {
                    return Err(sink.failure());
                }
                !sink.exceeded
            }
            Some(Output::Arrow(batch)) => {
                batch.push(scan, row, self.rows, self.options.max_batch_bytes)
            }
            None => false,
        };
        if !fits {
            self.output = None;
        }
        self.rows += 1;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Option<Vec<u8>>, ProtocolError> {
        if self.rows == 0 || (self.options.drop_last && !self.full()) {
            return Ok(None);
        }
        let bytes = match self.output.ok_or_else(too_large)? {
            Output::Rows(mut sink) => {
                sink.write_all(b"]}").map_err(|_| sink.failure())?;
                sink.bytes
            }
            Output::Arrow(batch) => batch.finish(self.options.max_batch_bytes)?,
        };
        Ok(Some(bytes))
    }
}

struct ProjectedRow<'a>(&'a [String], &'a Row);
impl Serialize for ProjectedRow<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(Some(self.0.len()))?;
        for name in self.0 {
            map.serialize_entry(name, &self.1[name])?;
        }
        map.end()
    }
}

struct ArrowBatch {
    columns: Vec<Builder>,
    schema: Arc<Schema>,
    payload: usize,
}
impl ArrowBatch {
    fn new(scan: &PinnedScan) -> Self {
        let columns: Vec<_> = scan
            .output_columns()
            .iter()
            .map(|name| Builder::with_capacity(&scan.table.schema[name], 0, 0))
            .collect();
        let schema = Arc::new(Schema::new(
            scan.output_columns()
                .iter()
                .map(|name| {
                    Field::new(
                        name,
                        columns::data_type(&scan.table.schema[name]),
                        scan.table.nullable_columns.contains(name),
                    )
                })
                .collect::<Vec<_>>(),
        ));
        Self {
            columns,
            schema,
            payload: 0,
        }
    }

    fn push(&mut self, scan: &PinnedScan, row: &Row, row_index: usize, limit: usize) -> bool {
        // Reject before builders grow when even the minimally sized IPC body
        // would exceed the cap. The bounded writer also counts headers/padding.
        let payload = scan
            .output_columns()
            .iter()
            .try_fold(self.payload, |sum, name| {
                let validity = usize::from(
                    scan.table.nullable_columns.contains(name) && row_index.is_multiple_of(8),
                );
                let bytes = match &row[name] {
                    Scalar::Null => match &scan.table.schema[name] {
                        ColumnType::Utf8 => 4,
                        ColumnType::Int64 | ColumnType::Float64 => 8,
                        ColumnType::Bool => usize::from(row_index.is_multiple_of(8)),
                        _ => 1,
                    },
                    // The other types take fewer bytes than their text, but one at least.
                    _ if scan.table.schema[name].legacy_name().is_none() => 1,
                    Scalar::Utf8(value) => value.len() + 4,
                    Scalar::Int64(_) | Scalar::Float64(_) => 8,
                    Scalar::Bool(_) => usize::from(row_index.is_multiple_of(8)),
                    Scalar::Nested(_) => 1,
                };
                sum.checked_add(bytes + validity)
                    .filter(|sum| *sum <= limit)
            });
        let Some(payload) = payload else {
            return false;
        };
        self.payload = payload;
        for (column, name) in self.columns.iter_mut().zip(scan.output_columns()) {
            column
                .push_scalar(&row[name])
                .expect("a value that was read as this type");
        }
        true
    }

    fn finish(self, limit: usize) -> Result<Vec<u8>, ProtocolError> {
        let arrays = self.columns.into_iter().map(Builder::finish).collect();
        let batch =
            RecordBatch::try_new(self.schema.clone(), arrays).map_err(|_| encode_error())?;
        let mut sink = BoundedSink::new(limit);
        let written = (|| {
            let mut writer = StreamWriter::try_new(&mut sink, &self.schema)?;
            writer.write(&batch)?;
            writer.finish()
        })();
        if written.is_err() {
            return Err(sink.failure());
        }
        Ok(sink.bytes)
    }
}

struct BoundedSink {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
    allocation_failed: bool,
}
impl BoundedSink {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            exceeded: false,
            allocation_failed: false,
        }
    }

    fn failure(&self) -> ProtocolError {
        if self.exceeded {
            too_large()
        } else if self.allocation_failed {
            resource()
        } else {
            encode_error()
        }
    }
}
impl Write for BoundedSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let end = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .filter(|end| *end <= self.limit);
        let Some(end) = end else {
            self.exceeded = true;
            return Err(io::Error::other("stream batch byte limit"));
        };
        if end > self.bytes.capacity() {
            let capacity = (self.bytes.capacity() * 2).max(end).max(64).min(self.limit);
            if let Err(err) = self.bytes.try_reserve_exact(capacity - self.bytes.len()) {
                self.allocation_failed = true;
                return Err(io::Error::other(err));
            }
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn too_large() -> ProtocolError {
    error(
        ErrorCode::LimitExceeded,
        "encoded batch exceeds the byte cap; choose fewer rows or columns",
    )
}

fn encode_error() -> ProtocolError {
    error(ErrorCode::InternalError, "stream batch encoding failed")
}
