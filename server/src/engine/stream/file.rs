//! Read one capped immutable object under an accounted I/O reservation. A
//! compute worker validates and projects it, then returns only the local cache.
use super::{Cursor, FilePosition, PinnedScan, corrupt, error, resource};
use crate::{
    engine::{compare_rows, matches_filter, partition::storage_failure},
    protocol::{ErrorCode, ProtocolError, Row},
    scheduling::{MemoryCharge, with_task_limit},
    snapshot::{self, stream::ProjectedReader},
    storage::{ObjectKey, ObjectStore, PartitionFile, Storage, StorageError, TableData},
    worker_pool::WorkerPool,
};
use bytes::Bytes;
use std::borrow::Cow;

pub(super) trait ScanOutput {
    const RAW_ROWS_PER_JOB: u64;

    fn full(&self) -> bool;

    /// False leaves the current row at the cursor so the next batch can
    /// reopen the file at that row.
    fn push(&mut self, scan: &PinnedScan, row: Cow<'_, Row>) -> Result<bool, ProtocolError>;
}

pub(super) struct OpenFile {
    catalog_commit: uuid::Uuid,
    table_id: uuid::Uuid,
    file: FilePosition,
    next_file: FilePosition,
    key: ObjectKey,
    next_offset: u64,
    raw_end: u64,
    file_rows: u64,
    partition: Option<PartitionFile>,
    reader: Reader,
    charge: MemoryCharge,
    _endpoint_memory: Option<MemoryCharge>,
}

enum Reader {
    Unchecked(Bytes),
    Projected(Box<ProjectedReader>),
    Legacy(Vec<Row>),
    #[cfg(test)]
    FullScan(Vec<Row>),
}

impl OpenFile {
    #[cfg(test)]
    pub(super) fn is_full_scan(&self) -> bool {
        matches!(self.reader, Reader::FullScan(_))
    }

    pub(super) async fn load<B: ObjectStore>(
        storage: &Storage<B>,
        pool: &WorkerPool,
        scan: &PinnedScan,
        cursor: &Cursor,
        file_budget: u64,
    ) -> Result<Self, ProtocolError> {
        let (indexed, legacy) = match &cursor.position.file {
            FilePosition::Indexed(lower) => {
                (Some(scan.indexed_shard(storage, pool, lower).await?), None)
            }
            FilePosition::Legacy(file) => (None, Some(*file)),
            FilePosition::End => return Err(corrupt()),
        };
        let file_budget = file_budget
            .checked_sub(
                indexed
                    .as_ref()
                    .map_or(0, |located| located.endpoint_bytes()),
            )
            .ok_or_else(resource)?;
        let partition = indexed
            .as_ref()
            .map(|located| &located.shard.file)
            .or_else(|| match &scan.data {
                TableData::Partitioned { files } => legacy.and_then(|file| files.get(file)),
                TableData::Legacy { .. } => None,
            });
        let file_rows = match partition {
            Some(partition) => partition.row_count,
            None => scan.file_rows(legacy.ok_or_else(corrupt)?)?,
        };
        let raw_end = cursor.file_end(file_rows);
        if raw_end <= cursor.position.offset {
            return Err(corrupt());
        }
        let next_file = match legacy {
            Some(file) => FilePosition::Legacy(file.checked_add(1).ok_or_else(corrupt)?),
            None => FilePosition::after_indexed(
                indexed.as_ref().ok_or_else(corrupt)?.upper_position.clone(),
            ),
        };
        let (max_bytes, charge_bytes) = match partition {
            Some(file) => {
                let metadata = 128 * 1024 + (scan.table.schema.len() as u64) * 4096;
                // Encoded input, bounded codec copies and projected Arrow
                // buffers, plus schema, row maps and per-column decoder state.
                let length = usize::try_from(file.byte_size).map_err(|_| corrupt())?;
                let encoded = file
                    .byte_size
                    .checked_mul(5)
                    .and_then(|bytes| bytes.checked_add(metadata))
                    .ok_or_else(resource)?;
                if encoded > file_budget {
                    return Err(resource());
                }
                let charged = if indexed.is_some() {
                    // The decoded ceiling is the largest grant we need. The
                    // codec preflights the shard and sizes projected batches
                    // against the actual grant, including on smaller workers.
                    encoded
                        .saturating_add(crate::partition_size::MAX_DECODED_PARTITION_BYTES as u64)
                        .min(file_budget)
                } else {
                    encoded
                };
                (length, charged)
            }
            None => {
                let count = usize::try_from(file_rows).map_err(|_| corrupt())?;
                let base = snapshot::memory_shape(&scan.table, count, 0, 0)?;
                let max_bytes = file_budget
                    .checked_sub(base)
                    .and_then(|bytes| usize::try_from(bytes / 8).ok())
                    .filter(|bytes| *bytes > 0)
                    .ok_or_else(legacy_unsupported)?
                    .min(snapshot::MAX_ENCODED_SNAPSHOT_BYTES);
                (max_bytes, file_budget)
            }
        };
        let key = match partition {
            Some(partition) => ObjectKey::parse_partition(&partition.object, scan.table.id)
                .map_err(storage_failure)?,
            None => scan.file_key(legacy.ok_or_else(corrupt)?)?,
        };
        // Do not wait with a partially filled output accumulator for another
        // stream to release a cached file. The worker can retry this batch
        // from its durable-in-RAM cursor when capacity next becomes available.
        let limits = pool.resources();
        let headroom = (limits.working_bytes() - limits.task_memory_limit_bytes)
            .min(limits.task_memory_limit_bytes);
        let mut charge = pool
            .scheduler()
            .charge_memory(0, charge_bytes.checked_add(headroom).ok_or_else(resource)?)
            .map_err(|_| error(ErrorCode::Overloaded, "stream file memory is busy"))?;
        charge.shrink_to(charge_bytes)?;
        let object = storage.read(&key, max_bytes).await.map_err(|failure| {
            if matches!(scan.data, TableData::Legacy { .. })
                && matches!(failure, StorageError::LimitExceeded)
            {
                legacy_unsupported()
            } else {
                storage_failure(failure)
            }
        })?;
        if partition.is_some() && object.bytes.len() != max_bytes {
            return Err(corrupt());
        }

        if let Some(located) = &indexed {
            located
                .shard
                .verify_bytes(&object.bytes)
                .map_err(storage_failure)?;
        }

        let (partition, endpoint_memory) = match indexed {
            Some(located) => {
                let (shard, charge) = located.into_parts();
                (Some(shard.file), charge)
            }
            None => (partition.cloned(), None),
        };
        Ok(Self {
            catalog_commit: scan.catalog_commit,
            table_id: scan.table.id,
            file: cursor.position.file.clone(),
            next_file,
            key,
            next_offset: cursor.position.offset,
            raw_end,
            file_rows,
            partition,
            reader: Reader::Unchecked(Bytes::from(object.bytes)),
            charge,
            _endpoint_memory: endpoint_memory,
        })
    }

    pub(super) fn key(&self) -> &ObjectKey {
        &self.key
    }

    pub(super) fn at(&self, scan: &PinnedScan, cursor: &Cursor) -> bool {
        self.catalog_commit == scan.catalog_commit
            && self.table_id == scan.table.id
            && self.file == cursor.position.file
            && self.next_offset == cursor.position.offset
            && self.raw_end == cursor.file_end(self.file_rows)
    }

    pub(super) fn read<S: ScanOutput>(
        mut self,
        scan: &PinnedScan,
        mut cursor: Cursor,
        mut output: S,
    ) -> Result<(Option<Self>, Cursor, S), ProtocolError> {
        if let Reader::Unchecked(bytes) = &self.reader {
            self.reader = with_task_limit(self.charge.bytes(), || {
                self.open_reader(scan, bytes.clone())
            })?;
            if let Reader::Legacy(rows) = &self.reader {
                let payload = rows.iter().map(snapshot::row_payload).sum::<usize>();
                let retained = snapshot::memory_shape(&scan.table, rows.len(), payload, 0)?;
                self.charge.shrink_to(retained)?;
            }
        }
        let stop = cursor
            .position
            .offset
            .saturating_add(S::RAW_ROWS_PER_JOB)
            .min(self.raw_end);
        while cursor.position.offset < stop && !cursor.exhausted() && !output.full() {
            let row = match &mut self.reader {
                Reader::Unchecked(_) => unreachable!("validated stream file"),
                Reader::Projected(reader) => Cow::Owned(reader.next_row(&scan.table)?),
                Reader::Legacy(rows) => Cow::Borrowed(
                    rows.get(cursor.position.offset as usize)
                        .ok_or_else(corrupt)?,
                ),
                #[cfg(test)]
                Reader::FullScan(rows) => Cow::Borrowed(
                    rows.get(cursor.position.offset as usize)
                        .ok_or_else(corrupt)?,
                ),
            };
            let matched = matches_filter(&scan.query, &row);
            if matched && !output.push(scan, row)? {
                // The projected decoder already advanced, but the persistent
                // cursor has not. Discard the decoder to revisit this row.
                return Ok((None, cursor, output));
            }
            cursor.visit(matched);
        }

        self.next_offset = cursor.position.offset;
        if cursor.position.offset == self.raw_end || cursor.exhausted() {
            if cursor.position.offset == self.file_rows {
                cursor.position.file = self.next_file;
                cursor.position.offset = 0;
            }
            return Ok((None, cursor, output));
        }
        Ok((Some(self), cursor, output))
    }

    fn open_reader(&self, scan: &PinnedScan, bytes: Bytes) -> Result<Reader, ProtocolError> {
        match &self.partition {
            Some(partition) => {
                #[cfg(test)]
                if scan.force_full_scan {
                    // Decode every column and row group before applying the stream cursor.
                    let rows = snapshot::decode(&scan.table, bytes, Some(self.file_rows))?;
                    return Ok(Reader::FullScan(rows));
                }
                let reader = ProjectedReader::open(
                    &scan.table,
                    bytes,
                    partition,
                    scan.read_columns(),
                    self.next_offset,
                    self.raw_end - self.next_offset,
                )?;
                Ok(Reader::Projected(Box::new(reader)))
            }
            None => {
                let mut rows = snapshot::decode(&scan.table, bytes, Some(self.file_rows)).map_err(
                    |failure| {
                        if failure.code == ErrorCode::LimitExceeded {
                            legacy_unsupported()
                        } else {
                            failure
                        }
                    },
                )?;
                rows.sort_unstable_by(|a, b| compare_rows(&scan.table, &scan.query, a, b));
                Ok(Reader::Legacy(rows))
            }
        }
    }
}

fn legacy_unsupported() -> ProtocolError {
    error(
        ErrorCode::UnsupportedOperation,
        "legacy stream snapshot cannot be sorted within the task memory limit",
    )
}
