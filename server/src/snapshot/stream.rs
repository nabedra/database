//! Projected reads against a validated shard and a captured logical schema.
use super::{
    read::{Shard, ShardBatches},
    scalar, stored,
};
use crate::{
    protocol::{Key, ProtocolError, Row, Scalar, TableDescriptor},
    storage::PartitionFile,
};
use arrow_array::RecordBatch;
use bytes::Bytes;

/// Validate the stored shard and materialize at most one row in the live schema.
/// Return its physical row count and write-time payload even for a missing key.
pub(crate) fn read_partition_key(
    table: &TableDescriptor,
    bytes: Bytes,
    partition: &PartitionFile,
    key: &Key,
) -> Result<(usize, usize, Option<Row>), ProtocolError> {
    let shard = Shard::open_partition(table, bytes, partition.row_count)?;
    shard.verify_file(partition)?;
    let offset = validate_keys(table, partition, &shard, Some(key))?;
    let row = if let Some(offset) = offset {
        let mut reader = shard.batches(table, 0..table.schema.len(), offset..offset + 1, false)?;
        let batch = reader.next().ok_or_else(stored)??;
        if batch.num_rows() != 1 {
            return Err(stored());
        }
        Some(materialize_row(table, &batch, 0)?)
    } else {
        None
    };
    Ok((shard.count, shard.payload, row))
}

/// Visit one validated projected batch at a time in primary-key order.
/// Columns are logical schema ordinals. Batches follow schema order and can
/// contain zero columns. The consumer accounts for anything it retains and
/// treats its results as provisional until this function succeeds.
pub(crate) fn scan_partition_batches(
    table: &TableDescriptor,
    bytes: Bytes,
    partition: &PartitionFile,
    columns: impl IntoIterator<Item = usize>,
    mut visit: impl FnMut(&RecordBatch) -> Result<(), ProtocolError>,
) -> Result<(usize, usize), ProtocolError> {
    let shard = Shard::open_partition(table, bytes, partition.row_count)?;
    shard.verify_file(partition)?;
    validate_keys(table, partition, &shard, None)?;
    let reader = shard.batches(table, columns, 0..shard.count, false)?;
    let mut seen = 0;
    for batch in reader {
        let batch = batch?;
        if batch.num_rows() > shard.count - seen {
            return Err(stored());
        }
        seen += batch.num_rows();
        visit(&batch)?;
    }
    if seen != shard.count {
        return Err(stored());
    }
    Ok((shard.count, shard.payload))
}

pub(crate) struct ProjectedReader {
    reader: ShardBatches,
    batch: Option<RecordBatch>,
    offset: usize,
}

impl ProjectedReader {
    pub(crate) fn open(
        table: &TableDescriptor,
        bytes: Bytes,
        partition: &PartitionFile,
        columns: Vec<usize>,
        raw_offset: u64,
        raw_rows: u64,
    ) -> Result<Self, ProtocolError> {
        let shard = Shard::open_partition(table, bytes, partition.row_count)?;
        shard.verify_file(partition)?;
        let start = usize::try_from(raw_offset).map_err(|_| stored())?;
        let rows = usize::try_from(raw_rows).map_err(|_| stored())?;
        let end = start
            .checked_add(rows)
            .filter(|end| *end <= shard.count)
            .ok_or_else(stored)?;
        validate_keys(table, partition, &shard, None)?;
        let reader = shard.batches(table, columns, start..end, false)?;
        Ok(Self {
            reader,
            batch: None,
            offset: 0,
        })
    }

    pub(crate) fn next_row(&mut self, table: &TableDescriptor) -> Result<Row, ProtocolError> {
        if self
            .batch
            .as_ref()
            .is_none_or(|batch| self.offset == batch.num_rows())
        {
            self.batch = None;
            self.batch = Some(self.reader.next().ok_or_else(stored)??);
            self.offset = 0;
        }
        let batch = self.batch.as_ref().ok_or_else(stored)?;
        let row = materialize_row(table, batch, self.offset)?;
        self.offset += 1;
        Ok(row)
    }
}

fn materialize_row(
    table: &TableDescriptor,
    batch: &RecordBatch,
    offset: usize,
) -> Result<Row, ProtocolError> {
    batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, array)| {
            let ty = table.schema.get(field.name()).ok_or_else(stored)?;
            Ok((field.name().clone(), scalar(array, ty, offset)?))
        })
        .collect()
}

/// Check every key against the partition range, even for an offset or a
/// projection that omits the key. Remember the matching offset if requested.
fn validate_keys(
    table: &TableDescriptor,
    partition: &PartitionFile,
    shard: &Shard,
    sought: Option<&Key>,
) -> Result<Option<usize>, ProtocolError> {
    let key_index = table
        .schema
        .keys()
        .position(|name| name == &table.key)
        .ok_or_else(stored)?;
    let key_type = table.key_type();
    let key_column = &table.schema[&table.key];
    partition.range.validate(key_type).map_err(|_| stored())?;
    if let Some(key) = sought {
        key.validate(key_type)?;
    }
    let reader = shard.batches(table, [key_index], 0..shard.count, false)?;
    let mut previous: Option<Key> = None;
    let mut count = 0;
    let mut found = None;
    for batch in reader {
        let batch = batch?;
        if batch.num_rows() > shard.count - count {
            return Err(stored());
        }
        let array = batch.column(0);
        for index in 0..batch.num_rows() {
            let key = match scalar(array, key_column, index)? {
                Scalar::Int64(value) => Key::Int64(value),
                Scalar::Utf8(value) => Key::Utf8(value),
                _ => return Err(stored()),
            };
            if !partition
                .range
                .contains(&key, key_type)
                .map_err(|_| stored())?
            {
                return Err(stored());
            }
            let ordered = match (&previous, &key) {
                (None, _) => true,
                (Some(Key::Int64(a)), Key::Int64(b)) => a < b,
                (Some(Key::Utf8(a)), Key::Utf8(b)) => a < b,
                _ => false,
            };
            if !ordered {
                return Err(stored());
            }
            if sought == Some(&key) {
                found = Some(count);
            }
            previous = Some(key);
            count += 1;
        }
    }
    if count != shard.count {
        return Err(stored());
    }
    Ok(found)
}
