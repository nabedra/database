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
        validate_keys(table, partition, &shard)?;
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
        let mut row = Row::new();
        for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            let ty = *table.schema.get(field.name()).ok_or_else(stored)?;
            row.insert(field.name().clone(), scalar(array, ty, self.offset)?);
        }
        self.offset += 1;
        Ok(row)
    }
}

/// Check every key against the partition range, even for an offset or a
/// projection that omits the key.
fn validate_keys(
    table: &TableDescriptor,
    partition: &PartitionFile,
    shard: &Shard,
) -> Result<(), ProtocolError> {
    let key_index = table
        .schema
        .keys()
        .position(|name| name == &table.key)
        .ok_or_else(stored)?;
    let key_type = table.schema[&table.key];
    partition.range.validate(key_type).map_err(|_| stored())?;
    let reader = shard.batches(table, [key_index], 0..shard.count, false)?;
    let mut previous: Option<Key> = None;
    let mut count = 0;
    for batch in reader {
        let batch = batch?;
        let array = batch.column(0);
        for index in 0..batch.num_rows() {
            let key = match scalar(array, key_type, index)? {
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
            previous = Some(key);
            count += 1;
        }
    }
    if count != partition.row_count {
        return Err(stored());
    }
    Ok(())
}
