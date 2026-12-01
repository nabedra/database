use crate::{
    protocol::{ColumnType, Key, TableDescriptor},
    storage::PartitionFile,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    builder::{BooleanBuilder, StringBuilder},
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use std::{mem::size_of, sync::Arc};

// Covers the Arrow array/control blocks, allocator rounding for up to two
// buffers per column, and temporary builder bookkeeping during a copy.
const COLUMN_OVERHEAD: usize = 512;

pub(super) fn minimum_bytes(table: &TableDescriptor, file: &PartitionFile) -> Option<usize> {
    let rows = usize::try_from(file.row_count).ok()?;
    let payload = usize::try_from(file.payload_bytes).ok()?;
    // Subtract logical row/name accounting and replace the byte-per-bool wire
    // accounting with packed bits. UTF-8 needs at least one offset per value.
    let mut logical_row = 8usize;
    let mut compact_row = 0usize;
    let mut bool_columns = 0usize;
    for (name, ty) in &table.schema {
        logical_row = logical_row.checked_add(8)?.checked_add(name.len())?;
        match ty {
            ColumnType::Utf8 => compact_row = compact_row.checked_add(size_of::<i32>())?,
            ColumnType::Bool => {
                logical_row = logical_row.checked_add(1)?;
                bool_columns += 1;
            }
            ColumnType::Int64 | ColumnType::Float64 => {}
        }
    }
    payload
        .checked_sub(rows.checked_mul(logical_row)?)?
        .checked_add(rows.checked_mul(compact_row)?)?
        .checked_add(rows.div_ceil(8).checked_mul(bool_columns)?)
}

/// Copy the caller's validated Parquet batches. Allocating fresh, unsliced
/// columns keeps cache ownership independent of the decoder, and bounds the
/// retained capacity even if the decoder's buffers were sliced or shared.
pub(in crate::engine) struct PartitionBuilder {
    decoded: DecodedPartition,
    schema: SchemaRef,
    expected_rows: usize,
    limit: usize,
}

impl PartitionBuilder {
    pub(in crate::engine) fn new(
        table: &TableDescriptor,
        file: &PartitionFile,
        limit: usize,
    ) -> Option<Self> {
        if minimum_bytes(table, file)? > limit {
            return None;
        }
        let schema_bound =
            table
                .schema
                .keys()
                .try_fold(size_of::<Schema>() + 128, |bytes, name| {
                    bytes
                        .checked_add(2 * size_of::<Field>() + 128)?
                        .checked_add(name.len())
                })?;
        if schema_bound > limit {
            return None;
        }
        let key_column = table.schema.keys().position(|name| name == &table.key)?;
        // Build and charge exactly one independent, metadata-free schema for
        // all the retained batches.
        let schema = Schema::new(
            table
                .schema
                .iter()
                .map(|(name, ty)| {
                    let ty = match ty {
                        ColumnType::Utf8 => DataType::Utf8,
                        ColumnType::Int64 => DataType::Int64,
                        ColumnType::Float64 => DataType::Float64,
                        ColumnType::Bool => DataType::Boolean,
                    };
                    Field::new(name, ty, false)
                })
                .collect::<Vec<_>>(),
        );
        let schema_bytes = size_of::<Schema>()
            .checked_add(schema.fields().size())?
            .checked_add(64usize.checked_mul(schema.fields().len() + 2)?)?;
        if schema_bytes > limit {
            return None;
        }
        Some(Self {
            decoded: DecodedPartition {
                key_column,
                bytes: schema_bytes,
                batches: Vec::new(),
                row_count: 0,
                payload_bytes: usize::try_from(file.payload_bytes).ok()?,
            },
            schema: Arc::new(schema),
            expected_rows: usize::try_from(file.row_count).ok()?,
            limit,
        })
    }

    /// The caller discards the builder on failure and publishes only after
    /// the entire Parquet scan has verified schema, payload and ordered keys.
    pub(in crate::engine) fn push(&mut self, batch: &RecordBatch) -> Option<()> {
        let rows = batch.num_rows();
        if rows == 0 {
            return Some(());
        }
        let total_rows = self.decoded.row_count.checked_add(rows)?;
        if total_rows > self.expected_rows || batch.num_columns() != self.schema.fields().len() {
            return None;
        }
        let bound = batch.columns().iter().zip(self.schema.fields()).try_fold(
            0usize,
            |bytes, (array, field)| {
                if array.null_count() != 0 || array.data_type() != field.data_type() {
                    return None;
                }
                bytes.checked_add(copy_bound(array.as_ref())?)
            },
        )?;
        let batches = &mut self.decoded.batches;
        let old_capacity = batches.capacity().checked_mul(size_of::<RecordBatch>())?;
        if batches.len() == batches.capacity() {
            // Reserve in chunks. Account for the old and new backing arrays
            // coexisting during realloc, then use the real retained capacity.
            let additional = batches.len().max(8);
            let growth = batches
                .len()
                .checked_add(additional)?
                .checked_mul(size_of::<RecordBatch>())?;
            if self.decoded.bytes.checked_add(growth)?.checked_add(bound)? > self.limit {
                return None;
            }
            batches.try_reserve_exact(additional).ok()?;
        }
        let capacity = batches.capacity().checked_mul(size_of::<RecordBatch>())?;
        let bytes = self
            .decoded
            .bytes
            .checked_sub(old_capacity)?
            .checked_add(capacity)?;
        if bytes.checked_add(bound)? > self.limit {
            return None;
        }
        let mut columns = Vec::new();
        columns.try_reserve_exact(batch.num_columns()).ok()?;
        let column_slots = columns.capacity().checked_mul(size_of::<ArrayRef>())?;
        for array in batch.columns() {
            columns.push(copy_column(array.as_ref())?);
        }
        let copied = RecordBatch::try_new(self.schema.clone(), columns).ok()?;
        let kept = copied
            .columns()
            .iter()
            .try_fold(column_slots, |bytes, array| {
                bytes
                    .checked_add(array.get_array_memory_size())?
                    // Array Arc and value/offset buffer owners. No validity buffer
                    // is allocated for this codec's non-nullable primitive types.
                    .checked_add(3 * 64)
            })?;
        let bytes = bytes.checked_add(kept)?;
        if bytes > self.limit {
            return None;
        }
        batches.push(copied);
        self.decoded.bytes = bytes;
        self.decoded.row_count = total_rows;
        Some(())
    }

    pub(in crate::engine) fn finish(self) -> Option<DecodedPartition> {
        (self.decoded.row_count == self.expected_rows).then_some(self.decoded)
    }
}

fn copy_bound(array: &dyn Array) -> Option<usize> {
    let rows = array.len();
    let data = match array.data_type() {
        DataType::Boolean => rows.div_ceil(8),
        DataType::Int64 | DataType::Float64 => rows.checked_mul(8)?,
        DataType::Utf8 => {
            let array = array.as_any().downcast_ref::<StringArray>()?;
            let offsets = array.value_offsets();
            let utf8 = usize::try_from(offsets.last()?.checked_sub(offsets[0])?).ok()?;
            rows.checked_add(1)?
                .checked_mul(size_of::<i32>())?
                .checked_add(utf8)?
        }
        _ => return None,
    };
    data.checked_add(COLUMN_OVERHEAD)
}

fn copy_column(array: &dyn Array) -> Option<ArrayRef> {
    let any = array.as_any();
    Some(match array.data_type() {
        DataType::Int64 => {
            let source = any.downcast_ref::<Int64Array>()?;
            Arc::new(Int64Array::from(source.values().to_vec()))
        }
        DataType::Float64 => {
            let source = any.downcast_ref::<Float64Array>()?;
            Arc::new(Float64Array::from(source.values().to_vec()))
        }
        DataType::Boolean => {
            let source = any.downcast_ref::<BooleanArray>()?;
            let mut builder = BooleanBuilder::with_capacity(source.len());
            for i in 0..source.len() {
                builder.append_value(source.value(i));
            }
            Arc::new(builder.finish())
        }
        DataType::Utf8 => {
            let source = any.downcast_ref::<StringArray>()?;
            let offsets = source.value_offsets();
            let bytes = usize::try_from(offsets.last()?.checked_sub(offsets[0])?).ok()?;
            let mut builder = StringBuilder::with_capacity(source.len(), bytes);
            for i in 0..source.len() {
                builder.append_value(source.value(i));
            }
            Arc::new(builder.finish())
        }
        _ => return None,
    })
}

pub(in crate::engine) struct DecodedPartition {
    // The ordered batch directory is a sparse primary-key index. Each batch's
    // last key is its upper fence, read directly from the packed key column.
    batches: Vec<RecordBatch>,
    key_column: usize,
    row_count: usize,
    payload_bytes: usize,
    bytes: usize,
}

impl DecodedPartition {
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn batches(&self) -> &[RecordBatch] {
        &self.batches
    }

    pub(super) fn row_count(&self) -> usize {
        self.row_count
    }

    pub(super) fn payload_bytes(&self) -> usize {
        self.payload_bytes
    }

    pub(super) fn find(&self, key: &Key) -> Option<(&RecordBatch, usize)> {
        let first = self.batches.first()?.column(self.key_column);
        match key {
            Key::Int64(key) if first.data_type() == &DataType::Int64 => {
                let index = self.batches.partition_point(|batch| {
                    let keys = self.keys::<Int64Array>(batch);
                    keys.value(keys.len() - 1) < *key
                });
                let batch = self.batches.get(index)?;
                let row = self
                    .keys::<Int64Array>(batch)
                    .values()
                    .binary_search(key)
                    .ok()?;
                Some((batch, row))
            }
            Key::Utf8(key) if first.data_type() == &DataType::Utf8 => {
                let key = key.as_str();
                let index = self.batches.partition_point(|batch| {
                    let keys = self.keys::<StringArray>(batch);
                    keys.value(keys.len() - 1) < key
                });
                let batch = self.batches.get(index)?;
                let keys = self.keys::<StringArray>(batch);
                let mut low = 0;
                let mut high = keys.len();
                while low < high {
                    let mid = low + (high - low) / 2;
                    match keys.value(mid).cmp(key) {
                        std::cmp::Ordering::Less => low = mid + 1,
                        std::cmp::Ordering::Greater => high = mid,
                        std::cmp::Ordering::Equal => return Some((batch, mid)),
                    }
                }
                None
            }
            _ => None,
        }
    }

    fn keys<'a, A: Array + 'static>(&self, batch: &'a RecordBatch) -> &'a A {
        batch
            .column(self.key_column)
            .as_any()
            .downcast_ref::<A>()
            .expect("validated primary key column")
    }
}
