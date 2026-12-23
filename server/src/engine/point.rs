//! One row by its key, over fully validated partition batches.
use crate::{
    engine::partition_cache::{PartitionBorrow, PartitionBuilder},
    protocol::{ColumnType, Key, KeyType, ProtocolError, Row, TableDescriptor},
    snapshot,
    storage::{KeyRange, PartitionFile},
};
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use bytes::Bytes;
use std::borrow::Borrow;

/// Visit every batch of a bounded download whose length has been checked.
/// On validation failure, callers use the row decoder to preserve error
/// classification and precedence.
fn scan(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    builder: &mut Option<PartitionBuilder>,
    mut visit: impl FnMut(RecordBatch),
) -> Option<(usize, usize)> {
    let (reader, expected_rows, payload) =
        snapshot::partition_batches(table, bytes, file.row_count).ok()?;
    if payload as u64 != file.payload_bytes {
        return None;
    }
    let key = table.schema.keys().position(|name| *name == table.key)?;
    if expected_rows != 0 {
        file.range.validate(table.key_type()).ok()?;
    }
    let mut previous = None;
    let mut source_rows = 0;
    for batch in reader {
        let batch = batch.ok()?;
        let rows = batch.num_rows();
        if rows == 0 {
            continue;
        }
        source_rows += rows;
        // Check all columns, even if the operation has found everything it needs.
        if source_rows > expected_rows {
            return None;
        }
        let keys = batch.column(key);
        if !ordered_keys(keys, previous.as_ref(), table.key_type(), &file.range) {
            return None;
        }
        previous = Some(keys.clone());
        if let Some(copy) = builder
            && copy.push(&batch).is_none()
        {
            *builder = None;
        }
        visit(batch);
    }
    (source_rows == expected_rows).then_some((source_rows, payload))
}

pub(in crate::engine) fn find(
    table: &TableDescriptor,
    file: &PartitionFile,
    bytes: Bytes,
    key: &Key,
    builder: &mut Option<PartitionBuilder>,
) -> Option<(usize, usize, Option<Row>)> {
    let key_column = table.schema.keys().position(|name| *name == table.key)?;
    let mut found = None;
    let (source_rows, payload) = scan(table, file, bytes, builder, |batch| {
        if found.is_some() {
            return;
        }
        let keys = batch.column(key_column);
        let index = match key {
            Key::Int64(key) => array::<Int64Array>(keys).values().binary_search(key).ok(),
            Key::Utf8(key) => {
                let keys = array::<StringArray>(keys);
                let key = key.as_str();
                if (keys.value(0)..=keys.value(keys.len() - 1)).contains(&key) {
                    (0..keys.len()).find(|&i| keys.value(i) == key)
                } else {
                    None
                }
            }
        };
        if let Some(index) = index {
            found = Some(BatchRow { batch, index });
        }
    })?;
    let row = found
        .map(|row| row.materialize(table.schema.iter().enumerate()))
        .transpose()
        .ok()?;
    Some((source_rows, payload, row))
}

pub(in crate::engine) fn cached(
    table: &TableDescriptor,
    cached: &PartitionBorrow,
    key: &Key,
) -> Result<Option<Row>, ProtocolError> {
    cached
        .find(key)
        .map(|(batch, index)| {
            BatchRow { batch, index }.materialize(table.schema.iter().enumerate())
        })
        .transpose()
}

pub(in crate::engine) struct BatchRow<B> {
    pub batch: B,
    pub index: usize,
}

impl<B: Borrow<RecordBatch>> BatchRow<B> {
    pub(in crate::engine) fn payload<'a>(
        &self,
        columns: impl Iterator<Item = (usize, (&'a String, &'a ColumnType))>,
    ) -> usize {
        8 + columns
            .map(|(i, (name, ty))| {
                let column = self.batch.borrow().column(i);
                let value = if column.is_null(self.index) {
                    0
                } else {
                    match ty {
                        ColumnType::Utf8 => array::<StringArray>(column).value(self.index).len(),
                        ColumnType::Bool => 1,
                        ColumnType::Int64 | ColumnType::Float64 => 8,
                        _ => crate::columns::value_bytes(column, self.index, self.index + 1),
                    }
                };
                8 + name.len() + value
            })
            .sum::<usize>()
    }

    pub(in crate::engine) fn materialize<'a>(
        &self,
        columns: impl Iterator<Item = (usize, (&'a String, &'a ColumnType))>,
    ) -> Result<Row, ProtocolError> {
        columns
            .map(|(i, (name, ty))| {
                let value = snapshot::scalar(self.batch.borrow().column(i), ty, self.index)?;
                Ok((name.clone(), value))
            })
            .collect()
    }
}

fn array<T: 'static>(array: &ArrayRef) -> &T {
    array
        .as_any()
        .downcast_ref::<T>()
        .expect("validated Arrow schema")
}

fn ordered_keys(
    keys: &ArrayRef,
    previous: Option<&ArrayRef>,
    ty: KeyType,
    range: &KeyRange,
) -> bool {
    match ty {
        KeyType::Int64 => {
            let bound = |key: &Key| match key {
                Key::Int64(value) => *value,
                _ => unreachable!("validated range"),
            };
            ordered(
                array::<Int64Array>(keys).values().iter().copied(),
                previous.map(|a| array::<Int64Array>(a).value(a.len() - 1)),
                range.lower.as_ref().map(bound),
                range.upper.as_ref().map(bound),
            )
        }
        KeyType::Utf8 => {
            fn bound(key: &Key) -> &str {
                match key {
                    Key::Utf8(value) => value,
                    _ => unreachable!("validated range"),
                }
            }
            let keys = array::<StringArray>(keys);
            ordered(
                (0..keys.len()).map(|i| keys.value(i)),
                previous.map(|a| array::<StringArray>(a).value(a.len() - 1)),
                range.lower.as_ref().map(bound),
                range.upper.as_ref().map(bound),
            )
        }
    }
}

fn ordered<T: Ord>(
    mut keys: impl Iterator<Item = T>,
    previous: Option<T>,
    lower: Option<T>,
    upper: Option<T>,
) -> bool {
    // Strict order establishes uniqueness and makes the endpoints sufficient
    // for the inclusive lower and exclusive upper bounds.
    let mut last = keys.next().expect("nonempty batch");
    if previous.is_some_and(|key| key >= last) || lower.is_some_and(|key| key > last) {
        return false;
    }
    for key in keys {
        if key <= last {
            return false;
        }
        last = key;
    }
    upper.is_none_or(|key| key > last)
}
