//! Arrays from the JSON of a request, one column at a time and without a map or a tree for each row.
use super::{data_type, field, invalid, table_schema, too_large};
use crate::protocol::{
    ColumnType, ColumnsPayload, ErrorCode, MAX_BATCH_ROWS, MAX_DECODED_PAYLOAD_BYTES, Outcome,
    ProtocolError, Scalar, TableDescriptor, Typed,
};
use arrow_array::{
    Array, ArrayRef, ListArray, RecordBatch, StructArray, UInt32Array,
    builder::{
        ArrayBuilder, BinaryBuilder, BooleanBuilder, Date32Builder, Decimal128Builder,
        Float32Builder, Float64Builder, Int8Builder, Int16Builder, Int32Builder, Int64Builder,
        StringBuilder, TimestampMicrosecondBuilder,
    },
    new_null_array,
};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, FieldRef, Fields};
use nabedra_protocol::{
    too_many_rows, uneven_columns, value_error,
    values::{self, JsonCursor},
};
use serde_json::value::RawValue;
use std::sync::Arc;

/// Builds the array of one column. Values arrive as JSON or as the scalars of a row.
pub(crate) enum Builder {
    Text(StringBuilder),
    Int64(Int64Builder),
    Int32(Int32Builder),
    Int16(Int16Builder),
    Int8(Int8Builder),
    Float64(Float64Builder),
    Float32(Float32Builder),
    Bool(BooleanBuilder),
    Date(Date32Builder),
    Timestamp(TimestampMicrosecondBuilder),
    Bytes(BinaryBuilder),
    Decimal(Decimal128Builder, u8, u8),
    List {
        field: FieldRef,
        item: Typed,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
        items: Box<Builder>,
    },
    Record {
        fields: Fields,
        types: Vec<(String, Typed)>,
        nulls: NullBufferBuilder,
        columns: Vec<Builder>,
    },
}

type Pushed = Result<(), String>;

/// What a list or a record costs for each value besides what is in it.
const SLOT_BYTES: usize = 16;

impl Builder {
    pub(crate) fn with_capacity(ty: &ColumnType, rows: usize, bytes: usize) -> Self {
        match ty {
            ColumnType::Utf8 => Self::Text(StringBuilder::with_capacity(rows, bytes)),
            ColumnType::Int64 => Self::Int64(Int64Builder::with_capacity(rows)),
            ColumnType::Int32 => Self::Int32(Int32Builder::with_capacity(rows)),
            ColumnType::Int16 => Self::Int16(Int16Builder::with_capacity(rows)),
            ColumnType::Int8 => Self::Int8(Int8Builder::with_capacity(rows)),
            ColumnType::Float64 => Self::Float64(Float64Builder::with_capacity(rows)),
            ColumnType::Float32 => Self::Float32(Float32Builder::with_capacity(rows)),
            ColumnType::Bool => Self::Bool(BooleanBuilder::with_capacity(rows)),
            ColumnType::Date => Self::Date(Date32Builder::with_capacity(rows)),
            ColumnType::Timestamp => Self::Timestamp(
                TimestampMicrosecondBuilder::with_capacity(rows).with_data_type(data_type(ty)),
            ),
            ColumnType::Bytes => Self::Bytes(BinaryBuilder::with_capacity(rows, bytes)),
            ColumnType::Decimal { digits, scale } => Self::Decimal(
                Decimal128Builder::with_capacity(rows).with_data_type(data_type(ty)),
                *digits,
                *scale,
            ),
            ColumnType::List(item) => Self::List {
                field: Arc::new(field(super::ITEM, item)),
                item: (**item).clone(),
                offsets: vec![0],
                nulls: NullBufferBuilder::new(rows),
                items: Box::new(Self::with_capacity(&item.ty, 0, 0)),
            },
            ColumnType::Record(types) => Self::Record {
                fields: types
                    .iter()
                    .map(|(name, typed)| field(name, typed))
                    .collect(),
                types: types.clone(),
                nulls: NullBufferBuilder::new(rows),
                columns: types
                    .iter()
                    .map(|(_, typed)| Self::with_capacity(&typed.ty, rows, 0))
                    .collect(),
            },
        }
    }

    pub(crate) fn push_null(&mut self) {
        match self {
            Self::Text(builder) => builder.append_null(),
            Self::Int64(builder) => builder.append_null(),
            Self::Int32(builder) => builder.append_null(),
            Self::Int16(builder) => builder.append_null(),
            Self::Int8(builder) => builder.append_null(),
            Self::Float64(builder) => builder.append_null(),
            Self::Float32(builder) => builder.append_null(),
            Self::Bool(builder) => builder.append_null(),
            Self::Date(builder) => builder.append_null(),
            Self::Timestamp(builder) => builder.append_null(),
            Self::Bytes(builder) => builder.append_null(),
            Self::Decimal(builder, ..) => builder.append_null(),
            Self::List { offsets, nulls, .. } => {
                offsets.push(*offsets.last().expect("the first offset"));
                nulls.append_null();
            }
            Self::Record { nulls, columns, .. } => {
                nulls.append_null();
                columns.iter_mut().for_each(Self::push_null);
            }
        }
    }

    /// A value from JSON that isn't null. `left` is what the whole request can still take.
    fn push_json(&mut self, cursor: &mut JsonCursor<'_>, left: &mut usize) -> Pushed {
        let bytes = match self {
            Self::Text(builder) => {
                let text = cursor.string()?;
                builder.append_value(&text);
                text.len() + 4
            }
            Self::Int64(builder) => {
                builder.append_value(cursor.integer(i64::MIN, i64::MAX)?);
                8
            }
            Self::Int32(builder) => {
                builder.append_value(cursor.integer(i32::MIN.into(), i32::MAX.into())? as i32);
                4
            }
            Self::Int16(builder) => {
                builder.append_value(cursor.integer(i16::MIN.into(), i16::MAX.into())? as i16);
                2
            }
            Self::Int8(builder) => {
                builder.append_value(cursor.integer(i8::MIN.into(), i8::MAX.into())? as i8);
                1
            }
            Self::Float64(builder) => {
                builder.append_value(cursor.float()?);
                8
            }
            Self::Float32(builder) => {
                builder.append_value(cursor.float32()?);
                4
            }
            Self::Bool(builder) => {
                builder.append_value(cursor.boolean()?);
                1
            }
            Self::Date(builder) => {
                builder.append_value(values::parse_date(&cursor.string()?)?);
                4
            }
            Self::Timestamp(builder) => {
                builder.append_value(values::parse_timestamp(&cursor.string()?)?);
                8
            }
            Self::Bytes(builder) => {
                let value = values::parse_bytes(&cursor.string()?)?;
                builder.append_value(&value);
                value.len() + 4
            }
            Self::Decimal(builder, digits, scale) => {
                let value = values::parse_decimal(&cursor.string()?, *digits, *scale)?;
                builder.append_value(value);
                16
            }
            Self::List {
                item,
                offsets,
                nulls,
                items,
                ..
            } => {
                let mut index = 0;
                cursor.items(|cursor| {
                    items
                        .push_typed(cursor, item, left)
                        .map_err(|error| format!("item {index}: {error}"))?;
                    index += 1;
                    Ok(())
                })?;
                offsets.push(i32::try_from(items.len()).map_err(|_| "the list is too long")?);
                nulls.append_non_null();
                SLOT_BYTES
            }
            Self::Record {
                types,
                nulls,
                columns,
                ..
            } => {
                cursor.fields(types, |cursor, index| {
                    let (name, typed) = &types[index];
                    match cursor {
                        Some(cursor) => columns[index]
                            .push_typed(cursor, typed, left)
                            .map_err(|error| format!("field \"{name}\": {error}")),
                        None => {
                            values::missing_field(&types[index])?;
                            columns[index].push_null();
                            spend(left, SLOT_BYTES)
                        }
                    }
                })?;
                nulls.append_non_null();
                SLOT_BYTES
            }
        };
        spend(left, bytes)
    }

    fn push_typed(
        &mut self,
        cursor: &mut JsonCursor<'_>,
        typed: &Typed,
        left: &mut usize,
    ) -> Pushed {
        if !cursor.null() {
            return self.push_json(cursor, left);
        }
        if !typed.nullable {
            return Err(format!("its type {} can't be empty", typed.ty));
        }
        self.push_null();
        spend(left, SLOT_BYTES)
    }

    /// A value of a row that has been checked against the column.
    pub(crate) fn push_scalar(&mut self, value: &Scalar) -> Pushed {
        match (self, value) {
            (builder, Scalar::Null) => builder.push_null(),
            (Self::Text(builder), Scalar::Utf8(text)) => builder.append_value(text),
            (Self::Int64(builder), Scalar::Int64(value)) => builder.append_value(*value),
            (Self::Float64(builder), Scalar::Float64(value)) => builder.append_value(*value),
            (Self::Bool(builder), Scalar::Bool(value)) => builder.append_value(*value),
            (Self::Float32(builder), Scalar::Float64(value)) if !value.is_finite() => {
                builder.append_value(*value as f32);
            }
            (builder, value) => {
                let json = match value {
                    Scalar::Nested(json) => std::borrow::Cow::Borrowed(json),
                    other => std::borrow::Cow::Owned(
                        serde_json::to_string(other).map_err(|error| error.to_string())?,
                    ),
                };
                let mut unlimited = usize::MAX;
                let raw = serde_json::from_str(&json).map_err(|error| error.to_string())?;
                return builder.push_json(&mut JsonCursor::new(raw), &mut unlimited);
            }
        }
        Ok(())
    }

    fn len(&self) -> usize {
        match self {
            Self::Text(builder) => builder.len(),
            Self::Int64(builder) => builder.len(),
            Self::Int32(builder) => builder.len(),
            Self::Int16(builder) => builder.len(),
            Self::Int8(builder) => builder.len(),
            Self::Float64(builder) => builder.len(),
            Self::Float32(builder) => builder.len(),
            Self::Bool(builder) => builder.len(),
            Self::Date(builder) => builder.len(),
            Self::Timestamp(builder) => builder.len(),
            Self::Bytes(builder) => builder.len(),
            Self::Decimal(builder, ..) => builder.len(),
            Self::List { offsets, .. } => offsets.len() - 1,
            Self::Record { nulls, .. } => nulls.len(),
        }
    }

    pub(crate) fn finish(self) -> ArrayRef {
        match self {
            Self::Text(mut builder) => Arc::new(builder.finish()),
            Self::Int64(mut builder) => Arc::new(builder.finish()),
            Self::Int32(mut builder) => Arc::new(builder.finish()),
            Self::Int16(mut builder) => Arc::new(builder.finish()),
            Self::Int8(mut builder) => Arc::new(builder.finish()),
            Self::Float64(mut builder) => Arc::new(builder.finish()),
            Self::Float32(mut builder) => Arc::new(builder.finish()),
            Self::Bool(mut builder) => Arc::new(builder.finish()),
            Self::Date(mut builder) => Arc::new(builder.finish()),
            Self::Timestamp(mut builder) => Arc::new(builder.finish()),
            Self::Bytes(mut builder) => Arc::new(builder.finish()),
            Self::Decimal(mut builder, ..) => Arc::new(builder.finish()),
            Self::List {
                field,
                offsets,
                mut nulls,
                items,
                ..
            } => Arc::new(ListArray::new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                items.finish(),
                nulls.finish(),
            )),
            Self::Record {
                fields,
                mut nulls,
                columns,
                ..
            } => {
                let length = nulls.len();
                let columns = columns.into_iter().map(Self::finish).collect();
                Arc::new(
                    StructArray::try_new_with_length(fields, columns, nulls.finish(), length)
                        .expect("fields as long as their record"),
                )
            }
        }
    }
}

/// The message is never shown: `read_column` says which limit it was.
fn spend(left: &mut usize, bytes: usize) -> Pushed {
    match left.checked_sub(bytes) {
        Some(rest) => {
            *left = rest;
            Ok(())
        }
        None => {
            *left = 0;
            Err(String::new())
        }
    }
}

/// The rows of a request, in the order of the table and sorted by key.
pub(crate) struct SortedInsert {
    pub(crate) batch: RecordBatch,
    /// Where each row was in the request, when it wasn't in the same place.
    order: Option<Vec<u32>>,
}

impl SortedInsert {
    /// Ranges of the sorted rows as requests of their own, with the text that `payload` has for them.
    pub(crate) fn pieces(
        &self,
        payload: &ColumnsPayload,
        ranges: impl Iterator<Item = std::ops::Range<usize>> + Clone,
    ) -> Result<Vec<ColumnsPayload>, ProtocolError> {
        let mut pieces: Vec<_> = ranges
            .clone()
            .map(|_| ColumnsPayload {
                table_id: payload.table_id,
                columns: payload.columns.clone(),
                values: Vec::with_capacity(payload.columns.len()),
            })
            .collect();
        let mut texts = Vec::with_capacity(self.batch.num_rows());
        for json in &payload.values {
            texts.clear();
            JsonCursor::new(json)
                .items(|cursor| {
                    texts.push(cursor.skip());
                    Ok(())
                })
                .map_err(|_| super::internal("a request changed while it was read"))?;
            for (piece, range) in pieces.iter_mut().zip(ranges.clone()) {
                let mut json = String::from("[");
                for row in range {
                    if json.len() > 1 {
                        json.push(',');
                    }
                    json.push_str(
                        texts[self.order.as_ref().map_or(row, |order| order[row] as usize)],
                    );
                }
                json.push(']');
                piece.values.push(
                    RawValue::from_string(json)
                        .map_err(|_| super::internal("a request changed while it was read"))?,
                );
            }
        }
        Ok(pieces)
    }
}

/// The rows of `table.insert_many` by column. Names have been checked against the table, and a column
/// that isn't there is empty.
pub(crate) fn read_rows_by_column(
    table: &TableDescriptor,
    payload: &ColumnsPayload,
) -> Result<SortedInsert, ProtocolError> {
    let mut left = MAX_DECODED_PAYLOAD_BYTES;
    let mut arrays: Vec<Option<ArrayRef>> = vec![None; table.schema.len()];
    let mut before: Option<usize> = None;
    for (name, json) in payload.columns.iter().zip(&payload.values) {
        let index = table
            .schema
            .position(name)
            .ok_or_else(|| invalid(format!("the table has no column \"{name}\"")))?;
        let typed = table.schema[name].clone().with(table.is_nullable(name));
        let mut builder = Builder::with_capacity(&typed.ty, before.unwrap_or(0), 0);
        let (mut row, mut many) = (0, false);
        let read = JsonCursor::new(json).items(|cursor| {
            many = row == MAX_BATCH_ROWS;
            if many {
                return Err(String::new());
            }
            builder.push_typed(cursor, &typed, &mut left)?;
            row += 1;
            Ok(())
        });
        if many {
            return Err(too_many_rows());
        }
        if let Err(error) = read {
            return Err(if left == 0 {
                too_large("the rows of one request take 64 MiB at most")
            } else {
                value_error(name, row, &error)
            });
        }
        if before.is_some_and(|before| before != row) {
            return Err(uneven_columns(name, row, before.unwrap_or(0)));
        }
        before = Some(row);
        arrays[index] = Some(builder.finish());
    }
    let rows = before.unwrap_or(0);
    let schema = Arc::new(table_schema(table));
    let columns = arrays
        .into_iter()
        .zip(schema.fields())
        .map(|(array, field)| array.unwrap_or_else(|| new_null_array(field.data_type(), rows)))
        .collect();
    let batch = RecordBatch::try_new(schema, columns)
        .map_err(|_| super::internal("columns don't fit their table"))?;
    if !table.is_keyed() {
        return Ok(SortedInsert { batch, order: None });
    }
    sorted_by_key(table, batch)
}

fn sorted_by_key(
    table: &TableDescriptor,
    batch: RecordBatch,
) -> Result<SortedInsert, ProtocolError> {
    let keys = batch.column(table.schema.position(&table.key).expect("a checked table"));
    let order = match keys.data_type() {
        DataType::Utf8 => {
            let keys = super::downcast::<arrow_array::StringArray>(keys.as_any());
            order(keys.len(), |index| keys.value(index))
        }
        _ => {
            let keys = super::downcast::<arrow_array::Int64Array>(keys.as_any());
            order(keys.len(), |index| keys.value(index))
        }
    }
    .ok_or_else(|| {
        ProtocolError::new(
            ErrorCode::Conflict,
            "duplicate primary key",
            Outcome::NotApplied,
        )
    })?;
    match order {
        None => Ok(SortedInsert { batch, order: None }),
        Some(order) => {
            let order = UInt32Array::from(order);
            let batch = arrow_select::take::take_record_batch(&batch, &order)
                .map_err(|_| super::internal("rows can't be sorted"))?;
            Ok(SortedInsert {
                batch,
                order: Some(order.values().to_vec()),
            })
        }
    }
}

/// None when a key is there twice, `Some(None)` when the rows are in order already.
fn order<K: Ord>(rows: usize, key: impl Fn(usize) -> K) -> Option<Option<Vec<u32>>> {
    if (1..rows).all(|index| key(index - 1) < key(index)) {
        return Some(None);
    }
    let mut order: Vec<u32> = (0..rows as u32).collect();
    order.sort_unstable_by_key(|index| key(*index as usize));
    order
        .windows(2)
        .all(|pair| key(pair[0] as usize) < key(pair[1] as usize))
        .then_some(Some(order))
}
