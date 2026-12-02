use super::{
    budget::{self, Decoded},
    check_envelope, footer, key_ref, limit, logical_field, range_contains, row_base, scalar,
    stored, stored_validation,
};
use crate::{
    protocol::{self, ColumnId, ColumnType, ProtocolError, Row, TableDescriptor},
    storage::PartitionFile,
};
use arrow_array::{RecordBatch, RecordBatchOptions, new_null_array};
use arrow_schema::Schema;
use bytes::Bytes;
use parquet::{
    arrow::{
        ProjectionMask,
        arrow_reader::{
            ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
            ParquetRecordBatchReaderBuilder,
        },
    },
    basic::{Compression, Type},
    file::metadata::{ParquetMetaData, ParquetMetaDataReader},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::Arc,
};

const PROJECTED_BATCH_ROWS: usize = 64;
const FULL_BATCH_ROWS: usize = 1024;

struct Physical<'a> {
    name: &'a str,
    ty: ColumnType,
    nullable: bool,
}

pub(super) struct Shard {
    bytes: Bytes,
    metadata: ArrowReaderMetadata,
    logical_to_physical: Vec<Option<usize>>,
    pub(super) count: usize,
    pub(super) payload: usize,
    decoded: Decoded,
}

impl Shard {
    pub(super) fn open(
        table: &TableDescriptor,
        bytes: Bytes,
        expected_rows: Option<u64>,
    ) -> Result<Self, ProtocolError> {
        table.validate().map_err(stored_validation)?;
        let footer = check_envelope(&bytes)?;
        let shape = footer::validate(footer, protocol::MAX_SCHEMA_COLUMNS)?;
        let resident = budget::metadata(footer.len(), shape.columns, shape.groups)?;
        charge(Decoded::new(resident, 0, 0)?, bytes.len())?;
        let data_end = bytes.len() - 8 - footer.len();
        let metadata = Arc::new(
            ParquetMetaDataReader::new()
                .parse_and_finish(&bytes)
                .map_err(|_| stored())?,
        );
        let count = usize::try_from(metadata.file_metadata().num_rows()).map_err(|_| stored())?;
        let mut decoded = Decoded::new(resident, count, shape.columns)?;
        charge(decoded, bytes.len())?;
        if expected_rows.is_some_and(|expected| expected != count as u64) {
            return Err(stored());
        }
        let (physical, logical_to_physical) = bind_columns(table, &metadata)?;
        let payload = preflight(
            &bytes[..data_end],
            &metadata,
            &physical,
            count,
            &mut decoded,
        )?;
        charge(decoded, bytes.len())?;
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let metadata =
            ArrowReaderMetadata::try_new(metadata.clone(), options).map_err(|_| stored())?;
        // Never allow a logical annotation to select a different Arrow decoder.
        for (field, col) in metadata.schema().fields().iter().zip(&physical) {
            if field.data_type() != &super::data_type(col.ty) || field.is_nullable() != col.nullable
            {
                return Err(stored());
            }
        }
        Ok(Self {
            bytes,
            metadata,
            logical_to_physical,
            count,
            payload,
            decoded,
        })
    }

    pub(super) fn open_partition(
        table: &TableDescriptor,
        bytes: Bytes,
        expected_rows: u64,
    ) -> Result<Self, ProtocolError> {
        if bytes.len() > super::MAX_ENCODED_PARTITION_BYTES {
            return Err(limit());
        }
        Self::open(table, bytes, Some(expected_rows))
    }

    pub(super) fn batches(
        &self,
        table: &TableDescriptor,
        columns: impl IntoIterator<Item = usize>,
        rows: Range<usize>,
        retain_all: bool,
    ) -> Result<ShardBatches, ProtocolError> {
        if rows.start > rows.end || rows.end > self.count {
            return Err(stored());
        }
        let columns = columns.into_iter().collect::<BTreeSet<_>>();
        let mut physical = BTreeSet::new();
        let mut missing = 0;
        for &column in &columns {
            match self.logical_to_physical.get(column).ok_or_else(stored)? {
                Some(index) => {
                    physical.insert(*index);
                }
                None => missing += 1,
            }
        }
        // A consumer of partition_batches may retain every batch (e.g. the
        // cache). Streaming retains only its current batch and one row.
        let mut peak = self.decoded;
        let batch_size = if retain_all {
            FULL_BATCH_ROWS
        } else if missing == 0 {
            PROJECTED_BATCH_ROWS
        } else {
            // Reserve enough for a bounded projection even when an added
            // column is the only column requested.
            (1..=PROJECTED_BATCH_ROWS)
                .rev()
                .find(|&n| {
                    let mut candidate = peak;
                    candidate.add_missing(rows.len().min(n), missing).is_ok()
                        && charge(candidate, self.bytes.len()).is_ok()
                })
                .ok_or_else(limit)?
        };
        let retained = if retain_all {
            rows.len()
        } else {
            rows.len().min(batch_size)
        };
        peak.add_missing(retained, missing)?;
        charge(peak, self.bytes.len())?;

        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            self.bytes.clone(),
            self.metadata.clone(),
        );
        let mask = ProjectionMask::leaves(builder.parquet_schema(), physical.iter().copied());
        let schema = Arc::new(Schema::new(
            table
                .schema
                .iter()
                .enumerate()
                .filter(|(index, _)| columns.contains(index))
                .map(|(_, (name, ty))| logical_field(table, name, *ty))
                .collect::<Vec<_>>(),
        ));
        let mapping = columns
            .into_iter()
            .map(|logical| {
                self.logical_to_physical[logical].map(|index| physical.range(..index).count())
            })
            .collect();
        let reader = builder
            .with_projection(mask)
            .with_offset(rows.start)
            .with_limit(rows.len())
            .with_batch_size(batch_size)
            .build()
            .map_err(|_| stored())?;
        Ok(ShardBatches {
            reader,
            schema,
            mapping,
        })
    }

    pub(super) fn verify_file(&self, part: &PartitionFile) -> Result<(), ProtocolError> {
        if part.byte_size != self.bytes.len() as u64 || part.payload_bytes != self.payload as u64 {
            return Err(stored());
        }
        Ok(())
    }
}

fn charge(decoded: Decoded, encoded: usize) -> Result<(), ProtocolError> {
    let bytes = decoded
        .bytes()?
        .checked_add(encoded.checked_mul(4).ok_or_else(limit)?)
        .ok_or_else(limit)?;
    crate::scheduling::check_task_memory(bytes as u64)
}

fn bind_columns<'a>(
    table: &TableDescriptor,
    metadata: &'a ParquetMetaData,
) -> Result<(Vec<Physical<'a>>, Vec<Option<usize>>), ProtocolError> {
    let descriptor = metadata.file_metadata().schema_descr();
    let mut by_id = BTreeMap::<ColumnId, usize>::new();
    let mut by_name = BTreeMap::new();
    let stable = !table.column_ids.is_empty();
    let mut physical = Vec::new();
    for (index, col) in descriptor.columns().iter().enumerate() {
        let name = if stable {
            let (id, name) = col
                .name()
                .strip_prefix('#')
                .and_then(|s| s.split_once(':'))
                .ok_or_else(stored)?;
            let id: ColumnId = id.parse().map_err(|_| stored())?;
            if super::physical_name_for_id(id, name) != col.name()
                || by_id.insert(id, index).is_some()
            {
                return Err(stored());
            }
            name
        } else {
            if by_name.insert(col.name(), index).is_some() {
                return Err(stored());
            }
            col.name()
        };
        protocol::validate_identifier(name).map_err(stored_validation)?;
        let ty = match col.physical_type() {
            Type::BYTE_ARRAY => ColumnType::Utf8,
            Type::INT64 => ColumnType::Int64,
            Type::DOUBLE => ColumnType::Float64,
            Type::BOOLEAN => ColumnType::Bool,
            _ => return Err(stored()),
        };
        if col.max_rep_level() != 0 || !matches!(col.max_def_level(), 0 | 1) {
            return Err(stored());
        }
        physical.push(Physical {
            name,
            ty,
            nullable: col.max_def_level() == 1,
        });
    }
    if !stable && by_name.len() != table.schema.len() {
        return Err(stored());
    }

    let mapping = table
        .schema
        .iter()
        .map(|(name, ty)| {
            let index = if stable {
                by_id.get(&table.column_ids[name])
            } else {
                by_name.get(name.as_str())
            }
            .copied();
            let nullable = table.nullable_columns.contains(name);
            match index {
                Some(i) if physical[i].ty == *ty && (!physical[i].nullable || nullable) => {
                    Ok(index)
                }
                None if stable && nullable => Ok(None),
                _ => Err(stored()),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((physical, mapping))
}

pub(crate) struct ShardBatches {
    reader: ParquetRecordBatchReader,
    schema: Arc<Schema>,
    mapping: Vec<Option<usize>>,
}

impl Iterator for ShardBatches {
    type Item = Result<RecordBatch, ProtocolError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = match self.reader.next()? {
            Ok(batch) => batch,
            Err(_) => return Some(Err(stored())),
        };
        let columns = self
            .mapping
            .iter()
            .zip(self.schema.fields())
            .map(|(physical, field)| {
                physical.map_or_else(
                    || new_null_array(field.data_type(), batch.num_rows()),
                    |index| batch.column(index).clone(),
                )
            })
            .collect();
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Some(
            RecordBatch::try_new_with_options(self.schema.clone(), columns, &options)
                .map_err(|_| stored()),
        )
    }
}

pub(crate) fn partition_batches(
    table: &TableDescriptor,
    bytes: Bytes,
    expected_rows: u64,
) -> Result<(ShardBatches, usize, usize), ProtocolError> {
    let shard = Shard::open_partition(table, bytes, expected_rows)?;
    let reader = shard.batches(table, 0..table.schema.len(), 0..shard.count, true)?;
    Ok((reader, shard.count, shard.payload))
}

pub(super) fn decode(
    table: &TableDescriptor,
    bytes: Bytes,
    expected_rows: Option<u64>,
    part: Option<&PartitionFile>,
) -> Result<Vec<Row>, ProtocolError> {
    let shard = if let Some(part) = part {
        let key_type = *table.schema.get(&table.key).ok_or_else(stored)?;
        part.range.validate(key_type).map_err(|_| stored())?;
        let shard = Shard::open_partition(table, bytes, part.row_count)?;
        shard.verify_file(part)?;
        shard
    } else {
        Shard::open(table, bytes, expected_rows)?
    };
    let reader = shard.batches(table, 0..table.schema.len(), 0..shard.count, true)?;
    let mut rows: Vec<Row> = Vec::new();
    rows.try_reserve_exact(shard.count).map_err(|_| limit())?;
    for batch in reader {
        let batch = batch?;
        if batch.num_rows() > shard.count.saturating_sub(rows.len()) {
            return Err(stored());
        }
        for index in 0..batch.num_rows() {
            let row = table
                .schema
                .iter()
                .zip(batch.columns())
                .map(|((name, ty), array)| Ok((name.clone(), scalar(array, *ty, index)?)))
                .collect::<Result<Row, ProtocolError>>()?;
            if let Some(part) = part {
                let key = key_ref(table, &row);
                if !range_contains(&part.range, key)
                    || rows
                        .last()
                        .is_some_and(|previous| key_ref(table, previous) >= key)
                {
                    return Err(stored());
                }
            }
            rows.push(row);
        }
    }
    if rows.len() != shard.count {
        return Err(stored());
    }
    if part.is_none() {
        let mut keys = BTreeSet::new();
        for row in &rows {
            if !keys.insert(key_ref(table, row)) {
                return Err(stored());
            }
        }
    }
    Ok(rows)
}

fn preflight(
    bytes: &[u8],
    metadata: &ParquetMetaData,
    physical: &[Physical<'_>],
    count: usize,
    decoded: &mut Decoded,
) -> Result<usize, ProtocolError> {
    let mut payload = count
        .checked_mul(row_base(physical.iter().map(|col| col.name)))
        .ok_or_else(limit)?;
    let mut total_rows = 0usize;
    let mut last_end = 4;
    for group in metadata.row_groups() {
        let rows = usize::try_from(group.num_rows()).map_err(|_| stored())?;
        total_rows = total_rows.checked_add(rows).ok_or_else(limit)?;
        if rows == 0 || total_rows > count {
            return Err(stored());
        }
        for (col, meta) in physical.iter().zip(group.columns()) {
            if meta.uncompressed_size() > super::MAX_DECODED_PARTITION_BYTES as i64 {
                return Err(limit());
            }
            if meta.compression() != Compression::UNCOMPRESSED
                || meta.num_values() != group.num_rows()
                || meta.dictionary_page_offset().is_some()
                || meta.uncompressed_size() != meta.compressed_size()
                || meta.file_path().is_some()
            {
                return Err(stored());
            }
            let start = usize::try_from(meta.data_page_offset()).map_err(|_| stored())?;
            let length = usize::try_from(meta.compressed_size()).map_err(|_| stored())?;
            let end = start.checked_add(length).ok_or_else(stored)?;
            if start < last_end {
                return Err(stored());
            }
            last_end = end;
            let mut chunk = bytes.get(start..end).ok_or_else(stored)?;
            let mut left = rows;
            while !chunk.is_empty() {
                let (n, mut page, rest) = footer::data_page(chunk)?;
                chunk = rest;
                if n == 0 || n > left {
                    return Err(stored());
                }
                left -= n;
                let valid = if col.nullable {
                    let (length, rest) = page.split_first_chunk::<4>().ok_or_else(stored)?;
                    let (levels, data) = rest
                        .split_at_checked(u32::from_le_bytes(*length) as usize)
                        .ok_or_else(stored)?;
                    page = data;
                    count_present(levels, n)?
                } else {
                    n
                };
                let bytes = plain_payload(page, col.ty, valid)?;
                if col.ty == ColumnType::Utf8 {
                    decoded.add_strings(bytes)?;
                }
                payload = payload.checked_add(bytes).ok_or_else(limit)?;
            }
            if left != 0 {
                return Err(stored());
            }
        }
    }
    if total_rows != count {
        return Err(stored());
    }
    Ok(payload)
}

/// Definition levels are a one-bit hybrid of RLE and packed groups of eight.
/// Only the final packed run can include up to seven padding bits.
fn count_present(mut input: &[u8], mut rows: usize) -> Result<usize, ProtocolError> {
    let mut present = 0;
    while rows != 0 {
        let mut header = 0u32;
        for shift in (0..35).step_by(7) {
            let (&byte, rest) = input.split_first().ok_or_else(stored)?;
            input = rest;
            if shift == 28 && byte > 15 {
                return Err(stored());
            }
            header |= u32::from(byte & 127) << shift;
            if byte & 128 == 0 {
                break;
            }
        }
        let run = (header >> 1) as usize;
        if run == 0 {
            return Err(stored());
        }
        if header & 1 == 0 {
            let (&value, rest) = input.split_first().ok_or_else(stored)?;
            if value > 1 || run > rows {
                return Err(stored());
            }
            present += run * usize::from(value);
            rows -= run;
            input = rest;
        } else {
            if run > rows.div_ceil(8) {
                return Err(stored());
            }
            let (packed, rest) = input.split_at_checked(run).ok_or_else(stored)?;
            input = rest;
            for &byte in packed {
                let valid = rows.min(8);
                present += (byte & (u8::MAX >> (8 - valid))).count_ones() as usize;
                rows -= valid;
            }
        }
    }
    if !input.is_empty() {
        return Err(stored());
    }
    Ok(present)
}

fn plain_payload(mut buf: &[u8], ty: ColumnType, n: usize) -> Result<usize, ProtocolError> {
    match ty {
        ColumnType::Utf8 => {
            let mut size = 0usize;
            for _ in 0..n {
                let (length, rest) = buf.split_first_chunk::<4>().ok_or_else(stored)?;
                let (value, tail) = rest
                    .split_at_checked(u32::from_le_bytes(*length) as usize)
                    .ok_or_else(stored)?;
                std::str::from_utf8(value).map_err(|_| stored())?;
                size += value.len();
                buf = tail;
            }
            if !buf.is_empty() {
                return Err(stored());
            }
            Ok(size)
        }
        ColumnType::Int64 | ColumnType::Float64 => {
            let bytes = n.checked_mul(8).ok_or_else(limit)?;
            if buf.len() != bytes {
                return Err(stored());
            }
            if ty == ColumnType::Float64
                && buf
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .any(|b| !f64::from_le_bytes(*b).is_finite())
            {
                return Err(stored());
            }
            Ok(bytes)
        }
        ColumnType::Bool => {
            if buf.len() != n.div_ceil(8) {
                return Err(stored());
            }
            Ok(n)
        }
    }
}
