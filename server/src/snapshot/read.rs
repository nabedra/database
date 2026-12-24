use super::{
    budget::{self, Decoded},
    check_envelope, footer, key_ref, limit, logical_field, range_contains, row_base, scalar,
    stored, stored_validation,
    sums::Sums,
};
use crate::{
    columns::{
        self,
        pieces::{self, Pieces},
    },
    protocol::{self, ColumnId, ProtocolError, Row, TableDescriptor},
    storage::PartitionFile,
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions, new_null_array};
use arrow_schema::Schema;
use bytes::Bytes;
use parquet::{
    arrow::{
        ProjectionMask,
        arrow_reader::{
            ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReader,
            ParquetRecordBatchReaderBuilder, RowSelection, statistics::StatisticsConverter,
        },
    },
    basic::{Compression, ConvertedType, LogicalType, Type},
    file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::Range,
    sync::Arc,
};

const PROJECTED_BATCH_ROWS: usize = 64;
const FULL_BATCH_ROWS: usize = 1024;

/// A column of the file: a live one, or one the table has dropped since.
struct Physical<'a> {
    name: &'a str,
    nullable: bool,
    leaves: Range<usize>,
}

/// Values of one plain kind. A column of a list or a record type has one for each of its fields.
struct Leaf {
    kind: Kind,
    max_def: i16,
    max_rep: i16,
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Text,
    Bytes,
    Bool,
    Fixed(usize),
}

pub(super) struct Shard {
    bytes: Bytes,
    metadata: ArrowReaderMetadata,
    logical_to_physical: Vec<Option<usize>>,
    pub(super) count: usize,
    pub(super) payload: usize,
    decoded: Decoded,
    batch_decode: Decoded,
}

impl Shard {
    pub(super) fn open(
        table: &TableDescriptor,
        bytes: Bytes,
        expected_rows: Option<u64>,
    ) -> Result<Self, ProtocolError> {
        table.validate().map_err(stored_validation)?;
        let footer = check_envelope(&bytes)?;
        let shape = footer::validate(footer, protocol::MAX_SCHEMA_LEAVES)?;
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
        decoded.bytes()?;
        if expected_rows.is_some_and(|expected| expected != count as u64) {
            return Err(stored());
        }
        let (physical, leaves, logical_to_physical) = bind_columns(table, &metadata)?;
        let payload = preflight(
            &bytes[..data_end],
            &metadata,
            &physical,
            &leaves,
            count,
            &mut decoded,
        )?;
        let batch_decode = decoded.for_batches(count, shape.columns);
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let metadata =
            ArrowReaderMetadata::try_new(metadata.clone(), options).map_err(|_| stored())?;
        // The file's own types decide how Arrow reads it, so they have to be the table's, inside lists
        // and records too. A column that the table has dropped is never read.
        for (index, ty) in logical_to_physical.iter().zip(table.schema.values()) {
            if let Some(index) = index
                && metadata.schema().field(*index).data_type() != &columns::data_type(ty)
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
            batch_decode,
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
        let batch_size = if retain_all {
            let mut peak = self.decoded;
            peak.add_cells(rows.len(), missing)?;
            charge(peak, self.bytes.len())?;
            FULL_BATCH_ROWS
        } else {
            // Charge the current projection only. The physical preflight has
            // independently checked the full on-disk shard shape.
            (1..=PROJECTED_BATCH_ROWS)
                .rev()
                .find(|&n| {
                    let mut candidate = self.batch_decode;
                    candidate
                        .add_batch(rows.len().min(n), columns.len())
                        .is_ok()
                        && charge(candidate, self.bytes.len()).is_ok()
                })
                .ok_or_else(limit)?
        };

        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(
            self.bytes.clone(),
            self.metadata.clone(),
        );
        let mask = ProjectionMask::roots(builder.parquet_schema(), physical.iter().copied());
        let schema = Arc::new(Schema::new(
            table
                .schema
                .iter()
                .enumerate()
                .filter(|(index, _)| columns.contains(index))
                .map(|(_, (name, ty))| logical_field(table, name, ty))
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

type Bound<'a> = (Vec<Physical<'a>>, Vec<Leaf>, Vec<Option<usize>>);

fn bind_columns<'a>(
    table: &TableDescriptor,
    metadata: &'a ParquetMetaData,
) -> Result<Bound<'a>, ProtocolError> {
    let descriptor = metadata.file_metadata().schema_descr();
    let mut by_id = BTreeMap::<ColumnId, usize>::new();
    let mut by_name = BTreeMap::new();
    let stable = !table.column_ids.is_empty();
    let leaves = descriptor
        .columns()
        .iter()
        .map(|col| {
            let kind = match col.physical_type() {
                Type::BYTE_ARRAY
                    if matches!(col.logical_type_ref(), Some(LogicalType::String))
                        || col.converted_type() == ConvertedType::UTF8 =>
                {
                    Kind::Text
                }
                Type::BYTE_ARRAY => Kind::Bytes,
                Type::BOOLEAN => Kind::Bool,
                Type::INT32 | Type::FLOAT => Kind::Fixed(4),
                Type::INT64 | Type::DOUBLE => Kind::Fixed(8),
                Type::FIXED_LEN_BYTE_ARRAY => {
                    Kind::Fixed(usize::try_from(col.type_length()).map_err(|_| stored())?)
                }
                Type::INT96 => return Err(stored()),
            };
            Ok(Leaf {
                kind,
                max_def: col.max_def_level(),
                max_rep: col.max_rep_level(),
            })
        })
        .collect::<Result<Vec<_>, ProtocolError>>()?;
    let mut physical: Vec<Physical<'a>> = Vec::new();
    for index in 0..leaves.len() {
        let root = descriptor.get_column_root_idx(index);
        if let Some(column) = physical.get_mut(root) {
            column.leaves.end = index + 1;
            continue;
        }
        let column = descriptor.get_column_root(index);
        let name = if stable {
            let (id, name) = column
                .name()
                .strip_prefix('#')
                .and_then(|s| s.split_once(':'))
                .ok_or_else(stored)?;
            let id: ColumnId = id.parse().map_err(|_| stored())?;
            if super::physical_name_for_id(id, name) != column.name()
                || by_id.insert(id, root).is_some()
            {
                return Err(stored());
            }
            name
        } else {
            if by_name.insert(column.name(), root).is_some() {
                return Err(stored());
            }
            column.name()
        };
        protocol::validate_identifier(name).map_err(stored_validation)?;
        physical.push(Physical {
            name,
            nullable: column.is_optional(),
            leaves: index..index + 1,
        });
    }
    if !stable && by_name.len() != table.schema.len() {
        return Err(stored());
    }

    let mapping = table
        .schema
        .keys()
        .map(|name| {
            let index = if stable {
                by_id.get(&table.column_ids[name])
            } else {
                by_name.get(name.as_str())
            }
            .copied();
            let nullable = table.is_nullable(name);
            match index {
                Some(i) if !physical[i].nullable || nullable => Ok(index),
                None if stable && nullable => Ok(None),
                _ => Err(stored()),
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((physical, leaves, mapping))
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

/// A shard whose digest or checksums say that it is as this server wrote it, read by column. It trusts
/// that, so it doesn't walk through every page first.
#[derive(Clone)]
pub(crate) struct ColumnFile {
    pieces: Pieces,
    metadata: ArrowReaderMetadata,
    logical_to_physical: Vec<Option<usize>>,
    rows: usize,
    sums: Option<Sums>,
}

/// What the end of a file says.
pub(crate) enum Ending {
    /// These bytes have to come first.
    Needs(Range<u64>),
    /// It has no checksums, so only all of it can be checked.
    Whole,
    File(Box<ColumnFile>),
}

impl ColumnFile {
    /// All of a file whose digest was checked.
    pub(crate) fn open(
        table: &TableDescriptor,
        bytes: Bytes,
        expected_rows: u64,
    ) -> Result<Self, ProtocolError> {
        let footer = check_envelope(&bytes)?;
        footer::validate(footer, protocol::MAX_SCHEMA_LEAVES)?;
        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(&bytes)
            .map_err(|_| stored())?;
        Self::bind(table, Pieces::whole(bytes), metadata, expected_rows, None)
    }

    /// A file of which some bytes came, among them its last ones.
    pub(crate) fn from_end(
        table: &TableDescriptor,
        pieces: &Pieces,
        expected_rows: u64,
    ) -> Result<Ending, ProtocolError> {
        let length = pieces.length();
        let last = length.checked_sub(8).filter(|at| *at >= 4);
        let last = last.ok_or_else(stored)?;
        let Some(end) = pieces.get(last..length) else {
            return Ok(Ending::Needs(last..length));
        };
        let size = u32::from_le_bytes([end[0], end[1], end[2], end[3]]) as u64;
        if &end[4..] != b"PAR1" || size > last - 4 {
            return Err(stored());
        }
        if size > super::MAX_FOOTER_BYTES as u64 {
            return Err(limit());
        }
        let Some(footer) = pieces.get(last - size..last) else {
            return Ok(Ending::Needs(last - size..last));
        };
        footer::validate(&footer, protocol::MAX_SCHEMA_LEAVES)?;
        let metadata = ParquetMetaDataReader::decode_metadata(&footer).map_err(|_| stored())?;
        let Some(sums) = Sums::of(&metadata) else {
            return Ok(Ending::Whole);
        };
        if sums.end() > last - size {
            return Err(stored());
        }
        let Some(tail) = pieces.get(sums.end()..length) else {
            return Ok(Ending::Needs(sums.end()..length));
        };
        if !Sums::is_tail(&tail) {
            return Err(stored());
        }
        let mut reader = ParquetMetaDataReader::new_with_metadata(metadata)
            .with_page_index_policy(PageIndexPolicy::Optional);
        let read = reader.read_page_indexes(pieces);
        let metadata = read.and_then(|()| reader.finish()).map_err(|_| stored())?;
        let file = Self::bind(table, pieces.clone(), metadata, expected_rows, Some(sums))?;
        Ok(Ending::File(Box::new(file)))
    }

    fn bind(
        table: &TableDescriptor,
        pieces: Pieces,
        metadata: ParquetMetaData,
        expected_rows: u64,
        sums: Option<Sums>,
    ) -> Result<Self, ProtocolError> {
        if metadata.file_metadata().num_rows() as u64 != expected_rows {
            return Err(stored());
        }
        let (_, _, logical_to_physical) = bind_columns(table, &metadata)?;
        let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let metadata =
            ArrowReaderMetadata::try_new(Arc::new(metadata), options).map_err(|_| stored())?;
        for (index, ty) in logical_to_physical.iter().zip(table.schema.values()) {
            if let Some(index) = index
                && metadata.schema().field(*index).data_type() != &columns::data_type(ty)
            {
                return Err(stored());
            }
        }
        Ok(Self {
            rows: usize::try_from(expected_rows).map_err(|_| stored())?,
            pieces,
            metadata,
            logical_to_physical,
            sums,
        })
    }

    /// The same file with more of its bytes, which are checked.
    pub(crate) fn with(&self, more: &Pieces) -> Result<Self, ProtocolError> {
        let mut file = self.clone();
        for (start, bytes) in more.parts() {
            if !self
                .sums
                .as_ref()
                .is_some_and(|sums| sums.matches(*start, bytes))
            {
                return Err(stored());
            }
            file.pieces.add(*start, bytes.clone());
        }
        Ok(file)
    }

    pub(crate) fn pieces(&self) -> &Pieces {
        &self.pieces
    }

    /// What to ask the bucket for to read these columns of these rows.
    pub(crate) fn requests(&self, columns: &[usize], rows: &[Range<usize>]) -> Vec<Range<u64>> {
        let Some(sums) = &self.sums else {
            return Vec::new();
        };
        let roots: BTreeSet<_> = columns
            .iter()
            .filter_map(|column| self.logical_to_physical[*column])
            .collect();
        let descriptor = self.metadata.parquet_schema();
        let leaves = (0..descriptor.num_columns())
            .filter(|leaf| roots.contains(&descriptor.get_column_root_idx(*leaf)));
        let leaves: Vec<_> = leaves.collect();
        let metadata = self.metadata.metadata();
        let mut wanted = Vec::new();
        let mut first = 0;
        for (at, group) in metadata.row_groups().iter().enumerate() {
            let count = group.num_rows() as usize;
            let own = first..first + count;
            first = own.end;
            if !meet(&own, rows) {
                continue;
            }
            for leaf in &leaves {
                let (start, length) = group.column(*leaf).byte_range();
                let pages = metadata
                    .page_index()
                    .and_then(|index| index.offset_index(at, *leaf));
                let Some(pages) = pages else {
                    wanted.push(start..start + length);
                    continue;
                };
                let pages = pages.page_locations();
                for (place, page) in pages.iter().enumerate() {
                    let next = pages.get(place + 1);
                    let from = own.start + page.first_row_index as usize;
                    let to = next.map_or(own.end, |next| own.start + next.first_row_index as usize);
                    if meet(&(from..to), rows) {
                        let start = page.offset as u64;
                        wanted.push(start..start + page.compressed_page_size as u64);
                    }
                }
            }
        }
        let wanted = pieces::requests(wanted, super::sums::BLOCK_BYTES, sums.end());
        self.pieces.missing(&wanted)
    }

    /// The smallest and the largest value of a column, for each row group. Empty where the file
    /// doesn't say.
    pub(crate) fn bounds(&self, column: usize) -> Option<(ArrayRef, ArrayRef)> {
        let statistics = self.statistics(column)?;
        let groups = self.metadata.metadata().row_groups();
        Some((
            statistics.row_group_mins(groups).ok()?,
            statistics.row_group_maxes(groups).ok()?,
        ))
    }

    fn statistics(&self, column: usize) -> Option<StatisticsConverter<'_>> {
        let physical = (*self.logical_to_physical.get(column)?)?;
        StatisticsConverter::try_new(
            self.metadata.schema().field(physical).name(),
            self.metadata.schema(),
            self.metadata.parquet_schema(),
        )
        .ok()
    }

    /// The same for each page of these columns, with the rows of each page. Nothing when the file
    /// doesn't say, or when the pages of the columns have different rows.
    pub(crate) fn page_bounds(&self, columns: &[usize]) -> Option<PageBounds> {
        let metadata = self.metadata.metadata();
        let index = metadata.page_index()?;
        let groups: Vec<_> = (0..metadata.num_row_groups()).collect();
        let mut rows: Option<Vec<Range<usize>>> = None;
        let mut bounds = Vec::new();
        for column in columns {
            let statistics = self.statistics(*column)?;
            let leaf = statistics.parquet_column_index()?;
            let mut own = Vec::new();
            let mut first = 0;
            for group in &groups {
                let end = first + metadata.row_group(*group).num_rows() as usize;
                index.column_index(*group, leaf)?;
                let pages = index.offset_index(*group, leaf)?.page_locations();
                for (place, page) in pages.iter().enumerate() {
                    let next = pages.get(place + 1);
                    own.push(
                        first + page.first_row_index as usize
                            ..next.map_or(end, |next| first + next.first_row_index as usize),
                    );
                }
                first = end;
            }
            if rows.as_ref().is_some_and(|rows| *rows != own) {
                return None;
            }
            rows = Some(own);
            bounds.push((
                statistics.data_page_mins(index.as_ref(), &groups).ok()?,
                statistics.data_page_maxes(index.as_ref(), &groups).ok()?,
            ));
        }
        Some((rows?, bounds))
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    /// Rows and bytes of the batches that `batches` gives, at most, unless one row is larger.
    pub(crate) fn batch_size(&self, columns: &[usize], rows: &[Range<usize>]) -> (usize, usize) {
        const ROWS: usize = 8192;
        const BYTES: usize = 4 << 20;
        let row = self.row_bytes(columns, rows).max(1);
        let most = rows.iter().map(Range::len).sum::<usize>().min(ROWS);
        let batch = (BYTES / row).clamp(1, ROWS);
        (batch, row * batch.min(most))
    }

    /// The most bytes of one row in a page of these columns, decoded. Pages have about as many bytes, so
    /// where rows are large they have few.
    fn row_bytes(&self, columns: &[usize], rows: &[Range<usize>]) -> usize {
        let descriptor = self.metadata.parquet_schema();
        let metadata = self.metadata.metadata();
        let physical = columns
            .iter()
            .filter_map(|at| self.logical_to_physical[*at]);
        let roots: BTreeSet<_> = physical.collect();
        let leaves = (0..descriptor.num_columns())
            .filter(|leaf| roots.contains(&descriptor.get_column_root_idx(*leaf)));
        let mut bytes = 0;
        for leaf in leaves {
            let width = width(&descriptor.column(leaf));
            let (mut first, mut most) = (0, 0);
            for (at, group) in metadata.row_groups().iter().enumerate() {
                let own = first..first + group.num_rows() as usize;
                first = own.end;
                if own.is_empty() || !meet(&own, rows) {
                    continue;
                }
                let index = metadata.page_index();
                let Some(pages) = index.and_then(|index| index.offset_index(at, leaf)) else {
                    let size = group.column(leaf).uncompressed_size().max(0) as usize;
                    most = most.max(size.div_ceil(own.len()));
                    continue;
                };
                // What the texts of each page take when they are decoded. One that repeats itself is
                // stored in a hundredth of that.
                let texts = pages.unencoded_byte_array_data_bytes();
                let pages = pages.page_locations();
                for (place, page) in pages.iter().enumerate() {
                    let next = pages
                        .get(place + 1)
                        .map(|next| next.first_row_index as usize);
                    let from = page.first_row_index as usize;
                    let to = next.unwrap_or(own.len());
                    if from < to && meet(&(own.start + from..own.start + to), rows) {
                        let text = texts.and_then(|texts| texts.get(place)).copied();
                        let text = text.unwrap_or(0).max(0) as usize;
                        let size = text.max(page.compressed_page_size.max(0) as usize);
                        most = most.max(size.div_ceil(to - from) + width);
                    }
                }
            }
            bytes += most;
        }
        bytes
    }

    /// Some columns, in ascending order, of some rows, whose bytes have come.
    pub(crate) fn batches(
        self,
        table: &TableDescriptor,
        columns: &[usize],
        rows: &[Range<usize>],
    ) -> Result<ShardBatches, ProtocolError> {
        let (batch_rows, _) = self.batch_size(columns, rows);
        let physical: BTreeSet<_> = columns
            .iter()
            .filter_map(|column| self.logical_to_physical[*column])
            .collect();
        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(self.pieces, self.metadata);
        let mask = ProjectionMask::roots(builder.parquet_schema(), physical.iter().copied());
        let schema = Arc::new(Schema::new(
            columns
                .iter()
                .map(|column| {
                    let (name, ty) = table.schema.iter().nth(*column).ok_or_else(stored)?;
                    Ok(logical_field(table, name, ty))
                })
                .collect::<Result<Vec<_>, ProtocolError>>()?,
        ));
        let mapping = columns
            .iter()
            .map(|column| {
                self.logical_to_physical[*column].map(|index| physical.range(..index).count())
            })
            .collect();
        let mut builder = builder.with_projection(mask).with_batch_size(batch_rows);
        if rows != std::slice::from_ref(&(0..self.rows)) {
            builder = builder.with_row_selection(RowSelection::from_consecutive_ranges(
                rows.iter().filter(|range| !range.is_empty()).cloned(),
                self.rows,
            ));
        }
        Ok(ShardBatches {
            reader: builder.build().map_err(|_| stored())?,
            schema,
            mapping,
        })
    }
}

/// The rows of each page, and the smallest and largest value of each column in it.
pub(crate) type PageBounds = (Vec<Range<usize>>, Vec<(ArrayRef, ArrayRef)>);

/// Bytes of each value of a column beside its text.
fn width(column: &parquet::schema::types::ColumnDescriptor) -> usize {
    match column.physical_type() {
        Type::BOOLEAN => 1,
        Type::INT32 | Type::FLOAT | Type::BYTE_ARRAY => 4,
        Type::INT64 | Type::DOUBLE => 8,
        Type::INT96 | Type::FIXED_LEN_BYTE_ARRAY => 16,
    }
}

/// Whether some of the rows are in one of the ranges.
fn meet(own: &Range<usize>, ranges: &[Range<usize>]) -> bool {
    ranges
        .iter()
        .any(|range| range.start.max(own.start) < range.end.min(own.end))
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
        part.range
            .validate(table.key_type())
            .map_err(|_| stored())?;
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
                .map(|((name, ty), array)| Ok((name.clone(), scalar(array, ty, index)?)))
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
    leaves: &[Leaf],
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
        for (leaf, meta) in leaves.iter().zip(group.columns()) {
            if meta.uncompressed_size() > super::MAX_DECODED_PARTITION_BYTES as i64 {
                return Err(limit());
            }
            if meta.compression() != Compression::UNCOMPRESSED
                || meta.num_values() < group.num_rows()
                || (leaf.max_rep == 0 && meta.num_values() != group.num_rows())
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
            let values = usize::try_from(meta.num_values()).map_err(|_| stored())?;
            decoded.add_items(values - rows)?;
            let (mut left, mut started) = (values, 0);
            while !chunk.is_empty() {
                let (n, mut page, rest) = footer::data_page(chunk)?;
                chunk = rest;
                if n == 0 || n > left {
                    return Err(stored());
                }
                left -= n;
                // A value that repeats nothing starts a row.
                started += match leaf.max_rep {
                    0 => n,
                    max => count_levels(levels(&mut page)?, n, max, 0)?,
                };
                let valid = match leaf.max_def {
                    0 => n,
                    1 => count_present(levels(&mut page)?, n)?,
                    max => count_levels(levels(&mut page)?, n, max, max)?,
                };
                let bytes = plain_payload(page, leaf.kind, valid)?;
                if matches!(leaf.kind, Kind::Text | Kind::Bytes) {
                    decoded.add_strings(bytes)?;
                }
                payload = payload.checked_add(bytes).ok_or_else(limit)?;
            }
            if left != 0 || started != rows {
                return Err(stored());
            }
        }
    }
    if total_rows != count {
        return Err(stored());
    }
    Ok(payload)
}

/// Take the levels in front of a page's values, which say how long they are.
fn levels<'a>(page: &mut &'a [u8]) -> Result<&'a [u8], ProtocolError> {
    let (length, rest) = page.split_first_chunk::<4>().ok_or_else(stored)?;
    let (levels, values) = rest
        .split_at_checked(u32::from_le_bytes(*length) as usize)
        .ok_or_else(stored)?;
    *page = values;
    Ok(levels)
}

/// The length of a run and whether it is packed.
fn run_header(input: &mut &[u8]) -> Result<(usize, bool), ProtocolError> {
    let mut header = 0u32;
    for shift in (0..35).step_by(7) {
        let (&byte, rest) = input.split_first().ok_or_else(stored)?;
        *input = rest;
        if shift == 28 && byte > 15 {
            return Err(stored());
        }
        header |= u32::from(byte & 127) << shift;
        if byte & 128 == 0 {
            break;
        }
    }
    match (header >> 1) as usize {
        0 => Err(stored()),
        run => Ok((run, header & 1 == 1)),
    }
}

/// How many of `n` levels are `wanted`. Lists and records have levels of more than one bit.
fn count_levels(mut input: &[u8], n: usize, max: i16, wanted: i16) -> Result<usize, ProtocolError> {
    let bits = (16 - max.leading_zeros()) as usize;
    let (max, wanted) = (max as u32, wanted as u32);
    let (mut found, mut left) = (0, n);
    while left != 0 {
        let (run, packed) = run_header(&mut input)?;
        if !packed {
            let (value, rest) = input
                .split_at_checked(bits.div_ceil(8))
                .ok_or_else(stored)?;
            input = rest;
            let value = value
                .iter()
                .rev()
                .fold(0, |value, byte| value << 8 | u32::from(*byte));
            if value > max || run > left {
                return Err(stored());
            }
            found += run * usize::from(value == wanted);
            left -= run;
            continue;
        }
        if run > left.div_ceil(8) {
            return Err(stored());
        }
        let (groups, rest) = input.split_at_checked(run * bits).ok_or_else(stored)?;
        input = rest;
        let (mut window, mut held) = (0u32, 0);
        for &byte in groups {
            window |= u32::from(byte) << held;
            held += 8;
            while held >= bits && left != 0 {
                let value = window & ((1 << bits) - 1);
                if value > max {
                    return Err(stored());
                }
                found += usize::from(value == wanted);
                window >>= bits;
                held -= bits;
                left -= 1;
            }
        }
    }
    if !input.is_empty() {
        return Err(stored());
    }
    Ok(found)
}

/// Definition levels are a one-bit hybrid of RLE and packed groups of eight.
/// Only the final packed run can include up to seven padding bits.
fn count_present(mut input: &[u8], mut rows: usize) -> Result<usize, ProtocolError> {
    let mut present = 0;
    while rows != 0 {
        let (run, packed) = run_header(&mut input)?;
        if !packed {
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

fn plain_payload(mut buf: &[u8], kind: Kind, n: usize) -> Result<usize, ProtocolError> {
    let bytes = match kind {
        Kind::Text | Kind::Bytes => {
            let mut size = 0usize;
            for _ in 0..n {
                let (length, rest) = buf.split_first_chunk::<4>().ok_or_else(stored)?;
                let (value, tail) = rest
                    .split_at_checked(u32::from_le_bytes(*length) as usize)
                    .ok_or_else(stored)?;
                if kind == Kind::Text {
                    std::str::from_utf8(value).map_err(|_| stored())?;
                }
                size += value.len();
                buf = tail;
            }
            if !buf.is_empty() {
                return Err(stored());
            }
            return Ok(size);
        }
        Kind::Fixed(width) => n.checked_mul(width).ok_or_else(limit)?,
        Kind::Bool => {
            if buf.len() != n.div_ceil(8) {
                return Err(stored());
            }
            return Ok(n);
        }
    };
    if buf.len() != bytes {
        return Err(stored());
    }
    Ok(bytes)
}
