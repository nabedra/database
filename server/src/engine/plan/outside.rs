//! Reading files of other systems as if they were a table: the footer and the columns of a Parquet file
//! that a query needs, and the whole of a CSV or JSON file, in parts when it is large.
use super::{
    budget::{FileSpace, Files},
    crew::Task,
    expression::{cast, column, engine},
    internal,
    meter::Step,
    scan::{Condition, Scan, Stop, WHOLE_BYTES, failed, met, unreadable},
    skip::Skip,
    tree::schema,
};
use crate::{
    columns::{
        data_type,
        files::{Footer, Foreign, GroupRows},
        invalid,
        pages::{Fetch, Source},
        pieces::{Pieces, requests},
    },
    engine::files::{
        Ask, Bad, Chunks, Outside, Packed, Part, READING_BYTES, TextFile, TextSource, Wait,
        beginning, lines_before, relaxed,
    },
    protocol::{ColumnType, ErrorCode, Outcome, ProtocolError},
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, ListArray, RecordBatch, RecordBatchOptions, StringArray,
    StructArray, cast::AsArray, new_null_array,
};
use arrow_schema::DataType;
use bytes::Bytes;
use nabedra_columnar::{Error, operators::Rows};
use nabedra_protocol::{
    check::Column,
    plan::{BadRows, FileFormat},
};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    ops::Range,
    sync::{Arc, Mutex, PoisonError, atomic::Ordering},
};

/// The bytes of a Parquet file whose row groups are read together, and of the parts of a text file.
const GROUPS_BYTES: u64 = 64 << 20;
const TEXT_BYTES: u64 = 32 << 20;
/// The first piece of a text file, whose beginning says how it is written.
const FIRST_BYTES: u64 = 8 << 20;
const SAMPLE_BYTES: usize = 1 << 20;
const END_BYTES: u64 = 128 << 10;
/// Files whose first bytes are asked for before their turn.
const AHEAD: usize = 16;
const BATCH_ROWS: usize = 8192;

type Result<T, E = Error> = std::result::Result<T, E>;

struct Reader {
    scan: Scan,
    condition: Option<Condition>,
    outside: Arc<Outside>,
    text: TextSource,
    files: Arc<Files>,
    stop: Stop,
    step: Arc<Step>,
    ahead: Mutex<Ahead>,
}

#[derive(Default)]
struct Ahead {
    numbers: Vec<usize>,
    asked: usize,
    opened: usize,
    coming: BTreeMap<usize, (Wait, FileSpace)>,
}

/// A file that was looked at.
enum Opened {
    Parquet {
        file: Foreign,
        /// All of it, if it is small.
        whole: Option<Pieces>,
        fits: Vec<Fit>,
        _space: Option<FileSpace>,
    },
    Text(TextFile),
}

/// Where the values of a column come from.
struct Fit {
    /// The column of the file. One without is empty.
    place: Option<usize>,
    from: ColumnType,
}

/// What the parts of a file share.
#[derive(Default)]
struct Shared {
    opened: Option<Arc<Opened>>,
    /// The first bytes, for the first part of a text file.
    first: Option<(Bytes, FileSpace)>,
}

/// The parts of the files, and the number of the file of each.
pub(super) fn parts(
    scan: Scan,
    outside: &Arc<Outside>,
    files: &Arc<Files>,
    stop: &Stop,
    step: &Arc<Step>,
    threads: usize,
) -> Result<(Vec<Task<Rows>>, Vec<usize>)> {
    let columns = scan.table.columns();
    let bad_rows = outside.spec.bad_rows;
    let declared = outside.spec.columns.len();
    // Whether a row is a bad one can't depend on the columns that a query happens to read, unless the
    // query fails with the first one.
    let wanted = |at: usize| scan.read.contains(&at) || bad_rows != BadRows::Stop;
    let text = TextSource {
        format: outside.spec.format,
        columns: columns[..declared].to_vec(),
        wanted: (0..declared).map(wanted).collect(),
    };
    let numbers = scan.table.outside_files(outside);
    let _ = step.seen.outside.set(Arc::clone(outside));
    let reader = Arc::new(Reader {
        condition: Condition::new(&scan.all, &scan.columns)?,
        scan,
        outside: Arc::clone(outside),
        text,
        files: Arc::clone(files),
        stop: stop.clone(),
        step: Arc::clone(step),
        ahead: Mutex::new(Ahead {
            numbers: numbers.clone(),
            ..Ahead::default()
        }),
    });
    let mut parts: Vec<Task<Rows>> = Vec::new();
    let mut of = Vec::new();
    for number in numbers {
        let size = outside.files[number].size;
        let each = match outside.spec.format {
            FileFormat::Parquet => GROUPS_BYTES,
            // The line of a bad row that is kept is known when all the lines before were read.
            _ if bad_rows == BadRows::Keep || !outside.divides(number) => u64::MAX,
            _ => (size / (4 * threads.max(1) as u64))
                .next_multiple_of(FIRST_BYTES)
                .clamp(FIRST_BYTES, TEXT_BYTES),
        };
        let count = size.div_ceil(each).max(1);
        let shared = Arc::new(Mutex::new(Shared::default()));
        for part in 0..count {
            let range = part * each..size.min((part + 1).saturating_mul(each));
            let (reader, shared) = (Arc::clone(&reader), Arc::clone(&shared));
            of.push(number);
            parts.push(Box::new(move || {
                let step = Arc::clone(&reader.step);
                step.open(|| reader.open(number, part as usize, range, &shared))
            }));
        }
    }
    Ok((parts, of))
}

impl Reader {
    fn open(
        self: Arc<Self>,
        number: usize,
        part: usize,
        range: Range<u64>,
        shared: &Mutex<Shared>,
    ) -> Result<Rows> {
        self.stop.check()?;
        let outside = Arc::clone(&self.outside);
        let told = |error| failed(outside.told(number, error));
        let (opened, first) = {
            let mut shared = shared.lock().unwrap_or_else(PoisonError::into_inner);
            let opened = match &shared.opened {
                Some(opened) => Arc::clone(opened),
                None => {
                    let opened = Arc::new(self.look(number, &mut shared).map_err(told)?);
                    shared.opened = Some(Arc::clone(&opened));
                    opened
                }
            };
            (opened, shared.first.take_if(|_| part == 0))
        };
        let schema = Arc::clone(&self.scan.schema);
        let batches: Box<dyn Iterator<Item = Result<RecordBatch>> + Send> = match &*opened {
            Opened::Parquet { .. } => Box::new(self.groups(number, range, opened).map_err(told)?),
            Opened::Text(file) => {
                let mut range = range;
                if file.whole {
                    if part > 0 {
                        return Ok(Rows::new(schema, None));
                    }
                    range = 0..self.outside.files[number].size;
                }
                let (start, space) = first.unzip();
                let space = match space {
                    Some(space) => space,
                    None => {
                        let bytes = (range.end - range.start).min(READING_BYTES);
                        self.files.space(bytes as usize)?
                    }
                };
                let chunks = Chunks::new(
                    self.asks(number),
                    Part {
                        start: start.unwrap_or_default(),
                        range: range.clone(),
                        size: self.outside.files[number].size,
                        packed: file.packed,
                        skip: file.skip,
                        skipped_lines: file.skipped_lines,
                    },
                    file.dialect,
                );
                Box::new(TextPart {
                    reader: self,
                    number,
                    part,
                    start: range.start,
                    opened,
                    chunks,
                    ended: false,
                    _space: space,
                })
            }
        };
        Ok(Rows::new(schema, batches))
    }

    /// Asks for bytes of a file, and counts them and the time until they are there.
    fn asks(&self, number: usize) -> Ask {
        let (outside, step) = (Arc::clone(&self.outside), Arc::clone(&self.step));
        Arc::new(move |range| {
            let bytes = range.end - range.start;
            let (coming, step) = (outside.ask(number, range), Arc::clone(&step));
            Box::new(move || {
                let seen = &step.seen;
                let start = nabedra_rt::time::now_std();
                let came = coming();
                let waited = nabedra_rt::time::elapsed(start).as_nanos() as u64;
                seen.waited.fetch_add(waited, Ordering::Relaxed);
                seen.requests.fetch_add(1, Ordering::Relaxed);
                seen.bytes.fetch_add(bytes, Ordering::Relaxed);
                came
            })
        })
    }

    /// What is read first of a file.
    fn first_range(&self, number: usize) -> Range<u64> {
        let size = self.outside.files[number].size;
        match self.outside.spec.format {
            _ if size <= WHOLE_BYTES => 0..size,
            FileFormat::Parquet => size - END_BYTES..size,
            _ => 0..FIRST_BYTES,
        }
    }

    /// Asks for the first bytes of the files after this one, while there is memory for them.
    fn ask_ahead(&self, number: usize) {
        let mut ahead = self.ahead.lock().unwrap_or_else(PoisonError::into_inner);
        let ahead = &mut *ahead;
        ahead.opened += 1;
        let at = ahead.numbers.partition_point(|one| *one <= number);
        ahead.asked = ahead.asked.max(at);
        // A query that ends with its first rows reads one file.
        if ahead.opened < 2 {
            return;
        }
        while ahead.asked < ahead.numbers.len() && ahead.coming.len() < AHEAD {
            let next = ahead.numbers[ahead.asked];
            let range = self.first_range(next);
            let Some(space) = self.files.space_now((range.end - range.start) as usize) else {
                return;
            };
            ahead.coming.insert(next, (self.asks(next)(range), space));
            ahead.asked += 1;
        }
    }

    /// Reads what says how a file is written.
    fn look(&self, number: usize, shared: &mut Shared) -> Result<Opened, ProtocolError> {
        self.step.seen.files.fetch_add(1, Ordering::Relaxed);
        let size = self.outside.files[number].size;
        let coming = {
            let mut ahead = self.ahead.lock().unwrap_or_else(PoisonError::into_inner);
            ahead.coming.remove(&number)
        };
        let range = self.first_range(number);
        let (coming, space) = match coming {
            Some(coming) => coming,
            None => {
                let bytes = (range.end - range.start) as usize;
                let space = self.files.space(bytes).map_err(super::told)?;
                (self.asks(number)(range.clone()), space)
            }
        };
        self.ask_ahead(number);
        let bytes = coming()?;
        let is_whole = range.start == 0 && range.end == size;
        if self.outside.spec.format != FileFormat::Parquet {
            let packed = Packed::of(&bytes)?;
            let (sample, all) = beginning(&bytes, is_whole, packed, SAMPLE_BYTES)?;
            let file = self.text.open(&sample, all, packed)?;
            shared.first = Some((bytes, space));
            return Ok(Opened::Text(file));
        }
        let mut end = bytes.clone();
        let file = loop {
            match Foreign::from_end(&end, size)? {
                Footer::File(file) => break *file,
                Footer::From(from) if from < size - end.len() as u64 => {
                    end = self.asks(number)(from..size)()?;
                }
                Footer::From(_) => return Err(invalid("it is damaged")),
            }
        };
        let fits = self.fits(&file)?;
        let whole = is_whole.then(|| Pieces::whole(bytes));
        Ok(Opened::Parquet {
            _space: whole.is_some().then_some(space),
            file,
            whole,
            fits,
        })
    }

    /// How the columns of a Parquet file fit those that are read.
    fn fits(&self, file: &Foreign) -> Result<Vec<Fit>, ProtocolError> {
        let declared = self.outside.spec.columns.len();
        let each = self.scan.read.iter().zip(&self.scan.columns);
        each.map(|(at, column)| {
            let place = file.place(&column.name).filter(|_| *at < declared);
            let Some(place) = place else {
                if column.nullable {
                    return Ok(Fit {
                        place: None,
                        from: column.ty.clone(),
                    });
                }
                return Err(invalid(format!(
                    "it has no column \"{}\", whose type {} can't be empty",
                    column.name, column.ty
                )));
            };
            let from = file.columns()[place].clone()?.ty;
            if crate::engine::files::wider(&from, &column.ty).as_ref() != Some(&column.ty) {
                return Err(invalid(format!(
                    "column \"{}\" is {from} in it, and not {}",
                    column.name, column.ty
                )));
            }
            Ok(Fit {
                place: Some(place),
                from,
            })
        })
        .collect()
    }

    /// The row groups that start in a part of a file and that can have rows that meet the conditions.
    fn groups(
        self: Arc<Self>,
        number: usize,
        range: Range<u64>,
        opened: Arc<Opened>,
    ) -> Result<GroupsPart, ProtocolError> {
        let Opened::Parquet { file, fits, .. } = &*opened else {
            return Err(internal(&"a text file has no row groups"));
        };
        let known =
            |at: usize| fits[at].place.is_some() && fits[at].from == self.scan.columns[at].ty;
        let skip = Skip::new(&self.scan.all, &self.scan.columns, known);
        let can_have = |group: usize| {
            let Some(skip) = &skip else {
                return true;
            };
            let bounds = skip.columns.iter().map(|at| {
                let ty = data_type(&self.scan.columns[*at].ty);
                let place = fits[*at].place.expect("it has bounds");
                let unknown = || (new_null_array(&ty, 1), new_null_array(&ty, 1));
                file.bounds(group, place).unwrap_or_else(unknown)
            });
            let keep = skip.keep(bounds.collect());
            keep.is_none_or(|keep| keep.count_set_bits() != 0)
        };
        let mut before = 0;
        let mut groups = VecDeque::new();
        for group in 0..file.groups() {
            let rows = file.rows(group) as u64;
            if range.contains(&file.start(group)) && rows > 0 && can_have(group) {
                groups.push_back((group, before));
            }
            before += rows;
        }
        let mut own: Vec<usize> = fits.iter().filter_map(|fit| fit.place).collect();
        own.sort_unstable();
        own.dedup();
        Ok(GroupsPart {
            reader: self,
            number,
            opened,
            own,
            groups,
            coming: None,
            window: None,
            now: None,
            ended: false,
        })
    }

    /// The rows of a batch that aren't bad and meet the conditions, with the columns to give.
    fn give(
        &self,
        columns: Vec<ArrayRef>,
        rows: usize,
        bad: Option<BooleanArray>,
    ) -> Result<Option<RecordBatch>> {
        self.step
            .seen
            .rows_in
            .fetch_add(rows as u64, Ordering::Relaxed);
        let make = |columns, rows, strict: bool| {
            let options = RecordBatchOptions::new().with_row_count(Some(rows));
            let mut read = self.scan.columns.clone();
            if !strict {
                read.iter_mut().for_each(|one| {
                    one.nullable = true;
                    one.ty = relaxed(&one.ty);
                });
            }
            RecordBatch::try_new_with_options(schema(&read), columns, &options)
        };
        let (mut columns, mut rows) = (columns, rows);
        if let Some(good) = bad {
            let batch = super::scan::filter(&make(columns, rows, false)?, &good)?;
            (columns, rows) = (batch.columns().to_vec(), batch.num_rows());
        }
        if rows == 0 {
            return Ok(None);
        }
        for (one, column) in columns.iter_mut().zip(&self.scan.columns) {
            *one = fitted(one, &relaxed(&column.ty), &column.ty).map_err(failed)?;
        }
        let batch = make(columns, rows, true)?;
        met(&self.scan, self.condition.as_ref(), &batch)
    }
}

/// The rows of a text file, or of a part of a large one.
struct TextPart {
    reader: Arc<Reader>,
    number: usize,
    part: usize,
    start: u64,
    opened: Arc<Opened>,
    chunks: Chunks,
    ended: bool,
    _space: FileSpace,
}

impl TextPart {
    fn file(&self) -> &TextFile {
        match &*self.opened {
            Opened::Text(file) => file,
            Opened::Parquet { .. } => unreachable!("a part of a text file"),
        }
    }

    /// The file was divided inside the quotes of a value. From now on it is read in one part.
    fn divided(&self) -> ProtocolError {
        self.reader.outside.read_whole(self.number);
        ProtocolError::new(
            ErrorCode::StorageUnavailable,
            format!(
                "{} has line breaks in its values, which was noticed late. Run the query again",
                self.reader.outside.name(self.number)
            ),
            Outcome::NotApplied,
        )
    }

    fn give(&mut self) -> Result<Option<RecordBatch>, Error> {
        let reader = Arc::clone(&self.reader);
        let outside = &reader.outside;
        let told = |error| failed(outside.told(self.number, error));
        loop {
            reader.stop.check()?;
            let chunk = match self.chunks.next() {
                Ok(Some(chunk)) => chunk,
                Ok(None) => {
                    outside.ended(self.number, self.part, self.chunks.lines());
                    return Ok(None);
                }
                Err(Some(error)) => return Err(told(error)),
                Err(None) => return Err(failed(self.divided())),
            };
            let mut found = reader.text.rows(self.file(), &chunk).map_err(told)?;
            let rows = found.rows;
            let mut good = None;
            let mut texts = None;
            if !found.bad.is_empty() {
                let bad = std::mem::take(&mut found.bad);
                let line = |row| chunk.lines + found.line(&chunk, row);
                let mut is_good = vec![true; rows];
                bad.iter().for_each(|(row, _)| is_good[*row] = false);
                let is_good = BooleanArray::from(is_good);
                match outside.spec.bad_rows {
                    BadRows::Stop => {
                        let (row, problem) = &bad[0];
                        let mut before = 0;
                        if self.part > 0 {
                            let asks = reader.asks(self.number);
                            let size = outside.files[self.number].size;
                            let dialect = self.file().dialect;
                            before = lines_before(asks, size, self.start, dialect)
                                .map_err(told)?
                                .ok_or_else(|| failed(self.divided()))?;
                        }
                        return Err(failed(invalid(format!(
                            "{}, line {}: {problem}. With bad_rows=\"skip\" such rows are left out, and \
                             with bad_rows=\"keep\" they come with their text",
                            outside.name(self.number),
                            before + line(*row),
                        ))));
                    }
                    BadRows::Skip => {
                        outside.skip(
                            bad.into_iter()
                                .take(rows)
                                .map(|(row, problem)| Bad {
                                    file: self.number,
                                    part: self.part,
                                    line: line(row),
                                    problem,
                                })
                                .collect(),
                        );
                        good = Some(is_good);
                    }
                    BadRows::Keep => {
                        let name = outside.name(self.number);
                        let mut of = vec![None; rows];
                        for (row, _) in &bad {
                            let text = found.text(&chunk, *row);
                            of[*row] = Some(format!("{name}:{}: {text}", line(*row)));
                        }
                        texts = Some(Arc::new(StringArray::from(of)) as ArrayRef);
                        let is_bad = arrow_select::nullif::nullif;
                        let bad = BooleanArray::new(!is_good.values(), None);
                        for one in found.columns.iter_mut().flatten() {
                            *one = is_bad(one, &bad).map_err(Error::from)?;
                        }
                    }
                }
            }
            let columns = reader
                .scan
                .read
                .iter()
                .map(|at| match found.columns.get(*at) {
                    Some(one) => one.clone().expect("it is wanted"),
                    None => {
                        let none = || new_null_array(&DataType::Utf8, rows);
                        texts.clone().unwrap_or_else(none)
                    }
                });
            if let Some(batch) = reader.give(columns.collect(), rows, good)? {
                return Ok(Some(batch));
            }
        }
    }
}

impl Iterator for TextPart {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.ended {
            return None;
        }
        let next = self.give();
        self.ended = !matches!(next, Ok(Some(_)));
        next.transpose()
    }
}

/// Row groups whose bytes are asked for together.
struct Window {
    groups: VecDeque<(usize, u64)>,
    source: Source,
    space: Arc<FileSpace>,
}

/// Some row groups of a Parquet file.
struct GroupsPart {
    reader: Arc<Reader>,
    number: usize,
    opened: Arc<Opened>,
    /// The columns of the file to read, in order.
    own: Vec<usize>,
    /// Groups that nobody asked for yet, with the number of rows before each.
    groups: VecDeque<(usize, u64)>,
    coming: Option<(Window, Vec<(u64, Wait)>)>,
    window: Option<Window>,
    now: Option<Group>,
    ended: bool,
}

struct Group {
    rows: Counted,
    /// Rows of the file before the next one.
    before: u64,
    _space: Option<Arc<FileSpace>>,
}

/// The rows of a group, or only how many they are when no column is needed.
enum Counted {
    Rows(Box<GroupRows>),
    Number(usize),
}

impl GroupsPart {
    fn file(&self) -> (&Foreign, Option<&Pieces>, &[Fit]) {
        match &*self.opened {
            Opened::Parquet {
                file, whole, fits, ..
            } => (file, whole.as_ref(), fits),
            Opened::Text(_) => unreachable!("a part of a Parquet file"),
        }
    }

    /// Asks for the next groups that fit together in memory. With `wait`, for one at least.
    fn ask(&mut self, wait: bool) -> Result<(), ProtocolError> {
        let size = self.reader.outside.files[self.number].size;
        let most = self.reader.files.at_once().min(GROUPS_BYTES);
        let mut ranges = Vec::new();
        let mut count = 0;
        let mut bytes = 0;
        for (group, _) in &self.groups {
            let (own, _) = self.file().0.ranges(*group, &self.own, size)?;
            let more: u64 = own.iter().map(|range| range.end - range.start).sum();
            if count > 0 && bytes + more > most {
                break;
            }
            ranges.extend(own);
            bytes += more;
            count += 1;
        }
        if count == 0 {
            return Ok(());
        }
        let too_large = bytes > most;
        let ranges = if too_large {
            Vec::new()
        } else {
            requests(ranges, 1, size)
        };
        let bytes = match too_large {
            true => most,
            false => ranges.iter().map(|range| range.end - range.start).sum(),
        };
        let space = if wait {
            self.reader
                .files
                .space(bytes as usize)
                .map_err(super::told)?
        } else {
            match self.reader.files.space_now(bytes as usize) {
                Some(space) => space,
                None => return Ok(()),
            }
        };
        let asks = self.reader.asks(self.number);
        let waits = ranges
            .into_iter()
            .map(|range| (range.start, asks(range)))
            .collect();
        let fetch: Fetch = Arc::new(move |range| asks(range)().map_err(io::Error::other));
        let source = Source {
            pieces: Pieces::of(size),
            // Each column goes on by itself, with a part of the memory.
            fetch: too_large.then(|| (fetch, (most / self.own.len().max(1) as u64).max(64 << 10))),
        };
        let groups = self.groups.drain(..count).collect();
        let window = Window {
            groups,
            source,
            space: Arc::new(space),
        };
        self.coming = Some((window, waits));
        Ok(())
    }

    fn next_group(&mut self) -> Result<Option<Group>, ProtocolError> {
        if self.own.is_empty() || self.file().1.is_some() {
            let Some((group, before)) = self.groups.pop_front() else {
                return Ok(None);
            };
            let (file, whole, _) = self.file();
            let rows = match whole {
                Some(pieces) if !self.own.is_empty() => {
                    file.ranges(group, &self.own, pieces.length())?;
                    let source = Source {
                        pieces: pieces.clone(),
                        fetch: None,
                    };
                    Counted::Rows(Box::new(file.read(group, &self.own, &source, BATCH_ROWS)?))
                }
                _ => Counted::Number(file.rows(group)),
            };
            return Ok(Some(Group {
                rows,
                before,
                _space: None,
            }));
        }
        loop {
            if let Some(window) = &mut self.window
                && let Some((group, before)) = window.groups.pop_front()
            {
                let (source, space) = (window.source.clone(), Arc::clone(&window.space));
                let rows = self.file().0.read(group, &self.own, &source, BATCH_ROWS)?;
                return Ok(Some(Group {
                    rows: Counted::Rows(Box::new(rows)),
                    before,
                    _space: Some(space),
                }));
            }
            // Its memory is free before more is asked for.
            self.window = None;
            if self.coming.is_none() {
                self.ask(true)?;
            }
            let Some((mut window, waits)) = self.coming.take() else {
                return Ok(None);
            };
            for (start, wait) in waits {
                window.source.pieces.add(start, wait()?);
            }
            self.window = Some(window);
            self.ask(false)?;
        }
    }

    fn give(&mut self) -> Result<Option<RecordBatch>> {
        let reader = Arc::clone(&self.reader);
        let number = self.number;
        let told = |error| failed(reader.outside.told(number, error));
        loop {
            reader.stop.check()?;
            let Some(group) = &mut self.now else {
                match self.next_group().map_err(told)? {
                    Some(group) => self.now = Some(group),
                    None => return Ok(None),
                }
                continue;
            };
            let batch = match &mut group.rows {
                Counted::Number(0) => None,
                Counted::Number(left) => {
                    let rows = (*left).min(BATCH_ROWS);
                    *left -= rows;
                    Some((Vec::new(), rows))
                }
                Counted::Rows(rows) => {
                    let batch = rows.next().transpose().map_err(told)?;
                    batch.map(|batch| (batch.columns().to_vec(), batch.num_rows()))
                }
            };
            let Some((own, rows)) = batch else {
                self.now = None;
                continue;
            };
            let before = group.before;
            group.before += rows as u64;
            let mut columns = Vec::new();
            let mut bad: Vec<(usize, &Column)> = Vec::new();
            for (fit, column) in self.file().2.iter().zip(&reader.scan.columns) {
                let values = match fit.place {
                    Some(place) => {
                        let at = self.own.partition_point(|one| *one < place);
                        let own = Arc::clone(&own[at]);
                        fitted(&own, &fit.from, &relaxed(&column.ty)).map_err(told)?
                    }
                    None => new_null_array(&data_type(&relaxed(&column.ty)), rows),
                };
                if !column.nullable && values.null_count() != 0 {
                    let empty = (0..rows).filter(|row| values.is_null(*row));
                    bad.extend(empty.map(|row| (row, column)));
                }
                columns.push(values);
            }
            let mut good = None;
            if !bad.is_empty() {
                bad.sort_by_key(|(row, _)| *row);
                bad.dedup_by_key(|(row, _)| *row);
                let problem = |column: &Column| {
                    format!(
                        "column \"{}\" is empty, and its type is {}",
                        column.name, column.ty
                    )
                };
                if reader.outside.spec.bad_rows == BadRows::Stop {
                    let (row, column) = bad[0];
                    let place = before + row as u64 + 1;
                    return Err(told(invalid(format!("row {place}: {}", problem(column)))));
                }
                let mut is_good = vec![true; rows];
                bad.iter().for_each(|(row, _)| is_good[*row] = false);
                good = Some(BooleanArray::from(is_good));
                let bad = bad.into_iter().map(|(row, column)| Bad {
                    file: number,
                    part: 0,
                    line: before + row as u64 + 1,
                    problem: problem(column),
                });
                reader.outside.skip(bad.collect());
            }
            if let Some(batch) = reader.give(columns, rows, good)? {
                return Ok(Some(batch));
            }
        }
    }
}

impl Iterator for GroupsPart {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.ended {
            return None;
        }
        let next = self.give();
        self.ended = !matches!(next, Ok(Some(_)));
        next.transpose()
    }
}

/// The values of a file in the type of the column, which has all of them.
fn fitted(
    values: &ArrayRef,
    from: &ColumnType,
    to: &ColumnType,
) -> Result<ArrayRef, ProtocolError> {
    if from == to {
        return Ok(Arc::clone(values));
    }
    let wrong = |error: arrow_schema::ArrowError| internal(&error);
    Ok(match (from, to) {
        (ColumnType::List(from), ColumnType::List(to_item)) => {
            let DataType::List(field) = data_type(to) else {
                return Err(unreadable());
            };
            let list = values.as_list::<i32>();
            let items = fitted(list.values(), &from.ty, &to_item.ty)?;
            let made =
                ListArray::try_new(field, list.offsets().clone(), items, list.nulls().cloned());
            Arc::new(made.map_err(wrong)?)
        }
        (ColumnType::Record(from), ColumnType::Record(to_fields)) => {
            let DataType::Struct(fields) = data_type(to) else {
                return Err(unreadable());
            };
            let record = values.as_struct();
            let columns = to_fields.iter().map(|(name, one)| {
                match from.iter().position(|(other, _)| other == name) {
                    Some(at) => fitted(record.column(at), &from[at].1.ty, &one.ty),
                    None => Ok(new_null_array(&data_type(&one.ty), record.len())),
                }
            });
            let columns = columns.collect::<Result<Vec<_>, _>>()?;
            let made = StructArray::try_new(fields, columns, record.nulls().cloned());
            Arc::new(made.map_err(wrong)?)
        }
        _ => {
            let own = Column {
                name: "value".into(),
                ty: from.clone(),
                nullable: true,
            };
            let schema = schema(std::slice::from_ref(&own));
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(values)])
                .map_err(wrong)?;
            engine(&cast(column(0, &own), to))
                .bind(&schema)
                .and_then(|bound| bound.evaluate(&batch))
                .map_err(|error| internal(&error))?
        }
    })
}
