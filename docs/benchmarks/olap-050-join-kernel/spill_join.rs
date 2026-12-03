//! Standalone fixed-width sort-merge experiment. Compile with rustc -O.
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::env;
use std::fs::{self, File};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

const RUN_ROWS: usize = 32_768;
const FAN_IN: usize = 8;
const BUFFER_BYTES: usize = 8_192;
const PAGE_ROWS: usize = 257;
const RECORD_BYTES: usize = 24;
const WORKSPACE_BYTES: usize = 1024 * 1024;
const NULL_CENTS: i64 = i64::MIN;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    key: i64,
    id: u64,
    cents: i64,
}

fn write_row(output: &mut impl Write, row: Row) -> io::Result<()> {
    let mut bytes = [0; RECORD_BYTES];
    bytes[..8].copy_from_slice(&row.key.to_le_bytes());
    bytes[8..16].copy_from_slice(&row.id.to_le_bytes());
    bytes[16..].copy_from_slice(&row.cents.to_le_bytes());
    output.write_all(&bytes)
}

fn read_row(input: &mut impl Read) -> io::Result<Option<Row>> {
    let mut bytes = [0; RECORD_BYTES];
    if input.read(&mut bytes[..1])? == 0 {
        return Ok(None);
    }
    input.read_exact(&mut bytes[1..])?;
    Ok(Some(Row {
        key: i64::from_le_bytes(bytes[..8].try_into().unwrap()),
        id: u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
        cents: i64::from_le_bytes(bytes[16..].try_into().unwrap()),
    }))
}

fn reader(path: &Path) -> io::Result<BufReader<File>> {
    Ok(BufReader::with_capacity(BUFFER_BYTES, File::open(path)?))
}

struct Scratch {
    directory: PathBuf,
    files_created: u64,
    live_bytes: u64,
    peak_bytes: u64,
    written_bytes: u64,
}

impl Scratch {
    fn create(&mut self) -> io::Result<(PathBuf, BufWriter<File>)> {
        self.files_created += 1;
        let path = self.directory.join(self.files_created.to_string());
        let file = File::options().write(true).create_new(true).open(&path)?;
        Ok((path, BufWriter::with_capacity(BUFFER_BYTES, file)))
    }

    fn seal(&mut self, writer: BufWriter<File>) -> io::Result<()> {
        let file = writer.into_inner()?;
        let bytes = file.metadata()?.len();
        self.written_bytes += bytes;
        self.live_bytes += bytes;
        self.peak_bytes = self.peak_bytes.max(self.live_bytes);
        Ok(())
    }

    fn remove(&mut self, path: &Path) -> io::Result<()> {
        self.live_bytes -= fs::metadata(path)?.len();
        fs::remove_file(path)
    }
}

fn merge_runs(inputs: &[PathBuf], scratch: &mut Scratch) -> io::Result<PathBuf> {
    let mut readers: Vec<_> = inputs
        .iter()
        .map(|path| reader(path))
        .collect::<io::Result<_>>()?;
    let mut frontier = BinaryHeap::with_capacity(readers.len());
    for (index, input) in readers.iter_mut().enumerate() {
        if let Some(row) = read_row(input)? {
            frontier.push(Reverse((row, index)));
        }
    }
    let (path, mut output) = scratch.create()?;
    while let Some(Reverse((row, index))) = frontier.pop() {
        write_row(&mut output, row)?;
        if let Some(row) = read_row(&mut readers[index])? {
            frontier.push(Reverse((row, index)));
        }
    }
    scratch.seal(output)?;
    drop(readers);
    for input in inputs {
        scratch.remove(input)?;
    }
    Ok(path)
}

/// Keep only a fixed-size chunk and one partial merge tier per logarithmic level.
/// A level merges immediately at FAN_IN runs.
fn insert_run(
    levels: &mut Vec<Vec<PathBuf>>,
    path: PathBuf,
    scratch: &mut Scratch,
) -> io::Result<()> {
    let mut path = path;
    for level in 0.. {
        if level == levels.len() {
            levels.push(Vec::with_capacity(FAN_IN));
        }
        levels[level].push(path);
        if levels[level].len() < FAN_IN {
            return Ok(());
        }
        path = merge_runs(&levels[level], scratch)?;
        levels[level].clear();
    }
    unreachable!()
}

fn external_sort(input: impl Iterator<Item = Row>, scratch: &mut Scratch) -> io::Result<PathBuf> {
    let mut input = input;
    let mut rows = Vec::with_capacity(RUN_ROWS);
    let mut levels = Vec::new();
    loop {
        rows.extend(input.by_ref().take(RUN_ROWS));
        if rows.is_empty() {
            break;
        }
        rows.sort_unstable();
        let (path, mut output) = scratch.create()?;
        for &row in &rows {
            write_row(&mut output, row)?;
        }
        scratch.seal(output)?;
        rows.clear();
        insert_run(&mut levels, path, scratch)?;
    }
    drop(rows);

    let mut remainder = None;
    for mut level in levels {
        if let Some(path) = remainder.take() {
            level.push(path);
        }
        remainder = match level.len() {
            0 => None,
            1 => level.pop(),
            _ => Some(merge_runs(&level, scratch)?),
        };
    }
    remainder.ok_or_else(|| io::Error::other("expected a nonempty fixture"))
}

struct Group {
    key: i64,
    start: u64,
    length: u64,
    nonnull: u64,
    cents: i128,
}

struct Groups {
    input: BufReader<File>,
    next: Option<Row>,
    position: u64,
}

impl Groups {
    fn open(path: &Path) -> io::Result<Self> {
        let mut input = reader(path)?;
        let next = read_row(&mut input)?;
        Ok(Self {
            input,
            next,
            position: 0,
        })
    }

    fn next_group(&mut self) -> io::Result<Option<Group>> {
        let Some(row) = self.next else {
            return Ok(None);
        };
        let mut group = Group {
            key: row.key,
            start: self.position,
            length: 0,
            nonnull: 0,
            cents: 0,
        };
        while let Some(row) = self.next.filter(|row| row.key == group.key) {
            self.position += 1;
            group.length += 1;
            if row.cents != NULL_CENTS {
                group.nonnull += 1;
                group.cents += i128::from(row.cents);
            }
            self.next = read_row(&mut self.input)?;
        }
        Ok(Some(group))
    }
}

const LEFT_ROWS: u64 = 1_050_001;
const RIGHT_ROWS: u64 = 1_100_003;
const SKEW_LEFT: u64 = 3;
const SKEW_RIGHT: u64 = 1_000_003;

fn cents(id: u64) -> i64 {
    if id % 17 == 0 {
        NULL_CENTS
    } else {
        (id % 101) as i64 - 47
    }
}

fn fixture(rows: u64, grouped: bool, is_left: bool) -> impl Iterator<Item = Row> {
    let missing_key = if is_left { 42 } else { 43 };
    (0..rows).rev().map(move |id| Row {
        key: match (grouped, id) {
            (true, _) => (id / 2) as i64,
            (false, 0) => missing_key,
            (false, _) => 7,
        },
        id,
        cents: if is_left { cents(id) } else { NULL_CENTS },
    })
}

fn grouped_join(left: &Path, right: &Path) -> io::Result<(u64, i128)> {
    let mut left = Groups::open(left)?;
    let mut right = Groups::open(right)?;
    let (mut l, mut r) = (left.next_group()?, right.next_group()?);
    let mut matches = 0;
    let mut nonnull = 0;
    let mut total = 0;
    while let (Some(a), Some(b)) = (&l, &r) {
        if a.key <= b.key {
            if a.key == b.key {
                matches += a.length * b.length;
                nonnull += a.nonnull * b.length;
                total += a.cents * i128::from(b.length);
            }
            l = left.next_group()?;
        } else {
            r = right.next_group()?;
        }
    }
    assert!(matches > 0 && nonnull > 0);
    Ok((matches, total))
}

#[derive(Clone, Copy)]
struct Cursor {
    left: u64,
    right: u64,
}

fn positioned(input: &mut BufReader<File>, record: u64) -> io::Result<Row> {
    input.seek(SeekFrom::Start(record * RECORD_BYTES as u64))?;
    read_row(input)?.ok_or_else(|| io::Error::other("missing row in spill span"))
}

fn page(
    left: &mut BufReader<File>,
    right: &mut BufReader<File>,
    l: &Group,
    r: &Group,
    mut next: Cursor,
    output: &mut Vec<(u64, u64)>,
) -> io::Result<Cursor> {
    output.clear();
    while output.len() < PAGE_ROWS && next.left < l.length {
        let row = positioned(left, l.start + next.left)?;
        let inner = r.start + next.right;
        right.seek(SeekFrom::Start(inner * RECORD_BYTES as u64))?;
        while output.len() < PAGE_ROWS && next.right < r.length {
            let matched = read_row(right)?.ok_or_else(|| io::Error::other("missing probe row"))?;
            output.push((row.id, matched.id));
            next.right += 1;
        }
        if next.right == r.length {
            next.left += 1;
            next.right = 0;
        }
    }
    Ok(next)
}

fn skew_join(left: &Path, right: &Path) -> io::Result<(u64, u64, u64, u128)> {
    let l = Groups::open(left)?.next_group()?.unwrap();
    let r = Groups::open(right)?.next_group()?.unwrap();
    assert_eq!((l.key, r.key), (7, 7));
    let mut left = reader(left)?;
    let mut right = reader(right)?;
    let mut cursor = Cursor { left: 0, right: 0 };
    let mut output = Vec::with_capacity(PAGE_ROWS);
    let mut replay = Vec::with_capacity(PAGE_ROWS);
    let (mut pages, mut mid_key, mut count) = (0, 0, 0);
    let mut digest = 0u128;
    loop {
        let next = page(&mut left, &mut right, &l, &r, cursor, &mut output)?;
        if output.is_empty() {
            break;
        }
        pages += 1;
        if next.right > 0 {
            mid_key += 1;
        }
        if pages == 2 || pages % 500 == 0 {
            let retried = page(&mut left, &mut right, &l, &r, cursor, &mut replay)?;
            assert_eq!(output, replay, "repeat demand changed its page");
            assert_eq!((next.left, next.right), (retried.left, retried.right));
        }
        for &(l, r) in &output {
            assert_eq!(
                (l, r),
                (1 + count / (SKEW_RIGHT - 1), 1 + count % (SKEW_RIGHT - 1))
            );
            count += 1;
            digest += u128::from(count) * (131 * u128::from(l) + 17 * u128::from(r));
        }
        cursor = next;
    }
    assert_eq!(count, (SKEW_LEFT - 1) * (SKEW_RIGHT - 1));
    assert!(mid_key > 0);
    Ok((count, pages, mid_key, digest))
}

fn main() -> io::Result<()> {
    let Some(mode) = env::args().nth(1) else {
        return Err(io::Error::other(
            "usage: spill_join grouped|skew EMPTY_SCRATCH_DIRECTORY",
        ));
    };
    let directory = PathBuf::from(
        env::args_os()
            .nth(2)
            .ok_or_else(|| io::Error::other("missing scratch directory"))?,
    );
    assert!(
        directory.read_dir()?.next().is_none(),
        "scratch must be empty"
    );
    let grouped = match mode.as_str() {
        "grouped" => true,
        "skew" => false,
        _ => return Err(io::Error::other("mode must be grouped or skew")),
    };
    // The sort chunk coexists with one merge, but consumed heap buckets do not
    // retain rows beyond the single frontier entry per run.
    const {
        assert!(
            RUN_ROWS * size_of::<Row>()
                + (FAN_IN + 1) * BUFFER_BYTES
                + FAN_IN * size_of::<(Row, usize)>()
                < WORKSPACE_BYTES
        );
    }
    let mut scratch = Scratch {
        directory,
        files_created: 0,
        live_bytes: 0,
        peak_bytes: 0,
        written_bytes: 0,
    };
    let (left_rows, right_rows) = if grouped {
        (LEFT_ROWS, RIGHT_ROWS)
    } else {
        (SKEW_LEFT, SKEW_RIGHT)
    };
    let started = Instant::now();
    let left = external_sort(fixture(left_rows, grouped, true), &mut scratch)?;
    let right = external_sort(fixture(right_rows, grouped, false), &mut scratch)?;
    let sorted = started.elapsed();
    let result = if grouped {
        let (matches, total) = grouped_join(&left, &right)?;
        // Every left physical row has exactly two matching right physical IDs.
        // This fixture-derived oracle is independent of sorting and grouped folding.
        assert_eq!(matches, 2 * LEFT_ROWS);
        let expected: i128 = (0..LEFT_ROWS)
            .filter(|id| id % 17 != 0)
            .map(|id| 2 * i128::from((id % 101) as i64 - 47))
            .sum();
        assert_eq!(total, expected);
        format!(r#""matches":{matches},"groups":1,"sum_cents":{total}"#)
    } else {
        let (matches, pages, mid_key, digest) = skew_join(&left, &right)?;
        format!(
            r#""matches":{matches},"pages":{pages},"mid_key_pages":{mid_key},"digest":"{digest}""#
        )
    };
    let elapsed = started.elapsed();
    scratch.remove(&left)?;
    scratch.remove(&right)?;
    assert_eq!(scratch.live_bytes, 0);
    println!(
        r#"{{"mode":"{mode}","left_rows":{left_rows},"right_rows":{right_rows},"workspace_budget_bytes":{WORKSPACE_BYTES},"run_rows":{RUN_ROWS},"fan_in":{FAN_IN},"page_rows":{PAGE_ROWS},"sort_seconds":{:.6},"wall_seconds":{:.6},"spill_bytes_written":{},"peak_live_spill_bytes":{},"runs_written":{},{} }}"#,
        sorted.as_secs_f64(),
        elapsed.as_secs_f64(),
        scratch.written_bytes,
        scratch.peak_bytes,
        scratch.files_created,
        result,
    );
    Ok(())
}
