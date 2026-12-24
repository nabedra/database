//! Runs operators over Parquet files, so that `scripts/testing/columnar_operators.py` can compare
//! them with DuckDB and time them.
//!
//! `operators <file>` runs one operator for each line, such as
//! `total in=t.parquet out=r.parquet keys=0 do=sum:3;count_rows memory=100000 parts=3`, and prints
//! a line for each: `ok <digest of the result> <rows> <bytes written to disk> <seconds>` or
//! `error <message>`. With `repeat=3` the seconds are the median of three runs over rows that are
//! already in memory.
#![allow(clippy::disallowed_methods)] // It measures real time, and nothing simulates it.

use std::collections::HashMap;
use std::error::Error;
use std::fs::File;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, ListArray, RecordBatch, StructArray, UInt32Array,
};
use arrow_schema::{DataType, Schema, SchemaRef};
use arrow_select::take::take;
use nabedra_columnar::Resource;
use nabedra_columnar::operators::{
    By, Condition, Disk, Function, How, Join, Last, Memory, Over, Rows, Space, Total, Window,
    WindowFunction, distinct, divide, explode, limit, limit_per, sort, union,
};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

type Outcome<T> = Result<T, Box<dyn Error>>;

/// What operators have without asking whether it is much.
const NEEDED: usize = 128 << 20;

/// Grants bytes up to a limit, and none with a limit of 0. What can't go to the disk has some more.
struct Budget {
    limit: usize,
    used: AtomicUsize,
}

impl Memory for Budget {
    fn grow(&self, bytes: usize) -> bool {
        let used = self.used.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if used > self.limit {
            self.used.fetch_sub(bytes, Ordering::Relaxed);
        }
        used <= self.limit
    }

    fn need(&self, bytes: usize) -> nabedra_columnar::Result<()> {
        let had = self.limit.saturating_add(NEEDED);
        let used = self.used.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if used > had {
            self.used.fetch_sub(bytes, Ordering::Relaxed);
            return Err(nabedra_columnar::Error::Resources {
                what: Resource::Memory,
                needed: used as u64,
                had: had as u64,
            });
        }
        Ok(())
    }

    fn shrink(&self, bytes: usize) {
        self.used.fetch_sub(bytes, Ordering::Relaxed);
    }
}

struct Line<'a>(HashMap<&'a str, &'a str>);

impl<'a> Line<'a> {
    fn text(&self, name: &str) -> Option<&'a str> {
        self.0.get(name).copied().filter(|value| !value.is_empty())
    }

    fn number(&self, name: &str) -> Outcome<Option<usize>> {
        Ok(self.text(name).map(str::parse).transpose()?)
    }

    fn numbers(&self, name: &str) -> Outcome<Vec<usize>> {
        numbers(self.text(name).unwrap_or(""))
    }

    /// `3a` is column 3 ascending, `3d` descending, and `3df` descending with empty values first.
    fn order(&self, name: &str) -> Outcome<Vec<By>> {
        let mut out = Vec::new();
        for part in self
            .text(name)
            .unwrap_or("")
            .split(',')
            .filter(|part| !part.is_empty())
        {
            let end = part.find(['a', 'd']).ok_or("an order without a or d")?;
            let column = part[..end].parse()?;
            let mut by = if part[end..].starts_with('d') {
                By::desc(column)
            } else {
                By::asc(column)
            };
            by.nulls_first = part.ends_with('f');
            out.push(by);
        }
        Ok(out)
    }
}

fn numbers(text: &str) -> Outcome<Vec<usize>> {
    text.split(',')
        .filter(|part| !part.is_empty())
        .map(|part| Ok(part.parse()?))
        .collect()
}

fn function(text: &str) -> Outcome<Function> {
    let (name, rest) = text.split_once(':').unwrap_or((text, ""));
    let mut parts = rest.split('@');
    let columns = numbers(parts.next().unwrap_or(""))?;
    let options = parts.map(str::parse).collect::<Result<Vec<f64>, _>>()?;
    let at = |place: usize| {
        columns
            .get(place)
            .copied()
            .ok_or(format!("{text} needs a column"))
    };
    Ok(match name {
        "count_rows" => Function::CountRows,
        "count" => Function::Count(at(0)?),
        "count_distinct" => Function::CountDistinct {
            error: options.first().copied(),
            columns,
        },
        "sum" => Function::Sum(at(0)?),
        "avg" => Function::Avg(at(0)?),
        "min" => Function::Min(at(0)?),
        "max" => Function::Max(at(0)?),
        "percentile" => Function::Percentile {
            column: at(0)?,
            at: options[0],
            error: options.get(1).copied(),
        },
        "stddev" => Function::Stddev(at(0)?),
        "variance" => Function::Variance(at(0)?),
        "correlation" => Function::Correlation(at(0)?, at(1)?),
        "any" => Function::Any(at(0)?),
        "all" => Function::All(at(0)?),
        "min_by" => Function::MinBy {
            value: at(0)?,
            by: at(1)?,
        },
        "max_by" => Function::MaxBy {
            value: at(0)?,
            by: at(1)?,
        },
        "to_list" => Function::ToList(at(0)?),
        other => return Err(format!("no function {other}").into()),
    })
}

/// `total.sum:3|rows=7`, `rank` or `previous:3,1,4`. A frame is `|rows.7` or `|seconds.60`.
fn over(place: usize, text: &str) -> Outcome<Over> {
    let (text, last) = text.split_once('|').unwrap_or((text, ""));
    let last = match last.split_once('.') {
        Some(("rows", rows)) => Some(Last::Rows(rows.parse()?)),
        Some(("seconds", seconds)) => Some(Last::Seconds(seconds.parse()?)),
        _ => None,
    };
    let (name, rest) = text.split_once(':').unwrap_or((text, ""));
    let function = if let Some(total) = text.strip_prefix("total.") {
        WindowFunction::Total(function(total)?)
    } else {
        let columns = numbers(rest)?;
        match name {
            "row_number" => WindowFunction::RowNumber,
            "rank" => WindowFunction::Rank,
            "dense_rank" => WindowFunction::DenseRank,
            "buckets" => WindowFunction::Buckets(columns[0]),
            "previous" => WindowFunction::Previous {
                column: columns[0],
                rows: columns[1],
                default: columns.get(2).copied(),
            },
            "next" => WindowFunction::Next {
                column: columns[0],
                rows: columns[1],
                default: columns.get(2).copied(),
            },
            "first" => WindowFunction::First(columns[0]),
            "last" => WindowFunction::Last(columns[0]),
            other => return Err(format!("no window function {other}").into()),
        }
    };
    Ok(Over {
        name: format!("f{place}"),
        function,
        last,
    })
}

#[derive(Clone)]
struct Table {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

impl Table {
    fn read(path: &str, batch: usize) -> Outcome<Self> {
        let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?;
        // The metadata names the writer, and is not part of the rows.
        let schema = Arc::new(Schema::new(builder.schema().fields().clone()));
        let batches = builder
            .with_batch_size(batch)
            .build()?
            .map(|batch| {
                Ok(RecordBatch::try_new(
                    Arc::clone(&schema),
                    batch?.columns().to_vec(),
                )?)
            })
            .collect::<Outcome<Vec<_>>>()?;
        Ok(Self { schema, batches })
    }

    fn rows(&self) -> Rows {
        Rows::new(
            Arc::clone(&self.schema),
            self.batches.clone().into_iter().map(Ok),
        )
    }

    /// Every `parts`th batch, starting at `part`.
    fn part(&self, part: usize, parts: usize) -> Rows {
        let batches = self
            .batches
            .clone()
            .into_iter()
            .skip(part)
            .step_by(parts)
            .map(Ok);
        Rows::new(Arc::clone(&self.schema), batches)
    }

    /// The rows of each part of the keys.
    fn divided(&self, keys: &[usize], parts: usize) -> Outcome<Vec<Rows>> {
        let mut divided: Vec<Vec<_>> = (0..parts).map(|_| Vec::new()).collect();
        for batch in &self.batches {
            for (part, rows) in divided.iter_mut().zip(divide(batch, keys, parts)?) {
                part.push(Ok(rows));
            }
        }
        let rows = |part: Vec<_>| Rows::new(Arc::clone(&self.schema), part);
        Ok(divided.into_iter().map(rows).collect())
    }
}

/// The rows of one part after another.
fn all(mut parts: impl Iterator<Item = Outcome<Rows>>) -> Outcome<Rows> {
    let first = parts.next().ok_or("no parts")??;
    parts.try_fold(first, |before, part| Ok(union(before, part?)?))
}

/// `less:3,7`: the pair matches when column 3 is less than column 7. Both are 64-bit integers.
fn condition(text: &str) -> Outcome<Condition> {
    let columns = numbers(text.strip_prefix("less:").ok_or("no such condition")?)?;
    let (a, b) = (columns[0], columns[1]);
    Ok(Arc::new(move |pairs: &RecordBatch| {
        let (a, b) = (pairs.column(a), pairs.column(b));
        let (a, b) = (a.as_primitive::<Int64Type>(), b.as_primitive::<Int64Type>());
        Ok(a.iter()
            .zip(b)
            .map(|(a, b)| Some(a? < b?))
            .collect::<BooleanArray>())
    }))
}

fn total(line: &Line<'_>, table: &Table, space: &Space) -> Outcome<Rows> {
    let functions = line
        .text("do")
        .unwrap_or("")
        .split(';')
        .filter(|text| !text.is_empty());
    let functions = functions
        .enumerate()
        .map(|(place, text)| Ok((format!("f{place}"), function(text)?)))
        .collect::<Outcome<Vec<_>>>()?;
    let total = Total {
        keys: line.numbers("keys")?,
        functions,
    };
    let input = Arc::clone(&table.schema);
    if let Some(parts) = line.number("divide")? {
        // One total for each part of the keys, as the caller does to use several threads.
        let runs = table.divided(&total.keys, parts)?.into_iter();
        return all(runs.map(|rows| Ok(total.run(rows, space)?)));
    }
    let Some(parts) = line.number("parts")? else {
        return Ok(total.run(table.rows(), space)?);
    };
    let mut states: Option<Rows> = None;
    for part in 0..parts {
        let mut state = total.partial(table.part(part, parts), space)?;
        if part % 2 == 1 {
            state = total.merge(&input, state, space)?;
        }
        states = Some(match states {
            // The last part first, because the order of the states must not matter.
            Some(before) => union(state, before)?,
            None => state,
        });
    }
    Ok(total.finish(&input, states.ok_or("no parts")?, space)?)
}

fn start(what: &str, line: &Line<'_>, tables: &[Table], space: &Space) -> Outcome<Rows> {
    let rows = tables[0].rows();
    Ok(match what {
        "total" => total(line, &tables[0], space)?,
        "sort" => {
            let rows = sort(rows, &line.order("by")?, line.number("limit")?, space)?;
            match line.number("skip")? {
                Some(skip) => limit(rows, usize::MAX, skip),
                None => rows,
            }
        }
        "limit_per" => {
            let sorted = sort(rows, &line.order("by")?, None, space)?;
            let (rows, skip) = (
                line.number("rows")?.unwrap_or(1),
                line.number("skip")?.unwrap_or(0),
            );
            limit_per(sorted, &line.numbers("per")?, rows, skip, space)?
        }
        "distinct" => distinct(rows, space)?,
        "union" => union(rows, tables[1].rows())?,
        "explode" => explode(rows, line.number("column")?.unwrap_or(0))?,
        "window" => {
            let functions = line.text("do").unwrap_or("").split(';').enumerate();
            let functions = functions
                .map(|(at, text)| over(at, text))
                .collect::<Outcome<_>>()?;
            let window = Window {
                per: line.numbers("keys")?,
                order: line.order("by")?,
                functions,
            };
            window.run(rows, space)?
        }
        "join" => {
            let pair = |text: &str| -> Outcome<(usize, usize)> {
                let (a, b) = text.split_once('-').ok_or("a pair without -")?;
                Ok((a.parse()?, b.parse()?))
            };
            let on = line
                .text("on")
                .unwrap_or("")
                .split(',')
                .filter(|text| !text.is_empty());
            let join = Join {
                on: on.map(pair).collect::<Outcome<_>>()?,
                how: match line.text("how").unwrap_or("inner") {
                    "inner" => How::Inner,
                    "left" => How::Left,
                    "right" => How::Right,
                    "full" => How::Full,
                    "semi" => How::Semi,
                    "anti" => How::Anti,
                    other => return Err(format!("no join {other}").into()),
                },
                condition: line.text("if").map(condition).transpose()?,
            };
            if let Some(parts) = line.number("divide")? {
                let (left, right): (Vec<_>, Vec<_>) = join.on.iter().copied().unzip();
                let left = tables[0].divided(&left, parts)?.into_iter();
                let sides = left.zip(tables[1].divided(&right, parts)?);
                return all(sides.map(|(left, right)| Ok(join.run(left, right, space)?)));
            }
            join.run(rows, tables[1].rows(), space)?
        }
        other => return Err(format!("no operator {other}").into()),
    })
}

/// The same values, with nothing left behind the empty ones.
fn cleared(array: &ArrayRef) -> Outcome<ArrayRef> {
    // `take` gives zeros only where the empty index is outside the array.
    let rows = (0..array.len()).map(|row| {
        if array.is_valid(row) {
            row as u32
        } else {
            u32::MAX
        }
    });
    let rows = UInt32Array::new(rows.collect(), array.nulls().cloned());
    let array = take(array, &rows, None)?;
    Ok(match array.data_type() {
        DataType::List(item) => {
            let list = array.as_list::<i32>();
            let (offsets, items) = (list.offsets().clone(), cleared(list.values())?);
            Arc::new(ListArray::try_new(
                Arc::clone(item),
                offsets,
                items,
                list.nulls().cloned(),
            )?)
        }
        DataType::Struct(fields) => {
            let record = array.as_struct();
            let columns = record
                .columns()
                .iter()
                .map(cleared)
                .collect::<Outcome<Vec<_>>>()?;
            Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                record.nulls().cloned(),
            )?)
        }
        _ => array,
    })
}

/// A hash of the rows as Arrow IPC, so that equal ones have equal bytes.
fn digest(schema: &SchemaRef, batches: &[RecordBatch]) -> Outcome<u64> {
    let all = arrow_select::concat::concat_batches(schema, batches)?;
    let columns = all
        .columns()
        .iter()
        .map(cleared)
        .collect::<Outcome<Vec<_>>>()?;
    let all = RecordBatch::try_new(Arc::clone(schema), columns)?;
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(Vec::new(), schema)?;
    writer.write(&all)?;
    let bytes = writer.into_inner()?;
    Ok(bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    }))
}

fn run(line: &str) -> Outcome<String> {
    let mut words = line.split_whitespace();
    let what = words.next().ok_or("an empty line")?;
    let line = Line(words.filter_map(|word| word.split_once('=')).collect());
    let batch = line.number("batch")?.unwrap_or(8192);
    let mut tables = vec![Table::read(line.text("in").ok_or("no in=")?, batch)?];
    if let Some(path) = line.text("with") {
        tables.push(Table::read(path, batch)?);
    }
    let budget = Arc::new(Budget {
        limit: line.number("memory")?.unwrap_or(usize::MAX / 2),
        used: AtomicUsize::new(0),
    });
    let disk = line
        .number("disk")?
        .map_or(u64::MAX / 2, |bytes| bytes as u64);
    let disk = Arc::new(Disk::new(line.text("dir").unwrap_or("/tmp"), disk));
    let space = Space::new(Arc::clone(&budget) as Arc<dyn Memory>, Arc::clone(&disk));
    let given_back = || -> Outcome<()> {
        if budget.used.load(Ordering::Relaxed) != 0 || disk.used() != 0 {
            return Err("LEAK: memory or disk was not given back".into());
        }
        Ok(())
    };
    if let Some(times) = line.number("repeat")? {
        let mut seconds = Vec::new();
        let mut count = 0;
        for _ in 0..times {
            let begin = Instant::now();
            count = 0;
            for batch in start(what, &line, &tables, &space)? {
                count += batch?.num_rows();
            }
            seconds.push(begin.elapsed().as_secs_f64());
        }
        seconds.sort_by(f64::total_cmp);
        return Ok(format!(
            "ok 0 {count} {} {:.4}",
            disk.written(),
            seconds[times / 2]
        ));
    }
    let begin = Instant::now();
    let rows = start(what, &line, &tables, &space)?;
    let schema = Arc::clone(rows.schema());
    let batches = match rows.collect::<Result<Vec<_>, _>>() {
        Ok(batches) => batches,
        Err(error) => {
            given_back()?;
            return Err(error.into());
        }
    };
    let seconds = begin.elapsed().as_secs_f64();
    given_back()?;
    let count: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if let Some(path) = line.text("out") {
        let mut writer = ArrowWriter::try_new(File::create(path)?, Arc::clone(&schema), None)?;
        for batch in &batches {
            writer.write(batch)?;
        }
        writer.close()?;
    }
    let digest = digest(&schema, &batches)?;
    Ok(format!(
        "ok {digest:016x} {count} {} {seconds:.4}",
        disk.written()
    ))
}

fn main() -> Outcome<()> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: operators <file of lines>")?;
    for line in std::fs::read_to_string(path)?.lines() {
        match run(line) {
            Ok(answer) => println!("{answer}"),
            Err(error) => println!("error {}", error.to_string().replace('\n', " ")),
        }
    }
    Ok(())
}
