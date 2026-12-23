//! What a query will read and do, and what it did, for a person.
use super::{
    expression::describe,
    meter::Step,
    optimize::Sizes,
    scan::{Table, chosen},
    tree::{Node, Tree},
};
use nabedra_columnar::operators::{By, Function as Total, How};
use nabedra_protocol::check::Column;
use std::{
    collections::BTreeMap,
    fmt::Write,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use uuid::Uuid;

/// One line of the explanation, before running.
pub(super) struct Line {
    pub depth: usize,
    pub text: String,
    pub expected: f64,
}

/// What the whole query reads.
#[derive(Default)]
pub(super) struct Reads {
    pub files: u64,
    pub of_files: u64,
    pub rows: u64,
    pub bytes: u64,
}

pub(super) fn lines(
    tree: &Tree,
    tables: &BTreeMap<Uuid, Table>,
    sizes: &Sizes,
) -> (Vec<Line>, Reads) {
    let (mut lines, mut reads) = (Vec::new(), Reads::default());
    walk(tree, 0, tables, sizes, &mut lines, &mut reads);
    (lines, reads)
}

fn walk(
    tree: &Tree,
    depth: usize,
    tables: &BTreeMap<Uuid, Table>,
    sizes: &Sizes,
    lines: &mut Vec<Line>,
    reads: &mut Reads,
) {
    let mut expected = sizes.rows(tree, false);
    let text = match &tree.node {
        Node::Scan {
            table, read, all, ..
        } => {
            let table = &tables[table];
            let every = table.columns();
            let columns: Vec<_> = read.iter().map(|at| every[*at].clone()).collect();
            let names = columns.iter().map(|column| column.name.clone());
            let names = listed("column", "columns", names);
            let mut met = String::new();
            if !all.is_empty() {
                met = format!("; keep rows where {}", conditions(all, &columns));
            }
            if let Some(outside) = &table.outside {
                let files = table.outside_files(outside);
                let bytes = files.iter().map(|file| outside.files[*file].size).sum();
                reads.files += files.len() as u64;
                reads.of_files += outside.files.len() as u64;
                reads.rows += expected as u64;
                reads.bytes += bytes;
                let text = format!(
                    "read files \"{}\": {} of them, {}, {names}{met}",
                    table.descriptor.name,
                    number(files.len() as u64),
                    size(bytes),
                );
                lines.push(Line {
                    depth,
                    text,
                    expected,
                });
                return;
            }
            let files = chosen(table, read, &columns, all);
            let (mut rows, mut bytes) = (0, 0);
            for file in &files {
                rows += table.shards[*file].file.row_count;
                bytes += table.shards[*file].file.byte_size;
            }
            reads.files += files.len() as u64;
            reads.of_files += table.shards.len() as u64;
            reads.rows += rows;
            reads.bytes += bytes;
            expected = expected.min(rows as f64);
            format!(
                "read \"{}\": {} of {} files, {} rows, {}, {names}{met}",
                table.descriptor.name,
                number(files.len() as u64),
                number(table.shards.len() as u64),
                number(rows),
                size(bytes),
            )
        }
        Node::Filter { all, .. } => format!("keep rows where {}", conditions(all, &tree.columns)),
        Node::Project { .. } => {
            let names = tree.columns.iter().map(|column| column.name.clone());
            format!("calculate {}", listed("column", "columns", names))
        }
        Node::Join {
            left,
            right,
            on,
            rest,
            how,
            build_left,
        } => {
            let how = match how {
                How::Inner => "inner",
                How::Left => "left",
                How::Right => "right",
                How::Full => "full",
                How::Semi => "semi",
                How::Anti => "anti",
            };
            let mut conditions: Vec<_> = on
                .iter()
                .map(|(a, b)| {
                    let (a, b) = (describe(a, &left.columns), describe(b, &right.columns));
                    format!("{a} = {b}")
                })
                .collect();
            let pairs: Vec<Column> = left.columns.iter().chain(&right.columns).cloned().collect();
            conditions.extend(rest.iter().map(|one| describe(one, &pairs)));
            let on = if conditions.is_empty() {
                "every pair of rows".into()
            } else {
                conditions.join(" and ")
            };
            let side = if *build_left { "first" } else { "second" };
            format!("{how} join on {on}, with the {side} input in memory")
        }
        Node::Total {
            from,
            keys,
            functions,
        } => {
            let name = |at: &usize| from.columns[*at].name.clone();
            let by = keys.iter().map(name).collect::<Vec<_>>().join(", ");
            let totals = tree.columns[tree.columns.len() - functions.len()..].iter();
            let totals: Vec<_> = totals.map(|column| column.name.clone()).collect();
            match (totals.is_empty(), keys.is_empty()) {
                (true, _) => format!("different values of {by}"),
                (false, true) => format!("total {}", totals.join(", ")),
                (false, false) => format!("total {} for each {by}", totals.join(", ")),
            }
        }
        Node::Window {
            from,
            per,
            order,
            functions,
        } => {
            let names = tree.columns[tree.columns.len() - functions.len()..].iter();
            let names: Vec<_> = names.map(|column| column.name.clone()).collect();
            let mut text = format!("calculate {}", names.join(", "));
            if !per.is_empty() {
                let per: Vec<_> = per
                    .iter()
                    .map(|at| from.columns[*at].name.clone())
                    .collect();
                let _ = write!(text, " for each {}", per.join(", "));
            }
            if !order.is_empty() {
                let _ = write!(text, " in the order of {}", ordered(order, &from.columns));
            }
            text
        }
        Node::Sort { by, limit, .. } => {
            let by = ordered(by, &tree.columns);
            match limit {
                Some(limit) => format!("sort by {by} and keep the first {}", number(*limit as u64)),
                None => format!("sort by {by}"),
            }
        }
        Node::Limit {
            rows, skip, per, ..
        } => {
            let mut text = format!("the first {} rows", number(*rows as u64));
            if *skip > 0 {
                let _ = write!(text, " after leaving out {}", number(*skip as u64));
            }
            if !per.is_empty() {
                let per: Vec<_> = per
                    .iter()
                    .map(|at| tree.columns[*at].name.clone())
                    .collect();
                let _ = write!(text, " for each {}", per.join(", "));
            }
            text
        }
        Node::Union { .. } => "the rows of both".into(),
        Node::Explode { column, .. } => {
            format!("one row for each item of {}", tree.columns[*column].name)
        }
    };
    lines.push(Line {
        depth,
        text,
        expected,
    });
    for from in tree.inputs() {
        walk(from, depth + 1, tables, sizes, lines, reads);
    }
}

fn conditions(all: &[nabedra_protocol::check::Expr], columns: &[Column]) -> String {
    let all: Vec<_> = all.iter().map(|one| describe(one, columns)).collect();
    all.join(" and ")
}

fn ordered(by: &[By], columns: &[Column]) -> String {
    let by: Vec<_> = by
        .iter()
        .map(|by| {
            let down = if by.descending { " descending" } else { "" };
            format!("{}{down}", columns[by.column].name)
        })
        .collect();
    by.join(", ")
}

fn listed(one: &str, many: &str, names: impl Iterator<Item = String>) -> String {
    let names: Vec<_> = names.collect();
    match names.as_slice() {
        [] => format!("no {many}"),
        [name] => format!("{one} {name}"),
        names if names.len() > 12 => {
            format!(
                "{} {many}, {} and more",
                names.len(),
                names[..10].join(", ")
            )
        }
        names => format!("{many} {}", names.join(", ")),
    }
}

/// A number with a comma for each thousand.
pub(super) fn number(value: u64) -> String {
    let digits = value.to_string();
    let mut text = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

pub(super) fn size(bytes: u64) -> String {
    let bytes = bytes as f64;
    match bytes {
        ..1e3 => format!("{bytes} bytes"),
        ..1e6 => format!("{:.1} KB", bytes / 1e3),
        ..1e9 => format!("{:.1} MB", bytes / 1e6),
        _ => format!("{:.2} GB", bytes / 1e9),
    }
}

fn time(nanos: u64) -> String {
    let seconds = nanos as f64 / 1e9;
    match seconds {
        ..1.0 => format!("{:.1} ms", seconds * 1e3),
        _ => format!("{seconds:.2} s"),
    }
}

/// Before running.
pub(super) fn plan(lines: &[Line], reads: &Reads) -> String {
    let mut text = format!(
        "Reads {} of {} files, {} rows and {}. The work is done from the bottom up:\n",
        number(reads.files),
        number(reads.of_files),
        number(reads.rows),
        size(reads.bytes),
    );
    for (index, line) in lines.iter().enumerate() {
        let rows = number(line.expected.min(1e18) as u64);
        let indent = "  ".repeat(line.depth);
        let _ = writeln!(
            text,
            "{:>3}. {indent}{} (about {rows} rows)",
            index + 1,
            line.text
        );
    }
    text
}

/// What a query did, kept until it is asked for.
#[derive(Clone)]
pub(crate) struct Report {
    text: Arc<str>,
}

impl Report {
    pub(crate) fn text(&self) -> &str {
        &self.text
    }

    pub(super) fn new(steps: &[Arc<Step>], took: Duration, peak: u64, disk: u64) -> Self {
        let took_text = time(took.as_nanos() as u64);
        let mut text = format!(
            "The last time it ran, it took {took_text}, with at most {} of memory and {} of temporary disk:\n",
            size(peak),
            size(disk),
        );
        let get = |count: &std::sync::atomic::AtomicU64| count.load(Ordering::Relaxed);
        for (index, step) in steps.iter().enumerate() {
            let seen = &step.seen;
            let _ = write!(
                text,
                "{:>3}. {}{}\n     {}rows in {}, rows out {}, time {}, memory {}, temporary disk {}",
                index + 1,
                "  ".repeat(step.depth),
                step.text,
                "  ".repeat(step.depth),
                number(get(&seen.rows_in)),
                number(get(&seen.rows_out)),
                time(get(&seen.nanos)),
                size(step.space.memory.peak()),
                size(step.disk()),
            );
            if step.from.is_empty() {
                let _ = write!(
                    text,
                    ", {} requests to the bucket for {}, {} of the time waiting for it",
                    number(get(&seen.requests)),
                    size(get(&seen.bytes)),
                    time(get(&seen.waited)),
                );
            }
            text.push('\n');
            if let Some(skipped) = seen.outside.get().and_then(|one| one.skipped_text()) {
                let _ = writeln!(text, "     {}{skipped}", "  ".repeat(step.depth));
            }
        }
        text.push_str("The time of a step is that of all its threads together.\n");
        if let Some(cause) = cause(steps) {
            let _ = writeln!(text, "Biggest cost: {cause}");
        }
        Self { text: text.into() }
    }
}

/// The biggest cost in plain words, and what would make it smaller when that is known.
fn cause(steps: &[Arc<Step>]) -> Option<String> {
    let get = |count: &std::sync::atomic::AtomicU64| count.load(Ordering::Relaxed);
    let all: u64 = steps.iter().map(|step| get(&step.seen.nanos)).sum();
    let (index, step) = steps
        .iter()
        .enumerate()
        .max_by_key(|(_, step)| get(&step.seen.nanos))?;
    let nanos = get(&step.seen.nanos);
    let part = 100 * nanos / all.max(1);
    let mut text = format!("step {}, with {part}% of the work. ", index + 1);
    let spilled = steps
        .iter()
        .enumerate()
        .max_by_key(|(_, step)| step.disk())
        .filter(|(_, step)| step.disk() > 0);
    let (requests, bytes) = (get(&step.seen.requests), get(&step.seen.bytes));
    if let Some((at, spilled)) = spilled {
        let _ = write!(
            text,
            "Memory was too small for step {}, which wrote {} to temporary disk. More memory for each \
             task, or fewer columns and rows before it, makes it faster.",
            at + 1,
            size(spilled.disk()),
        );
    } else if step.from.is_empty() {
        let read = get(&step.seen.rows_in);
        let waited = get(&step.seen.waited);
        if requests >= 32 && bytes / requests < 1 << 20 {
            let _ = write!(
                text,
                "It read {} small files of {} on average. Fewer and larger files make it faster.",
                number(requests),
                size(bytes / requests),
            );
        } else if 2 * waited > nanos {
            let _ = write!(
                text,
                "Most of it was waiting for the bucket, which gave {} in {}.",
                size(bytes),
                time(waited),
            );
        } else {
            let kept = get(&step.seen.rows_out);
            let _ = write!(
                text,
                "It read {} rows and kept {}. A condition on the key reads fewer files.",
                number(read),
                number(kept),
            );
        }
    } else {
        let _ = write!(
            text,
            "It took in {} rows and gave {}: {}.",
            number(get(&step.seen.rows_in)),
            number(get(&step.seen.rows_out)),
            step.text,
        );
    }
    Some(text)
}

/// Whether the result has to be sorted or put together at the end, which `Total` is for.
pub(super) fn is_count(tree: &Tree) -> bool {
    matches!(&tree.node, Node::Total { keys, functions, .. }
        if keys.is_empty() && matches!(functions.as_slice(), [(_, Total::CountRows)]))
}
