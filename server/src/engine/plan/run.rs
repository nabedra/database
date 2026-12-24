//! From the tree to rows.
//!
//! A [`Flow`] is rows in parts that don't depend on each other: the files of a table, or groups divided
//! by key. Steps that look at one row at a time are added to each part. A step that needs all the rows
//! runs the parts on the CPUs of this worker, keeps what they give, and makes new parts of it. Rows
//! come out in the order of the parts, so a query gives the same rows on any number of threads.
//!
//! [`Runner::flow`] is also the place where rows of other workers come in: what is below a total, a join
//! or a sort is a flow whose parts can come from anywhere. Today those are the first steps of each file
//! ([`super::away`]). Rows that workers exchange by key would be the parts of `spread`.
use super::{
    away::Given,
    budget::{Files, StepSpace},
    crew::{Crew, Task},
    expression::{both, engine, in_turn},
    meter::Step,
    scan::{self, Bucket, Condition, Scan, Stop, Table, named},
    tree::{Node, Tree, bind, schema},
};
use arrow_array::{BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use nabedra_columnar::{
    Error, Result,
    functions::{Bound, Expr as Engine},
    operators::{
        self, Built, By, How, Join, Keeper, Kept, Lookup, Rows, Total, Window, divide, explode,
        limit, limit_per, sort,
    },
};
use nabedra_protocol::check::{Column, Expr};
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

/// Into how many parts rows are divided by key. It is always the same, because it decides their order.
const SPREAD: usize = 16;
/// Groups of one part that stay together, because dividing them would take longer than to join them.
const TOGETHER: u64 = 16 << 10;
/// Parts that are kept until all are there. Each can be a temporary file.
const CHAINS: usize = 32;
/// The same when each is divided in turn.
const DIVIDED_CHAINS: usize = 8;

pub(super) struct Flow {
    pub schema: SchemaRef,
    pub parts: Vec<Task<Rows>>,
    /// The file each part comes from, while every row still comes from one row of a file.
    pub files: Vec<usize>,
}

impl Flow {
    fn new(schema: SchemaRef, parts: Vec<Task<Rows>>) -> Self {
        Self {
            schema,
            parts,
            files: Vec::new(),
        }
    }
}

/// Rows kept as they came, or divided by key when there are many.
enum Spread {
    Whole(Vec<Kept>),
    Parts(Vec<Vec<Kept>>),
}

pub(super) struct Runner {
    pub crew: Crew,
    pub files: Arc<Files>,
    pub bucket: Arc<dyn Bucket>,
    pub tables: Arc<BTreeMap<Uuid, Table>>,
    pub stop: Stop,
    /// One for each node of the tree, a node before the ones it takes rows from.
    pub steps: Vec<Arc<Step>>,
    /// What other workers did already.
    pub given: Given,
}

/// Batches with the number of the file they come from.
pub(super) type ByFile = Box<dyn Iterator<Item = Result<(u64, RecordBatch)>> + Send>;

type Each = Arc<dyn Fn(Rows) -> Result<Rows> + Send + Sync>;

impl Runner {
    /// The rows of a tree, made as they are asked for.
    pub fn rows(&self, tree: &Tree) -> Result<Rows> {
        let flow = self.flow(tree, 0)?;
        self.gather(flow, &self.steps[0].space, None)
    }

    /// The rows of a tree that looks at rows one by one, in the order of the files, with the number
    /// of the file that each comes from.
    pub fn rows_by_file(&self, tree: &Tree) -> Result<ByFile> {
        let Flow { parts, files, .. } = self.flow(tree, 0)?;
        let tasks = parts
            .into_iter()
            .map(|part| {
                let (space, stop) = (self.steps[0].space.clone(), self.stop.clone());
                Box::new(move || keep(part()?, &space, &stop)) as Task<Kept>
            })
            .collect();
        let mut parts = self.crew.run_as_asked(tasks).zip(files);
        let mut now: Option<(u64, Rows)> = None;
        Ok(Box::new(std::iter::from_fn(move || {
            loop {
                if let Some((file, rows)) = &mut now
                    && let Some(batch) = rows.next()
                {
                    return Some(batch.map(|batch| (*file, batch)));
                }
                let (kept, file) = parts.next()?;
                match kept.and_then(|kept| kept.read()) {
                    Ok(rows) => now = Some((file as u64, rows)),
                    Err(error) => return Some(Err(error)),
                }
            }
        })))
    }

    /// What another worker needs of the first steps of a query: the rows with the file each comes from,
    /// or without one the first rows of a sort and the states of a total.
    pub fn piece(&self, tree: &Tree) -> Result<(SchemaRef, ByFile)> {
        if tree.row_by_row() {
            return Ok((tree.schema(), self.rows_by_file(tree)?));
        }
        let rows = match &tree.node {
            Node::Total {
                from,
                keys,
                functions,
            } => {
                let total = Total {
                    keys: keys.clone(),
                    functions: functions.clone(),
                };
                let step = &self.steps[0];
                let rows = self.gather(self.flow(from, 1)?, &step.space, None)?;
                partial(&total, rows, step)?
            }
            _ => self.rows(tree)?,
        };
        let schema = Arc::clone(rows.schema());
        Ok((
            schema,
            Box::new(rows.map(|batch| batch.map(|batch| (0, batch)))),
        ))
    }

    fn space(&self, step: usize) -> &StepSpace {
        &self.steps[step].space
    }

    /// The parts of a tree, with those that other workers did. `at` is the number of its first step.
    fn flow(&self, tree: &Tree, at: usize) -> Result<Flow> {
        if !tree.row_by_row() || !self.given.has(at) {
            return self.own_flow(tree, at);
        }
        let own = self.own_flow(tree, at)?;
        let given = self.given.take(at, &own.schema);
        let (files, parts) = in_order(own.files.into_iter().zip(own.parts), given);
        Ok(Flow {
            schema: own.schema,
            parts,
            files,
        })
    }

    fn own_flow(&self, tree: &Tree, at: usize) -> Result<Flow> {
        self.stop.check()?;
        let step = &self.steps[at];
        let below = at + 1;
        let output = tree.schema();
        match &tree.node {
            Node::Scan {
                table,
                read,
                all,
                keep,
            } => {
                let table = self.tables[table].clone();
                let every = table.columns();
                let scan = Scan {
                    table,
                    columns: read.iter().map(|at| every[*at].clone()).collect(),
                    read: read.clone(),
                    all: all.clone(),
                    keep: keep.clone(),
                    schema: Arc::clone(&output),
                };
                let (parts, files) = scan::parts(
                    scan,
                    &self.files,
                    &self.bucket,
                    &self.stop,
                    step,
                    self.crew.threads(),
                    |file| self.given.is_read(at, file),
                )?;
                Ok(Flow {
                    schema: output,
                    parts,
                    files,
                })
            }
            Node::Filter { from, all } => {
                let from = self.flow(from, below)?;
                let Some(condition) = Condition::new(all, &tree.columns)? else {
                    return Ok(from);
                };
                let condition = Arc::new(condition);
                let schema = Arc::clone(&output);
                Ok(self.each(from, step, output, move |rows| {
                    let condition = Arc::clone(&condition);
                    Ok(Rows::new(
                        Arc::clone(&schema),
                        rows.map(move |batch| {
                            let batch = batch?;
                            scan::filter(&batch, &condition.matches(&batch)?)
                        }),
                    ))
                }))
            }
            Node::Project { from, exprs } => {
                let bound = bind(exprs, &from.columns)?;
                let names: Vec<_> = tree.columns.iter().map(|one| one.name.clone()).collect();
                let bound: Arc<Vec<_>> = Arc::new(names.into_iter().zip(bound).collect());
                let from = self.flow(from, below)?;
                let schema = Arc::clone(&output);
                Ok(self.each(from, step, output, move |rows| {
                    Ok(project(rows, Arc::clone(&bound), Arc::clone(&schema)))
                }))
            }
            Node::Explode { from, column } => {
                let from = self.flow(from, below)?;
                let column = *column;
                Ok(self.each(from, step, output, move |rows| explode(rows, column)))
            }
            Node::Union { left, right } => {
                let (left, right) = (
                    self.flow(left, below)?,
                    self.flow(right, below + left.size())?,
                );
                let parts = left.parts.into_iter().chain(right.parts).collect();
                let both = Flow::new(Arc::clone(&output), parts);
                Ok(self.each(both, step, output, Ok))
            }
            Node::Join { .. } => self.join(tree, at),
            Node::Total {
                from,
                keys,
                functions,
            } => {
                let total = Arc::new(Total {
                    keys: keys.clone(),
                    functions: functions.clone(),
                });
                let from = self.flow(from, below)?;
                self.total(from, total, at, output)
            }
            Node::Window {
                from,
                per,
                order,
                functions,
            } => {
                let window = Arc::new(Window {
                    per: per.clone(),
                    order: order.clone(),
                    functions: functions.clone(),
                });
                let from = self.flow(from, below)?;
                let space = self.space(at).space.clone();
                self.grouped(from, per, step, output, move |rows| {
                    window.run(rows, &space)
                })
            }
            Node::Sort { from, by, limit } => {
                let from = self.flow(from, below)?;
                self.sort(from, by, *limit, at, output)
            }
            Node::Limit {
                from,
                rows,
                skip,
                per,
            } => {
                if !per.is_empty() {
                    return self.first_of_each(from, (*rows, *skip), per, at, output);
                }
                let from = self.flow(from, below)?;
                let (rows, skip) = (*rows, *skip);
                let most = rows.saturating_add(skip);
                let input = self.gather(from, self.space(at), Some(most))?;
                let step = Arc::clone(step);
                Ok(self.one(output, move || {
                    step.open(|| Ok(limit(step.enter(input), rows, skip)))
                }))
            }
        }
    }

    /// One part.
    fn one(&self, schema: SchemaRef, part: impl FnOnce() -> Result<Rows> + Send + 'static) -> Flow {
        let same = Arc::clone(&schema);
        Flow::new(schema, vec![Box::new(move || conform(part()?, &same))])
    }

    /// Adds a step that looks at one batch at a time to each part.
    fn each(
        &self,
        from: Flow,
        step: &Arc<Step>,
        schema: SchemaRef,
        work: impl Fn(Rows) -> Result<Rows> + Send + Sync + 'static,
    ) -> Flow {
        let work: Each = Arc::new(work);
        let files = from.files;
        let parts = from
            .parts
            .into_iter()
            .map(|part| {
                let (step, work, schema) =
                    (Arc::clone(step), Arc::clone(&work), Arc::clone(&schema));
                Box::new(move || {
                    let rows = part()?;
                    step.open(|| conform(work(step.enter(rows))?, &schema))
                }) as Task<Rows>
            })
            .collect();
        Flow {
            schema,
            parts,
            files,
        }
    }

    /// All the rows in the order of the parts. With `most`, no more than that many are wanted.
    fn gather(&self, from: Flow, space: &StepSpace, most: Option<usize>) -> Result<Rows> {
        let Flow {
            schema, mut parts, ..
        } = from;
        if parts.len() <= 1 {
            return Ok(match parts.pop() {
                Some(part) => when_asked(schema, part),
                None => Rows::new(schema, None),
            });
        }
        let tasks: Vec<Task<Kept>> = parts
            .into_iter()
            .map(|part| {
                let (space, stop) = (space.clone(), self.stop.clone());
                Box::new(move || {
                    let rows = part()?;
                    let rows = match most {
                        Some(most) => limit(rows, most, 0),
                        None => rows,
                    };
                    keep(rows, &space, &stop)
                }) as Task<Kept>
            })
            .collect();
        let results = match most {
            Some(_) => self.crew.run_as_asked(tasks),
            None => self.crew.run(tasks),
        };
        Ok(Rows::new(schema, chain(results)))
    }

    /// Runs every part and keeps what it gives.
    fn hold(&self, parts: Vec<Task<Rows>>, space: &StepSpace) -> Result<Vec<Kept>> {
        self.keep_each(chains(parts, CHAINS), space)
    }

    fn keep_each(&self, parts: Vec<Task<Rows>>, space: &StepSpace) -> Result<Vec<Kept>> {
        let tasks = parts
            .into_iter()
            .map(|part| {
                let (space, stop) = (space.clone(), self.stop.clone());
                Box::new(move || keep(part()?, &space, &stop)) as Task<Kept>
            })
            .collect();
        self.crew.run(tasks).collect()
    }

    /// Runs every part and divides what it gives by key: always, or when one gives many rows.
    fn spread(
        &self,
        parts: Vec<Task<Rows>>,
        keys: &[usize],
        always: bool,
        space: &StepSpace,
    ) -> Result<Spread> {
        let keys: Arc<[usize]> = keys.into();
        let tasks = chains(parts, if always { DIVIDED_CHAINS } else { CHAINS })
            .into_iter()
            .map(|part| {
                let (space, stop, keys) = (space.clone(), self.stop.clone(), Arc::clone(&keys));
                Box::new(move || spread_one(part()?, &keys, always, &space, &stop)) as Task<Spread>
            })
            .collect();
        let all: Vec<Spread> = self.crew.run(tasks).collect::<Result<_>>()?;
        if all.iter().all(|one| matches!(one, Spread::Whole(_))) {
            let whole = all.into_iter().flat_map(|one| match one {
                Spread::Whole(kept) => kept,
                Spread::Parts(_) => unreachable!("checked above"),
            });
            return Ok(Spread::Whole(whole.collect()));
        }
        let mut parts: Vec<Vec<Kept>> = (0..SPREAD).map(|_| Vec::new()).collect();
        for one in all {
            let divided = match one {
                Spread::Parts(divided) => divided,
                Spread::Whole(kept) => {
                    let mut divided = Vec::new();
                    for kept in kept {
                        match spread_one(kept.read()?, &keys, true, space, &self.stop)? {
                            Spread::Parts(more) => divided.extend(more),
                            Spread::Whole(_) => unreachable!("always divided"),
                        }
                    }
                    divided
                }
            };
            for (part, more) in parts.iter_mut().zip(divided) {
                part.extend(more);
            }
        }
        Ok(Spread::Parts(parts))
    }

    /// Runs `work` for all the rows of each value of `keys` together, several values at once.
    fn grouped(
        &self,
        from: Flow,
        keys: &[usize],
        step: &Arc<Step>,
        output: SchemaRef,
        work: impl Fn(Rows) -> Result<Rows> + Send + Sync + 'static,
    ) -> Result<Flow> {
        let input = Arc::clone(&from.schema);
        if keys.is_empty() || from.parts.len() <= 1 {
            let rows = self.gather(from, &step.space, None)?;
            let step = Arc::clone(step);
            return Ok(self.one(output, move || step.open(|| work(step.enter(rows)))));
        }
        let parts = match self.spread(from.parts, keys, false, &step.space)? {
            Spread::Whole(kept) => vec![kept],
            Spread::Parts(parts) => parts,
        };
        let work: Each = Arc::new(work);
        Ok(self.finish(parts, &input, step, output, work))
    }

    /// One part for each list of kept rows.
    fn finish(
        &self,
        parts: Vec<Vec<Kept>>,
        input: &SchemaRef,
        step: &Arc<Step>,
        output: SchemaRef,
        work: Each,
    ) -> Flow {
        let parts = parts
            .into_iter()
            .map(|kept| {
                let rows = read_all(kept, input);
                let (step, work, output) =
                    (Arc::clone(step), Arc::clone(&work), Arc::clone(&output));
                Box::new(move || step.open(|| conform(work(step.enter(rows))?, &output)))
                    as Task<Rows>
            })
            .collect();
        Flow::new(output, parts)
    }

    /// Totals of each part, and then of the parts.
    fn total(&self, from: Flow, total: Arc<Total>, at: usize, output: SchemaRef) -> Result<Flow> {
        let step = &self.steps[at];
        let input = Arc::clone(&from.schema);
        let space = step.space.space.clone();
        let away = self.given.has(at);
        if from.parts.len() <= 1 && !away {
            let rows = self.gather(from, &step.space, None)?;
            let step = Arc::clone(step);
            return Ok(self.one(output, move || {
                step.open(|| total.run(step.enter(rows), &space))
            }));
        }
        let states = total
            .partial(Rows::new(Arc::clone(&input), None), &space)?
            .schema()
            .clone();
        let own = |parts: Vec<Task<Rows>>| {
            parts.into_iter().map(|part| {
                let (step, total) = (Arc::clone(step), Arc::clone(&total));
                Box::new(move || partial(&total, part()?, &step)) as Task<Rows>
            })
        };
        let parts = if away {
            let given = self.given.take(at, &states);
            in_order(from.files.into_iter().zip(own(from.parts)), given).1
        } else {
            own(chains(from.parts, CHAINS)).collect()
        };
        let keys: Vec<_> = (0..total.keys.len()).collect();
        let parts = match self.spread(parts, &keys, false, &step.space)? {
            Spread::Whole(kept) => vec![kept],
            Spread::Parts(parts) => parts,
        };
        let parts = parts
            .into_iter()
            .map(|kept| {
                let rows = read_all(kept, &states);
                let (step, total, space) = (Arc::clone(step), Arc::clone(&total), space.clone());
                let (input, output) = (Arc::clone(&input), Arc::clone(&output));
                Box::new(move || {
                    step.open(|| conform(total.finish(&input, rows, &space)?, &output))
                }) as Task<Rows>
            })
            .collect();
        Ok(Flow::new(output, parts))
    }

    fn sort(
        &self,
        from: Flow,
        by: &[By],
        most: Option<usize>,
        at: usize,
        output: SchemaRef,
    ) -> Result<Flow> {
        let step = &self.steps[at];
        let away = self.given.has(at);
        let (input, by): (_, Arc<[By]>) = (Arc::clone(&from.schema), by.into());
        let space = step.space.space.clone();
        if from.parts.len() <= 1 && !away {
            let rows = self.gather(from, &step.space, None)?;
            let step = Arc::clone(step);
            return Ok(self.one(output, move || {
                step.open(|| sort(step.enter(rows), &by, most, &space))
            }));
        }
        let own = |parts: Vec<Task<Rows>>| {
            parts.into_iter().map(|part| {
                let (step, by, space) = (Arc::clone(step), Arc::clone(&by), space.clone());
                Box::new(move || {
                    let rows = step.enter(part()?);
                    let mut sorted = step.time(|| sort(rows, &by, most, &space))?;
                    let schema = Arc::clone(sorted.schema());
                    Ok(Rows::new(
                        schema,
                        std::iter::from_fn(move || step.time(|| sorted.next())),
                    ))
                }) as Task<Rows>
            })
        };
        let parts = if away {
            let given = self.given.take(at, &input);
            in_order(from.files.into_iter().zip(own(from.parts)), given).1
        } else {
            own(chains(from.parts, CHAINS)).collect()
        };
        // Each stays sorted, so none goes after another one.
        let kept = self.keep_each(parts, &step.space)?;
        let step = Arc::clone(step);
        Ok(self.one(output, move || {
            step.open(|| {
                let rows = operators::merge(kept, &input, &by, &space)?;
                Ok(match most {
                    Some(most) => limit(rows, most, 0),
                    None => rows,
                })
            })
        }))
    }

    /// The first rows of each value of `per`, which keep the order they come in.
    fn first_of_each(
        &self,
        from: &Tree,
        (rows, skip): (usize, usize),
        per: &[usize],
        at: usize,
        output: SchemaRef,
    ) -> Result<Flow> {
        let step = &self.steps[at];
        let space = self.space(at).space.clone();
        let per: Arc<[usize]> = per.into();
        // After a sort, each value can be sorted and cut alone.
        if let Node::Sort {
            from,
            by,
            limit: None,
        } = &from.node
        {
            let sorting = &self.steps[at + 1];
            let from = self.flow(from, at + 2)?;
            let input = Arc::clone(&from.schema);
            let by: Arc<[By]> = by.as_slice().into();
            let (order, group, room) = (Arc::clone(&by), Arc::clone(&per), space.clone());
            let (first, second) = (Arc::clone(sorting), Arc::clone(step));
            let cut = self.grouped(from, &per, sorting, Arc::clone(&input), move |all| {
                let sorted = first.watch(sort(all, &order, None, &room)?);
                second.open(|| limit_per(second.enter(sorted), &group, rows, skip, &room))
            })?;
            let kept = self.hold(cut.parts, &step.space)?;
            return Ok(self.one(output, move || operators::merge(kept, &input, &by, &space)));
        }
        let from = self.flow(from, at + 1)?;
        let input = self.gather(from, &step.space, None)?;
        let step = Arc::clone(step);
        Ok(self.one(output, move || {
            step.open(|| limit_per(step.enter(input), &per, rows, skip, &space))
        }))
    }

    fn join(&self, tree: &Tree, at: usize) -> Result<Flow> {
        let Node::Join {
            left,
            right,
            on,
            rest,
            how,
            build_left,
        } = &tree.node
        else {
            unreachable!("only for joins");
        };
        let output = tree.schema();
        let step = &self.steps[at];
        let space = &self.space(at).space;
        let pairs: Vec<Column> = left.columns.iter().chain(&right.columns).cloned().collect();
        let on: Vec<(usize, usize)> = on
            .iter()
            .map(|(a, b)| (column_of(a), column_of(b)))
            .collect();
        let join = Join {
            on: on.clone(),
            how: *how,
            condition: condition(rest, &pairs)?,
        };
        let places = (at + 1, at + 1 + left.size());
        let (build, build_at, other, other_at, side) = if *build_left {
            (left, places.0, right, places.1, Built::Left)
        } else {
            (right, places.1, left, places.0, Built::Right)
        };
        let keys = |side: Built| -> Vec<usize> {
            on.iter()
                .map(|on| if side == Built::Left { on.0 } else { on.1 })
                .collect()
        };
        let built = self.flow(build, build_at)?;
        let own = Arc::clone(&built.schema);
        let kept = self.hold(built.parts, &step.space)?;
        let count: u64 = kept.iter().map(Kept::count).sum();
        step.seen
            .rows_in
            .fetch_add(count, std::sync::atomic::Ordering::Relaxed);
        // Without rows on this side, the other one doesn't need to be read.
        let nothing = count == 0
            && match how {
                How::Inner | How::Semi => true,
                How::Left | How::Anti => side == Built::Left,
                How::Right => side == Built::Right,
                How::Full => false,
            };
        if nothing {
            return Ok(Flow::new(output, Vec::new()));
        }
        let kept = match self.lookup(&join, side, kept, &other.schema(), &own, step)? {
            Ok(lookup) => {
                let from = self.flow(other, other_at)?;
                return self.pass(from, lookup, step, output);
            }
            Err(kept) => kept,
        };
        // Neither fits: both are divided by key, and each pair of parts is joined alone.
        let other = self.flow(other, other_at)?;
        let theirs = Arc::clone(&other.schema);
        let (mine, others) = if on.is_empty() {
            let others = self.hold(other.parts, &step.space)?;
            (vec![kept], vec![others])
        } else {
            let again = kept
                .into_iter()
                .map(|kept| Box::new(move || kept.read()) as Task<Rows>)
                .collect();
            let mine = self.spread(again, &keys(side), true, &step.space)?;
            let otherwise = if side == Built::Left {
                Built::Right
            } else {
                Built::Left
            };
            let others = self.spread(other.parts, &keys(otherwise), true, &step.space)?;
            let parts = |spread| match spread {
                Spread::Parts(parts) => parts,
                Spread::Whole(kept) => vec![kept],
            };
            (parts(mine), parts(others))
        };
        let parts = mine
            .into_iter()
            .zip(others)
            .map(|(mine, others)| {
                let (mine, others) = (read_all(mine, &own), read_all(others, &theirs));
                let (join, step, space, output) = (
                    join.clone(),
                    Arc::clone(step),
                    space.clone(),
                    Arc::clone(&output),
                );
                Box::new(move || {
                    let others = step.enter(others);
                    let (left, right) = match side {
                        Built::Left => (mine, others),
                        Built::Right => (others, mine),
                    };
                    step.open(|| conform(join.run(left, right, &space)?, &output))
                }) as Task<Rows>
            })
            .collect();
        Ok(Flow::new(output, parts))
    }

    /// Puts one side of a join in memory. Gives it back when it doesn't fit.
    fn lookup(
        &self,
        join: &Join,
        side: Built,
        kept: Vec<Kept>,
        other: &SchemaRef,
        own: &SchemaRef,
        step: &Arc<Step>,
    ) -> Result<std::result::Result<Lookup, Vec<Kept>>> {
        let mut batches = Vec::new();
        for one in &kept {
            match one.batches() {
                Some(some) => batches.extend(some.iter().cloned()),
                None => return Ok(Err(kept)),
            }
        }
        let made = step.time(|| join.lookup(side, batches, other, own, &step.space.space))?;
        Ok(made.map_err(|_| kept))
    }

    /// Joins the parts of one side with the other one, which is in memory.
    fn pass(
        &self,
        from: Flow,
        lookup: Lookup,
        step: &Arc<Step>,
        output: SchemaRef,
    ) -> Result<Flow> {
        let passing = lookup.clone();
        let passed = self.each(from, step, Arc::clone(&output), move |rows| {
            passing.pass(rows)
        });
        if !lookup.owes() {
            return Ok(passed);
        }
        // Rows without a match are known when all the others have passed.
        let kept = self.hold(passed.parts, &step.space)?;
        let mut parts: Vec<Task<Rows>> = kept
            .into_iter()
            .map(|kept| Box::new(move || kept.read()) as Task<Rows>)
            .collect();
        let (step, same) = (Arc::clone(step), Arc::clone(&output));
        parts.push(Box::new(move || {
            step.open(|| conform(lookup.rest(), &same))
        }));
        Ok(Flow::new(output, parts))
    }
}

fn column_of(expr: &Expr) -> usize {
    match expr.kind {
        nabedra_protocol::check::Kind::Column(at) => at,
        _ => unreachable!("the optimizer calculates keys before the join"),
    }
}

fn condition(rest: &[Expr], pairs: &[Column]) -> Result<Option<operators::Condition>> {
    let Some(all) = both(rest.to_vec()) else {
        return Ok(None);
    };
    let name = super::expression::describe(&all, pairs);
    let bound = engine(&in_turn(rest).unwrap_or(all)).bind(&schema(pairs))?;
    Ok(Some(Arc::new(move |batch: &RecordBatch| {
        let met = bound.matches(batch).map_err(|error| named(error, &name))?;
        Ok(BooleanArray::new(met, None))
    })))
}

/// The states of a total for some rows. They are not rows of the result, so only its time counts.
fn partial(total: &Total, rows: Rows, step: &Arc<Step>) -> Result<Rows> {
    let rows = step.enter(rows);
    let mut states = step.time(|| total.partial(rows, &step.space.space))?;
    let (schema, step) = (Arc::clone(states.schema()), Arc::clone(step));
    Ok(Rows::new(
        schema,
        std::iter::from_fn(move || step.time(|| states.next())),
    ))
}

/// The parts of this worker and of others in the order of their files, which decides that of the rows.
fn in_order(
    own: impl Iterator<Item = (usize, Task<Rows>)>,
    given: Vec<(usize, Task<Rows>)>,
) -> (Vec<usize>, Vec<Task<Rows>>) {
    let mut all: Vec<_> = own.chain(given).collect();
    all.sort_by_key(|(file, _)| *file);
    all.into_iter().unzip()
}

/// Rows that start with the first batch that is asked for. Until then they hold no file, so other steps
/// can wait for the memory of one.
fn when_asked(schema: SchemaRef, part: Task<Rows>) -> Rows {
    let mut part = Some(part);
    let mut rows = None;
    Rows::new(
        schema,
        std::iter::from_fn(move || {
            if let Some(part) = part.take() {
                match part() {
                    Ok(started) => rows = Some(started),
                    Err(error) => return Some(Err(error)),
                }
            }
            rows.as_mut()?.next()
        }),
    )
}

/// Parts one after the other, so that there are at most this many.
fn chains(parts: Vec<Task<Rows>>, most: usize) -> Vec<Task<Rows>> {
    if parts.len() <= most {
        return parts;
    }
    let count = parts.len();
    let mut left = parts.into_iter();
    (0..most)
        .map(|index| {
            let size = count * (index + 1) / most - count * index / most;
            let mut some: std::collections::VecDeque<_> = left.by_ref().take(size).collect();
            Box::new(move || {
                let first = some.pop_front().expect("each chain has a part")()?;
                let schema = Arc::clone(first.schema());
                let mut now = first;
                Ok(Rows::new(
                    schema,
                    std::iter::from_fn(move || {
                        loop {
                            if let Some(next) = now.next() {
                                return Some(next);
                            }
                            match some.pop_front()?() {
                                Ok(next) => now = next,
                                Err(error) => {
                                    some.clear();
                                    return Some(Err(error));
                                }
                            }
                        }
                    }),
                ))
            }) as Task<Rows>
        })
        .collect()
}

pub(super) fn keep(rows: Rows, space: &StepSpace, stop: &Stop) -> Result<Kept> {
    let mut keeper = Keeper::new(rows.schema(), &space.space);
    for batch in rows {
        stop.check()?;
        keeper.push(batch?)?;
    }
    keeper.finish()
}

fn spread_one(
    rows: Rows,
    keys: &[usize],
    always: bool,
    space: &StepSpace,
    stop: &Stop,
) -> Result<Spread> {
    let schema = Arc::clone(rows.schema());
    let new = || Keeper::new(&schema, &space.space);
    let mut whole = new();
    let mut parts: Vec<Keeper> = Vec::new();
    if always {
        parts.extend((0..SPREAD).map(|_| new()));
    }
    let mut count = 0;
    for batch in rows {
        stop.check()?;
        let batch = batch?;
        count += batch.num_rows() as u64;
        if parts.is_empty() {
            whole.push(batch)?;
            if count > TOGETHER && !keys.is_empty() {
                parts.extend((0..SPREAD).map(|_| new()));
                let before = std::mem::replace(&mut whole, new()).finish()?;
                for batch in before.read()? {
                    push_divided(&mut parts, &batch?, keys)?;
                }
            }
        } else {
            push_divided(&mut parts, &batch, keys)?;
        }
    }
    if parts.is_empty() {
        return Ok(Spread::Whole(vec![whole.finish()?]));
    }
    let parts = parts.into_iter().map(|part| Ok(vec![part.finish()?]));
    Ok(Spread::Parts(parts.collect::<Result<_>>()?))
}

fn push_divided(parts: &mut [Keeper], batch: &RecordBatch, keys: &[usize]) -> Result<()> {
    for (part, some) in parts.iter_mut().zip(divide(batch, keys, SPREAD)?) {
        if some.num_rows() > 0 {
            part.push(some)?;
        }
    }
    Ok(())
}

/// The rows of kept parts, one part after the other. Each is given back once it was read.
fn read_all(kept: Vec<Kept>, schema: &SchemaRef) -> Rows {
    Rows::new(Arc::clone(schema), chain(kept.into_iter().map(Ok)))
}

fn chain(kept: impl Iterator<Item = Result<Kept>>) -> impl Iterator<Item = Result<RecordBatch>> {
    let mut kept = kept;
    let mut now: Option<Rows> = None;
    std::iter::from_fn(move || {
        loop {
            if let Some(next) = now.as_mut().and_then(Iterator::next) {
                return Some(next);
            }
            match kept.next()?.and_then(|kept| kept.read()) {
                Ok(rows) => now = Some(rows),
                Err(error) => return Some(Err(error)),
            }
        }
    })
}

fn project(rows: Rows, bound: Arc<Vec<(String, Bound)>>, schema: SchemaRef) -> Rows {
    let same = Arc::clone(&schema);
    Rows::new(
        schema,
        rows.map(move |batch| {
            let batch = batch?;
            let columns = bound
                .iter()
                .map(|(name, one)| one.evaluate(&batch).map_err(|error| named(error, name)))
                .collect::<Result<Vec<_>>>()?;
            made(&same, columns, batch.num_rows())
        }),
    )
}

fn made(
    schema: &SchemaRef,
    columns: Vec<arrow_array::ArrayRef>,
    rows: usize,
) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &options,
    )?)
}

/// The same rows under the names and types that the plan gives them. Only what a type says about empty
/// values can differ.
fn conform(rows: Rows, schema: &SchemaRef) -> Result<Rows> {
    if rows.schema() == schema {
        return Ok(rows);
    }
    let casts = rows
        .schema()
        .fields()
        .iter()
        .zip(schema.fields())
        .enumerate()
        .map(|(at, (given, wanted))| {
            if given.data_type() == wanted.data_type() {
                return Ok(None);
            }
            let cast = Engine::Cast {
                value: Box::new(Engine::Column(at)),
                to: wanted.data_type().clone(),
            };
            cast.bind(rows.schema()).map(Some)
        })
        .collect::<Result<Vec<_>>>()?;
    if rows.schema().fields().len() != schema.fields().len() {
        return Err(Error::Type(
            "a step gave other columns than its plan says".into(),
        ));
    }
    let same = Arc::clone(schema);
    Ok(Rows::new(
        Arc::clone(schema),
        rows.map(move |batch| {
            let batch = batch?;
            let columns = casts
                .iter()
                .enumerate()
                .map(|(at, cast)| match cast {
                    Some(cast) => cast.evaluate(&batch),
                    None => Ok(Arc::clone(batch.column(at))),
                })
                .collect::<Result<_>>()?;
            made(&same, columns, batch.num_rows())
        }),
    ))
}

impl Tree {
    /// Whether every row it gives comes from one row of one table, in the order of the table.
    pub fn row_by_row(&self) -> bool {
        match &self.node {
            Node::Scan { .. } => true,
            Node::Filter { from, .. } | Node::Project { from, .. } | Node::Explode { from, .. } => {
                from.row_by_row()
            }
            _ => false,
        }
    }

    /// How many steps it has.
    pub fn size(&self) -> usize {
        1 + self.inputs().into_iter().map(Tree::size).sum::<usize>()
    }
}
