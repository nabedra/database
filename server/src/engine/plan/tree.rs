//! The work of a query as a tree: what each step takes its rows from. It starts as the user wrote it,
//! and `optimize` changes it.
use super::expression::{all_columns, cast, column, describe, engine, every, moved, reads, total};
use crate::columns::data_type;
use crate::protocol::ColumnType;
use arrow_schema::{Field, Schema, SchemaRef};
use nabedra_columnar::operators::{
    By, Function as Total, How, Last as Frame, Over as Ranked, WindowFunction,
};
use nabedra_protocol::{
    check::{Column, Expr, Kind, TypedOperation, TypedOrder, TypedPlan},
    functions::Function,
    plan::{JoinKind, Last, Source},
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, sync::Arc};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) struct Tree {
    pub node: Node,
    /// What it gives.
    pub columns: Vec<Column>,
}

/// Other workers do the steps that look at one file, so only those are written for them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(super) enum Node {
    /// Some columns of a table, and of its rows those that meet every condition.
    Scan {
        table: Uuid,
        /// The table's columns to read. Conditions see these.
        read: Vec<usize>,
        all: Vec<Expr>,
        /// Which of `read` are given.
        keep: Vec<usize>,
    },
    Filter {
        from: Box<Tree>,
        all: Vec<Expr>,
    },
    Project {
        from: Box<Tree>,
        exprs: Vec<Expr>,
    },
    #[serde(skip)]
    Join {
        left: Box<Tree>,
        right: Box<Tree>,
        /// Values of the left and of the right that have to be equal, each over its own columns.
        on: Vec<(Expr, Expr)>,
        /// What else a pair has to meet, over the left columns and then the right ones.
        rest: Vec<Expr>,
        how: How,
        /// Which side goes in memory.
        build_left: bool,
    },
    Total {
        from: Box<Tree>,
        keys: Vec<usize>,
        functions: Vec<(String, Total)>,
    },
    #[serde(skip)]
    Window {
        from: Box<Tree>,
        per: Vec<usize>,
        order: Vec<By>,
        functions: Vec<Ranked>,
    },
    Sort {
        from: Box<Tree>,
        by: Vec<By>,
        limit: Option<usize>,
    },
    #[serde(skip)]
    Limit {
        from: Box<Tree>,
        rows: usize,
        skip: usize,
        per: Vec<usize>,
    },
    #[serde(skip)]
    Union {
        left: Box<Tree>,
        right: Box<Tree>,
    },
    Explode {
        from: Box<Tree>,
        column: usize,
    },
}

pub(super) fn schema(columns: &[Column]) -> SchemaRef {
    Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| Field::new(&column.name, data_type(&column.ty), column.nullable))
            .collect::<Vec<_>>(),
    ))
}

impl Tree {
    pub fn schema(&self) -> SchemaRef {
        schema(&self.columns)
    }

    pub fn inputs(&self) -> Vec<&Tree> {
        match &self.node {
            Node::Scan { .. } => Vec::new(),
            Node::Join { left, right, .. } | Node::Union { left, right } => vec![left, right],
            Node::Filter { from, .. }
            | Node::Project { from, .. }
            | Node::Total { from, .. }
            | Node::Window { from, .. }
            | Node::Sort { from, .. }
            | Node::Limit { from, .. }
            | Node::Explode { from, .. } => vec![from],
        }
    }

    pub fn filter(self, all: Vec<Expr>) -> Self {
        if all.is_empty() {
            return self;
        }
        Self {
            columns: self.columns.clone(),
            node: Node::Filter {
                from: Box::new(self),
                all,
            },
        }
    }

    pub fn project(self, columns: Vec<(Expr, Column)>) -> Self {
        let (exprs, columns) = columns.into_iter().unzip();
        Self {
            columns,
            node: Node::Project {
                from: Box::new(self),
                exprs,
            },
        }
    }

    /// Some of its columns.
    pub fn pick(self, places: impl IntoIterator<Item = usize>) -> Self {
        let columns = places
            .into_iter()
            .map(|at| (column(at, &self.columns[at]), self.columns[at].clone()))
            .collect();
        self.project(columns)
    }

    pub fn join(self, right: Self, on: Vec<(Expr, Expr)>, rest: Vec<Expr>, how: How) -> Self {
        let empty = |columns: &[Column], empty: bool| -> Vec<Column> {
            let mut columns = columns.to_vec();
            columns
                .iter_mut()
                .for_each(|column| column.nullable |= empty);
            columns
        };
        let mut columns = empty(&self.columns, matches!(how, How::Right | How::Full));
        if !matches!(how, How::Semi | How::Anti) {
            columns.extend(empty(&right.columns, matches!(how, How::Left | How::Full)));
        }
        Self {
            columns,
            node: Node::Join {
                left: Box::new(self),
                right: Box::new(right),
                on,
                rest,
                how,
                build_left: false,
            },
        }
    }
}

/// The columns of a tree and what is calculated next to them, each once.
pub(super) struct Wider {
    from: Tree,
    exprs: Vec<Expr>,
    columns: Vec<Column>,
    /// Whether anything was added to the columns of the tree.
    added: bool,
}

impl Wider {
    pub fn new(from: Tree) -> Self {
        Self {
            exprs: all_columns(&from.columns),
            columns: from.columns.clone(),
            from,
            added: false,
        }
    }

    /// Only what is asked for.
    pub fn empty(from: Tree) -> Self {
        Self {
            from,
            exprs: Vec::new(),
            columns: Vec::new(),
            added: true,
        }
    }

    pub fn place(&mut self, expr: &Expr) -> usize {
        let same = |known: &Expr| {
            known == expr
                || matches!((&known.kind, &expr.kind), (Kind::Column(a), Kind::Column(b)) if a == b)
        };
        if let Some(at) = self.exprs.iter().position(same) {
            return at;
        }
        self.columns.push(Column {
            name: describe(expr, &self.from.columns),
            ty: expr.ty.clone(),
            nullable: expr.nullable,
        });
        self.exprs.push(expr.clone());
        self.added = true;
        self.exprs.len() - 1
    }

    pub fn orders(&mut self, orders: &[TypedOrder]) -> Vec<By> {
        orders
            .iter()
            .map(|order| By {
                column: self.place(&order.by),
                descending: order.descending,
                nulls_first: order.empty_first,
            })
            .collect()
    }

    pub fn finish(self) -> Tree {
        if !self.added {
            return self.from;
        }
        self.from
            .project(self.exprs.into_iter().zip(self.columns).collect())
    }
}

/// The tree of a plan, step by step as it was written.
pub(super) fn grow(plan: &TypedPlan) -> Tree {
    let table = match &plan.from {
        Source::Table(table) => *table,
        Source::Files(files) => crate::engine::files::id_of(files),
    };
    let everything: Vec<usize> = (0..plan.columns.len()).collect();
    let mut tree = Tree {
        node: Node::Scan {
            table,
            read: everything.clone(),
            all: Vec::new(),
            keep: everything,
        },
        columns: plan.columns.clone(),
    };
    for step in &plan.steps {
        let width = tree.columns.len();
        tree = match &step.operation {
            TypedOperation::Where(conditions) => {
                let mut all = Vec::new();
                conditions.iter().for_each(|one| every(one, &mut all));
                tree.filter(all)
            }
            TypedOperation::Select(exprs) => select(tree, exprs, &step.columns),
            TypedOperation::Total {
                groups,
                totals,
                columns,
            } => {
                let mut wider = Wider::empty(tree);
                let keys: Vec<_> = groups.iter().map(|group| wider.place(group)).collect();
                let names: Vec<_> = totals
                    .iter()
                    .map(|one| describe(one, &wider.from.columns))
                    .collect();
                // An error in a total is told with the column of the user that shows it.
                let shown = |at: usize| {
                    let shows = columns
                        .iter()
                        .position(|one| reads(one).contains(&(keys.len() + at)));
                    shows.map_or_else(|| names[at].clone(), |at| step.columns[at].name.clone())
                };
                let functions: Vec<_> = totals
                    .iter()
                    .enumerate()
                    .map(|(at, one)| (shown(at), total(one, |argument| wider.place(argument))))
                    .collect();
                let from = wider.finish();
                let mut given: Vec<_> = keys.iter().map(|key| from.columns[*key].clone()).collect();
                given.extend(totals.iter().zip(names).map(|(one, name)| Column {
                    name,
                    ty: one.ty.clone(),
                    nullable: one.nullable,
                }));
                Tree {
                    node: Node::Total {
                        from: Box::new(from),
                        keys,
                        functions,
                    },
                    columns: given,
                }
                .project(columns.iter().cloned().zip(step.columns.clone()).collect())
            }
            TypedOperation::Join { with, on, how } => {
                let how = match how {
                    JoinKind::Inner => How::Inner,
                    JoinKind::Left => How::Left,
                    JoinKind::Right => How::Right,
                    JoinKind::Full => How::Full,
                    JoinKind::Semi => How::Semi,
                    JoinKind::Anti => How::Anti,
                };
                let (keys, rest) = split_condition(on, width);
                tree.join(grow(with), keys, rest, how)
            }
            TypedOperation::Sort(orders) => {
                let mut wider = Wider::new(tree);
                let by = wider.orders(orders);
                let from = wider.finish();
                Tree {
                    columns: from.columns.clone(),
                    node: Node::Sort {
                        from: Box::new(from),
                        by,
                        limit: None,
                    },
                }
                .pick(0..width)
            }
            TypedOperation::Limit { rows, skip, per } => {
                let mut wider = Wider::new(tree);
                let per = per.iter().map(|one| wider.place(one)).collect();
                let from = wider.finish();
                let whole = |rows: &u64| usize::try_from(*rows).unwrap_or(usize::MAX);
                Tree {
                    columns: from.columns.clone(),
                    node: Node::Limit {
                        from: Box::new(from),
                        rows: whole(rows),
                        skip: whole(skip),
                        per,
                    },
                }
                .pick(0..width)
            }
            TypedOperation::Distinct => distinct(tree),
            TypedOperation::Union(with) => {
                let same = |tree: Tree| {
                    if tree
                        .columns
                        .iter()
                        .zip(&step.columns)
                        .all(|(a, b)| a.ty == b.ty)
                    {
                        return tree;
                    }
                    let columns = all_columns(&tree.columns)
                        .into_iter()
                        .zip(&step.columns)
                        .map(|(expr, column)| (cast(expr, &column.ty), column.clone()))
                        .collect();
                    tree.project(columns)
                };
                Tree {
                    node: Node::Union {
                        left: Box::new(same(tree)),
                        right: Box::new(same(grow(with))),
                    },
                    columns: step.columns.clone(),
                }
            }
            TypedOperation::Explode(at) => Tree {
                node: Node::Explode {
                    from: Box::new(tree),
                    column: *at,
                },
                columns: step.columns.clone(),
            },
        };
    }
    tree
}

pub(super) fn distinct(from: Tree) -> Tree {
    Tree {
        columns: from.columns.clone(),
        node: Node::Total {
            keys: (0..from.columns.len()).collect(),
            from: Box::new(from),
            functions: Vec::new(),
        },
    }
}

/// The number of rows, as one row of one column.
pub(super) fn count(from: Tree) -> Tree {
    Tree {
        node: Node::Total {
            from: Box::new(from),
            keys: Vec::new(),
            functions: vec![("count".into(), Total::CountRows)],
        },
        columns: vec![Column {
            name: "count".into(),
            ty: ColumnType::Int64,
            nullable: false,
        }],
    }
}

/// A `select` without totals. Values over other rows are calculated first, those with the same groups
/// and order together.
fn select(tree: Tree, exprs: &[Expr], columns: &[Column]) -> Tree {
    let mut overs: Vec<&Expr> = Vec::new();
    exprs.iter().for_each(|expr| find_overs(expr, &mut overs));
    if overs.is_empty() {
        return tree.project(exprs.iter().cloned().zip(columns.to_vec()).collect());
    }
    let mut wider = Wider::new(tree);
    let mut windows: Vec<(Vec<usize>, Vec<By>, Vec<Ranked>)> = Vec::new();
    // For each `over`, its window and its place there.
    let mut found = Vec::new();
    let mut names = Vec::new();
    for over in &overs {
        let Kind::Over {
            total: one,
            per,
            order,
            last,
        } = &over.kind
        else {
            unreachable!("only these were collected");
        };
        let per: Vec<usize> = per.iter().map(|one| wider.place(one)).collect();
        let order = wider.orders(order);
        names.push(describe(over, &wider.from.columns));
        let shows = exprs.iter().position(|expr| {
            let mut within = Vec::new();
            find_overs(expr, &mut within);
            within.contains(over)
        });
        let ranked = Ranked {
            name: columns[shows.expect("each came from a column")]
                .name
                .clone(),
            function: ranked(one, &mut wider),
            last: last.map(|last| match last {
                Last::Rows(rows) => Frame::Rows(usize::try_from(rows).unwrap_or(usize::MAX)),
                Last::Seconds(seconds) => {
                    Frame::Seconds(i64::try_from(seconds).unwrap_or(i64::MAX))
                }
            }),
        };
        let at = windows
            .iter()
            .position(|window| window.0 == per && window.1 == order)
            .unwrap_or_else(|| {
                windows.push((per, order, Vec::new()));
                windows.len() - 1
            });
        windows[at].2.push(ranked);
        found.push((at, windows[at].2.len() - 1));
    }
    let mut tree = wider.finish();
    let mut starts = Vec::new();
    for (at, (per, order, functions)) in windows.into_iter().enumerate() {
        starts.push(tree.columns.len());
        let mut given = tree.columns.clone();
        given.extend((0..functions.len()).map(|index| {
            let over = found
                .iter()
                .position(|place| *place == (at, index))
                .expect("each came from an over");
            Column {
                name: names[over].clone(),
                ty: overs[over].ty.clone(),
                nullable: overs[over].nullable,
            }
        }));
        tree = Tree {
            node: Node::Window {
                from: Box::new(tree),
                per,
                order,
                functions,
            },
            columns: given,
        };
    }
    let placed = |part: &Expr| {
        let over = overs.iter().position(|over| *over == part)?;
        let (window, index) = found[over];
        let at = starts[window] + index;
        Some(column(at, &tree.columns[at]))
    };
    let exprs: Vec<_> = exprs
        .iter()
        .map(|expr| super::expression::change(expr, &placed))
        .collect();
    tree.project(exprs.into_iter().zip(columns.to_vec()).collect())
}

fn find_overs<'a>(expr: &'a Expr, found: &mut Vec<&'a Expr>) {
    match &expr.kind {
        Kind::Over { .. } if !found.contains(&expr) => found.push(expr),
        Kind::Cast(value) => find_overs(value, found),
        Kind::Call { arguments, .. } => arguments.iter().for_each(|one| find_overs(one, found)),
        _ => {}
    }
}

fn ranked(expr: &Expr, wider: &mut Wider) -> WindowFunction {
    let Kind::Call {
        function,
        arguments,
        options,
    } = &expr.kind
    else {
        unreachable!("the checker refuses anything else in an over");
    };
    let number = options
        .number
        .and_then(|number| usize::try_from(number).ok());
    let mut place = |at: usize| wider.place(&arguments[at]);
    match function {
        Function::RowNumber => WindowFunction::RowNumber,
        Function::Rank => WindowFunction::Rank,
        Function::DenseRank => WindowFunction::DenseRank,
        Function::Buckets => WindowFunction::Buckets(number.unwrap_or(1)),
        Function::Previous => WindowFunction::Previous {
            column: place(0),
            rows: number.unwrap_or(1),
            default: (arguments.len() > 1).then(|| place(1)),
        },
        Function::Next => WindowFunction::Next {
            column: place(0),
            rows: number.unwrap_or(1),
            default: (arguments.len() > 1).then(|| place(1)),
        },
        Function::First => WindowFunction::First(place(0)),
        Function::Last => WindowFunction::Last(place(0)),
        _ => WindowFunction::Total(total(expr, |argument| wider.place(argument))),
    }
}

/// The equal values of the two sides, and the rest of the condition of a join.
pub(super) fn split_condition(on: &Expr, width: usize) -> (Vec<(Expr, Expr)>, Vec<Expr>) {
    let mut all = Vec::new();
    every(on, &mut all);
    let (mut keys, mut rest) = (Vec::new(), Vec::new());
    for one in all {
        match equal_sides(&one, &|at| usize::from(at >= width)) {
            Some((left, right)) => keys.push((left, moved(&right, |at| at - width))),
            None => rest.push(one),
        }
    }
    (keys, rest)
}

/// The two sides of an `=`, that of place 0 first, when each reads columns of one place only and both
/// can have the same type without losing digits.
pub(super) fn equal_sides(one: &Expr, place: &impl Fn(usize) -> usize) -> Option<(Expr, Expr)> {
    let Kind::Call {
        function: Function::Eq,
        arguments,
        ..
    } = &one.kind
    else {
        return None;
    };
    let [a, b] = arguments.as_slice() else {
        return None;
    };
    let only = |expr: &Expr| {
        let places: BTreeSet<_> = reads(expr).into_iter().map(place).collect();
        (places.len() == 1).then(|| places.into_iter().next())?
    };
    let (first, second) = (only(a)?, only(b)?);
    if first == second {
        return None;
    }
    let ty = same_type(&a.ty, &b.ty)?;
    let (a, b) = (cast(a.clone(), &ty), cast(b.clone(), &ty));
    Some(if first < second { (a, b) } else { (b, a) })
}

fn same_type(a: &ColumnType, b: &ColumnType) -> Option<ColumnType> {
    if a == b {
        return Some(a.clone());
    }
    let size = |ty: &ColumnType| {
        Some(match ty {
            ColumnType::Decimal { digits, scale } => (*digits, *scale),
            ColumnType::Int64 => (20, 0),
            ColumnType::Int32 => (10, 0),
            ColumnType::Int16 => (5, 0),
            ColumnType::Int8 => (3, 0),
            _ => return None,
        })
    };
    let ((p1, s1), (p2, s2)) = (size(a)?, size(b)?);
    let scale = s1.max(s2);
    let digits = (p1 - s1).max(p2 - s2) + scale;
    (digits <= 38).then_some(ColumnType::Decimal { digits, scale })
}

/// The columns as the engine sees them, for messages and for binding.
pub(super) fn bind(
    exprs: &[Expr],
    columns: &[Column],
) -> nabedra_columnar::Result<Vec<nabedra_columnar::functions::Bound>> {
    let schema = schema(columns);
    exprs
        .iter()
        .map(|expr| {
            // The engine's type can have fewer digits, or another name for the items of a list.
            let to = crate::columns::data_type(&expr.ty);
            let value = Box::new(engine(expr));
            nabedra_columnar::functions::Expr::Cast { value, to }.bind(&schema)
        })
        .collect()
}
