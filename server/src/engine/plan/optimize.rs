//! The same rows for less work: conditions go down to where the rows come from, joins are done in the
//! order that keeps them small, and columns that nobody needs are not read.
//!
//! What it decides depends on the plan and the sizes of the tables only, so every worker decides the
//! same, and so does the one that repeats a query after a failure.
use super::{
    expression::{
        all_columns, both, call, can_fail, change, early, moved, needs_a_value, reads, reads_all,
        replace, weight,
    },
    tree::{Node, Tree, Wider, equal_sides},
};
use crate::protocol::ColumnType;
use nabedra_columnar::operators::{By, Function as Total, How, WindowFunction};
use nabedra_protocol::{
    check::{Column, Expr, Kind},
    functions::{Function, Section},
};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// How large the tables are, by their index.
#[derive(Debug, Clone, Default)]
pub(super) struct Sizes {
    pub rows: BTreeMap<Uuid, u64>,
    /// The place of the column whose values never repeat.
    pub keys: BTreeMap<Uuid, usize>,
}

pub(super) fn optimize(tree: Tree, sizes: &Sizes) -> Tree {
    let wanted = tree.columns.clone();
    let tree = push(tree, Vec::new());
    let tree = unsorted(tree, true);
    let tree = sizes.reorder(tree);
    let tree = lengths(first_rows(settle(tree)));
    let need: BTreeSet<usize> = (0..wanted.len()).collect();
    let mut tree = exact(prune(tree, &need), &need);
    tree.columns = wanted;
    sizes.sides(tree)
}

impl Tree {
    fn each_input(mut self, mut change: impl FnMut(Tree) -> Tree) -> Self {
        let mut on = |from: &mut Box<Tree>| {
            let hole = Tree {
                node: Node::Scan {
                    table: Uuid::nil(),
                    read: Vec::new(),
                    all: Vec::new(),
                    keep: Vec::new(),
                },
                columns: Vec::new(),
            };
            let taken = std::mem::replace(from.as_mut(), hole);
            **from = change(taken);
        };
        match &mut self.node {
            Node::Scan { .. } => {}
            Node::Join { left, right, .. } | Node::Union { left, right } => {
                on(left);
                on(right);
            }
            Node::Filter { from, .. }
            | Node::Project { from, .. }
            | Node::Total { from, .. }
            | Node::Window { from, .. }
            | Node::Sort { from, .. }
            | Node::Limit { from, .. }
            | Node::Explode { from, .. } => on(from),
        }
        self
    }
}

/// Takes the conditions that make `go` true out of `all`.
fn part(all: &mut Vec<Expr>, go: impl Fn(&Expr) -> bool) -> Vec<Expr> {
    let (gone, kept) = std::mem::take(all).into_iter().partition(go);
    *all = kept;
    gone
}

/// The conditions that make `go` true, for the rows before a step that takes rows away. One that can
/// fail could fail for such a row, so it stays and only its early form goes. A row it is false for is
/// still gone before the step, with every error that calculating something else of it would give.
fn lower(all: &mut Vec<Expr>, go: impl Fn(&Expr) -> bool) -> Vec<Expr> {
    let failing = all.iter().filter(|one| can_fail(one) && go(one));
    let failing: Vec<_> = failing.map(early).collect();
    let mut gone = part(all, |one| !can_fail(one) && go(one));
    gone.extend(failing);
    gone
}

/// Puts conditions after others, each once: a step that is pushed twice sends its early ones twice.
fn add(own: &mut Vec<Expr>, all: Vec<Expr>) {
    for one in all {
        if !own.contains(&one) {
            own.push(one);
        }
    }
}

/// The conditions that can't fail first, so that a row one of them takes away has no error.
fn safest(mut all: Vec<Expr>) -> Vec<Expr> {
    all.sort_by_cached_key(can_fail);
    all
}

/// Moves conditions as far down as they keep their meaning.
fn push(tree: Tree, mut all: Vec<Expr>) -> Tree {
    let Tree { node, columns } = tree;
    match node {
        Node::Scan {
            table,
            read,
            all: mut own,
            keep,
        } => {
            add(&mut own, all);
            Tree {
                node: Node::Scan {
                    table,
                    read,
                    all: safest(own),
                    keep,
                },
                columns,
            }
        }
        Node::Filter { from, all: mut own } => {
            add(&mut own, all);
            push(*from, own)
        }
        Node::Project { from, exprs } => {
            let all = all
                .iter()
                .map(|one| replace(one, &|at| exprs[at].clone()))
                .collect();
            Tree {
                node: Node::Project {
                    from: Box::new(push(*from, all)),
                    exprs,
                },
                columns,
            }
        }
        Node::Join {
            left,
            right,
            on,
            rest,
            how,
            ..
        } => push_join(*left, *right, on, rest, how, all),
        Node::Total {
            from,
            keys,
            functions,
        } => {
            let down = lower(&mut all, |one| {
                !keys.is_empty() && reads(one).iter().all(|at| *at < keys.len())
            });
            let down = down.iter().map(|one| moved(one, |at| keys[at])).collect();
            Tree {
                node: Node::Total {
                    from: Box::new(push(*from, down)),
                    keys,
                    functions,
                },
                columns,
            }
            .filter(safest(all))
        }
        Node::Window {
            from,
            per,
            order,
            functions,
        } => {
            let down = lower(&mut all, |one| reads(one).iter().all(|at| per.contains(at)));
            Tree {
                node: Node::Window {
                    from: Box::new(push(*from, down)),
                    per,
                    order,
                    functions,
                },
                columns,
            }
            .filter(safest(all))
        }
        Node::Sort { from, by, limit } => Tree {
            node: Node::Sort {
                from: Box::new(push(*from, all)),
                by,
                limit,
            },
            columns,
        },
        Node::Union { left, right } => Tree {
            node: Node::Union {
                left: Box::new(push(*left, all.clone())),
                right: Box::new(push(*right, all)),
            },
            columns,
        },
        Node::Explode { from, column } => {
            let down = lower(&mut all, |one| !reads(one).contains(&column));
            Tree {
                node: Node::Explode {
                    from: Box::new(push(*from, down)),
                    column,
                },
                columns,
            }
            .filter(safest(all))
        }
        node @ Node::Limit { .. } => Tree { node, columns }
            .each_input(|from| push(from, Vec::new()))
            .filter(safest(all)),
    }
}

fn push_join(
    left: Tree,
    right: Tree,
    mut on: Vec<(Expr, Expr)>,
    mut rest: Vec<Expr>,
    mut how: How,
    mut above: Vec<Expr>,
) -> Tree {
    let width = left.columns.len();
    let is_left = |one: &Expr| reads(one).iter().all(|at| *at < width);
    let is_right = |one: &Expr| reads(one).iter().all(|at| *at >= width);
    // A condition that an empty side can't meet leaves only the rows that found a match.
    let rejects = |above: &[Expr], side: &dyn Fn(usize) -> bool| {
        above.iter().any(|one| rejects_empty(one, side))
    };
    if matches!(how, How::Left | How::Full) && rejects(&above, &|at| at >= width) {
        how = if how == How::Left {
            How::Inner
        } else {
            How::Right
        };
    }
    if matches!(how, How::Right | How::Full) && rejects(&above, &|at| at < width) {
        how = if how == How::Right {
            How::Inner
        } else {
            How::Left
        };
    }
    let (mut to_left, mut to_right) = (Vec::new(), Vec::new());
    if matches!(how, How::Inner | How::Left | How::Semi | How::Anti) {
        to_left.extend(lower(&mut above, is_left));
    }
    if matches!(how, How::Inner | How::Right) {
        to_right.extend(lower(&mut above, is_right));
    }
    if how == How::Inner {
        rest.extend(part(&mut above, |one| !can_fail(one)));
    }
    if matches!(how, How::Inner | How::Right | How::Semi) {
        to_left.extend(lower(&mut rest, |one| {
            is_left(one) && !reads(one).is_empty()
        }));
    }
    if matches!(how, How::Inner | How::Left | How::Semi | How::Anti) {
        to_right.extend(lower(&mut rest, |one| {
            is_right(one) && !reads(one).is_empty()
        }));
    }
    rest.retain(
        |one| match equal_sides(one, &|at| usize::from(at >= width)) {
            Some((a, b)) if !can_fail(one) => {
                on.push((a, moved(&b, |at| at - width)));
                false
            }
            _ => true,
        },
    );
    // What an `or` asks of one side alone goes there too, next to the whole condition.
    if how == How::Inner {
        for one in &rest {
            to_left.extend(implied(one, &is_left));
            to_right.extend(implied(one, &is_right));
        }
    }
    let to_right = to_right
        .iter()
        .map(|one| moved(one, |at| at - width))
        .collect();
    push(left, to_left)
        .join(push(right, to_right), on, safest(rest), how)
        .filter(safest(above))
}

/// Whether a condition is never true when all these columns are empty.
fn rejects_empty(one: &Expr, side: &dyn Fn(usize) -> bool) -> bool {
    fn empty(expr: &Expr, side: &dyn Fn(usize) -> bool) -> bool {
        match &expr.kind {
            Kind::Column(at) => side(*at),
            Kind::Cast(value) => empty(value, side),
            Kind::Call {
                function,
                arguments,
                ..
            } => {
                matches!(
                    function.section(),
                    Section::Math
                        | Section::Dates
                        | Section::Text
                        | Section::Convert
                        | Section::ListsRecords
                ) && arguments.iter().any(|part| empty(part, side))
            }
            _ => false,
        }
    }
    use Function as F;
    let mut read = reads(one).into_iter().peekable();
    if read.peek().is_some() && read.all(side) && needs_a_value(one) {
        return true;
    }
    match &one.kind {
        Kind::Call {
            function: F::And,
            arguments,
            ..
        } => arguments.iter().any(|part| rejects_empty(part, side)),
        Kind::Call {
            function: F::Or,
            arguments,
            ..
        } => arguments.iter().all(|part| rejects_empty(part, side)),
        Kind::Call {
            function: F::Eq | F::Ne | F::Lt | F::Le | F::Gt | F::Ge,
            arguments,
            ..
        } => arguments.iter().any(|part| empty(part, side)),
        Kind::Call {
            function: F::Between | F::IsIn,
            arguments,
            ..
        } => empty(&arguments[0], side),
        _ => empty(one, side),
    }
}

/// What must be true of some columns for an `or` to be true.
fn implied(one: &Expr, own: &impl Fn(&Expr) -> bool) -> Option<Expr> {
    let Kind::Call {
        function: Function::Or,
        arguments,
        ..
    } = &one.kind
    else {
        return None;
    };
    let mut parts = Vec::new();
    for argument in arguments {
        let mut all = Vec::new();
        super::expression::every(argument, &mut all);
        let mine: Vec<_> = all
            .into_iter()
            .filter_map(|part| {
                if own(&part) && !reads(&part).is_empty() && !can_fail(&part) {
                    Some(part)
                } else {
                    implied(&part, own)
                }
            })
            .collect();
        parts.push(both(mine)?);
    }
    parts
        .into_iter()
        .reduce(|a, b| call(Function::Or, vec![a, b], ColumnType::Bool))
}

/// Leaves out a sort when what comes after it gives its rows in another order anyway.
fn unsorted(tree: Tree, ordered: bool) -> Tree {
    let tree = match tree {
        Tree {
            node: Node::Sort {
                from, limit: None, ..
            },
            ..
        } if !ordered => return unsorted(*from, false),
        tree => tree,
    };
    let ordered = match &tree.node {
        Node::Total { .. } | Node::Join { .. } | Node::Window { .. } | Node::Sort { .. } => false,
        Node::Limit { .. } => true,
        _ => ordered,
    };
    tree.each_input(|from| unsorted(from, ordered))
}

/// A limit goes below what keeps the rows, and a sort under it keeps only the first ones.
fn first_rows(tree: Tree) -> Tree {
    let Tree { node, columns } = tree.each_input(first_rows);
    let Node::Limit {
        from,
        rows,
        skip,
        per,
    } = node
    else {
        return Tree { node, columns };
    };
    match *from {
        Tree {
            node: Node::Project { from, exprs },
            ..
        } if per.is_empty() => {
            let inner = first_rows(Tree {
                columns: from.columns.clone(),
                node: Node::Limit {
                    from,
                    rows,
                    skip,
                    per,
                },
            });
            Tree {
                node: Node::Project {
                    from: Box::new(inner),
                    exprs,
                },
                columns,
            }
        }
        mut from => {
            if per.is_empty()
                && let Node::Sort { limit, .. } = &mut from.node
            {
                let first = rows.saturating_add(skip);
                *limit = Some(limit.map_or(first, |known| known.min(first)));
            }
            Tree {
                node: Node::Limit {
                    from: Box::new(from),
                    rows,
                    skip,
                    per,
                },
                columns,
            }
        }
    }
}

/// Calculates the keys of every join before it, so that they are columns.
fn settle(tree: Tree) -> Tree {
    let Tree { node, columns } = tree.each_input(settle);
    let Node::Join {
        left,
        right,
        on,
        rest,
        how,
        build_left,
    } = node
    else {
        return Tree { node, columns };
    };
    let (width, other) = (left.columns.len(), right.columns.len());
    let (mut a, mut b) = (Wider::new(*left), Wider::new(*right));
    let on: Vec<_> = on.iter().map(|(x, y)| (a.place(x), b.place(y))).collect();
    let (left, right) = (a.finish(), b.finish());
    let shift = left.columns.len();
    let on = on
        .into_iter()
        .map(|(x, y)| {
            (
                super::expression::column(x, &left.columns[x]),
                super::expression::column(y, &right.columns[y]),
            )
        })
        .collect();
    let to = |at: usize| if at < width { at } else { at - width + shift };
    let rest = rest.iter().map(|one| moved(one, to)).collect();
    let grew = left.columns.len() > width || right.columns.len() > other;
    let mut joined = left.join(right, on, rest, how);
    if let Node::Join {
        build_left: side, ..
    } = &mut joined.node
    {
        *side = build_left;
    }
    if !grew {
        joined.columns = columns;
        return joined;
    }
    joined.pick((0..columns.len()).map(to))
}

/// A tree whose columns are some of those it had before, and which ones.
type Pruned = (Tree, Vec<usize>);

fn exact((tree, given): Pruned, need: &BTreeSet<usize>) -> Tree {
    if given.iter().eq(need.iter()) {
        return tree;
    }
    let places: Vec<_> = need.iter().map(|old| at(&given, *old)).collect();
    merge(tree.pick(places))
}

fn at(given: &[usize], old: usize) -> usize {
    given
        .iter()
        .position(|known| *known == old)
        .expect("a needed column was kept")
}

fn chosen(columns: &[Column], places: &[usize]) -> Vec<Column> {
    places.iter().map(|at| columns[*at].clone()).collect()
}

/// Leaves only the columns in `need`, and perhaps some that a step used on the way.
fn prune(tree: Tree, need: &BTreeSet<usize>) -> Pruned {
    let Tree { node, columns } = tree;
    match node {
        Node::Scan {
            table,
            read,
            all,
            keep,
        } => {
            let used: BTreeSet<usize> = need
                .iter()
                .map(|at| keep[*at])
                .chain(reads_all(&all))
                .collect();
            let used: Vec<_> = used.into_iter().collect();
            let given: Vec<_> = need.iter().copied().collect();
            let tree = Tree {
                node: Node::Scan {
                    table,
                    read: used.iter().map(|at| read[*at]).collect(),
                    all: all
                        .iter()
                        .map(|one| moved(one, |old| at(&used, old)))
                        .collect(),
                    keep: given.iter().map(|old| at(&used, keep[*old])).collect(),
                },
                columns: chosen(&columns, &given),
            };
            (tree, given)
        }
        Node::Filter { from, all } => {
            let inner = need.iter().copied().chain(reads_all(&all)).collect();
            let (from, given) = prune(*from, &inner);
            let all = all
                .iter()
                .map(|one| moved(one, |old| at(&given, old)))
                .collect();
            (from.filter(all), given)
        }
        Node::Project { from, exprs } => {
            let given: Vec<_> = need.iter().copied().collect();
            let exprs: Vec<_> = given.iter().map(|old| exprs[*old].clone()).collect();
            let (from, inner) = prune(*from, &reads_all(&exprs));
            let exprs = exprs.iter().map(|expr| moved(expr, |old| at(&inner, old)));
            let tree = from.project(exprs.zip(chosen(&columns, &given)).collect());
            (merge(tree), given)
        }
        Node::Join {
            left,
            right,
            on,
            rest,
            how,
            ..
        } => {
            let width = left.columns.len();
            let used: BTreeSet<_> = need.iter().copied().chain(reads_all(&rest)).collect();
            let mut a: BTreeSet<_> = used.iter().copied().filter(|at| *at < width).collect();
            let mut b: BTreeSet<_> = used
                .iter()
                .filter(|at| **at >= width)
                .map(|at| at - width)
                .collect();
            a.extend(reads_all(on.iter().map(|on| &on.0)));
            b.extend(reads_all(on.iter().map(|on| &on.1)));
            let (left, right) = (exact(prune(*left, &a), &a), exact(prune(*right, &b), &b));
            let (a, b): (Vec<_>, Vec<_>) = (a.into_iter().collect(), b.into_iter().collect());
            let given: Vec<_> = a
                .iter()
                .copied()
                .chain(b.iter().map(|at| at + width))
                .collect();
            let on = on
                .iter()
                .map(|(x, y)| (moved(x, |old| at(&a, old)), moved(y, |old| at(&b, old))))
                .collect();
            let rest = rest
                .iter()
                .map(|one| moved(one, |old| at(&given, old)))
                .collect();
            let tree = left.join(right, on, rest, how);
            let given = if matches!(how, How::Semi | How::Anti) {
                a
            } else {
                given
            };
            (tree, given)
        }
        Node::Total {
            from,
            keys,
            functions,
        } => {
            let mut given: Vec<_> = (0..keys.len()).collect();
            let mut inner: BTreeSet<_> = keys.iter().copied().collect();
            let mut kept = Vec::new();
            for (index, (name, function)) in functions.into_iter().enumerate() {
                if need.contains(&(keys.len() + index)) {
                    given.push(keys.len() + index);
                    let mut function = function;
                    total_columns(&mut function, &mut |at| {
                        inner.insert(*at);
                    });
                    kept.push((name, function));
                }
            }
            let from = exact(prune(*from, &inner), &inner);
            let inner: Vec<_> = inner.into_iter().collect();
            for (_, function) in &mut kept {
                total_columns(function, &mut |old| *old = at(&inner, *old));
            }
            let tree = Tree {
                node: Node::Total {
                    from: Box::new(from),
                    keys: keys.iter().map(|old| at(&inner, *old)).collect(),
                    functions: kept,
                },
                columns: chosen(&columns, &given),
            };
            (tree, given)
        }
        Node::Window {
            from,
            per,
            order,
            functions,
        } => {
            let width = from.columns.len();
            let mut inner: BTreeSet<_> = need.iter().copied().filter(|at| *at < width).collect();
            let mut added = Vec::new();
            let mut kept = Vec::new();
            for (index, mut ranked) in functions.into_iter().enumerate() {
                if need.contains(&(width + index)) {
                    added.push(width + index);
                    window_columns(&mut ranked.function, &mut |at| {
                        inner.insert(*at);
                    });
                    kept.push(ranked);
                }
            }
            if kept.is_empty() {
                return prune(*from, &inner);
            }
            inner.extend(per.iter().chain(order.iter().map(|by| &by.column)));
            let from = exact(prune(*from, &inner), &inner);
            let inner: Vec<_> = inner.into_iter().collect();
            for ranked in &mut kept {
                window_columns(&mut ranked.function, &mut |old| *old = at(&inner, *old));
            }
            let mut given = inner.clone();
            given.extend(added);
            let tree = Tree {
                node: Node::Window {
                    from: Box::new(from),
                    per: per.iter().map(|old| at(&inner, *old)).collect(),
                    order: moved_by(&order, &inner),
                    functions: kept,
                },
                columns: chosen(&columns, &given),
            };
            (tree, given)
        }
        Node::Sort { from, by, limit } => {
            // Rows that are equal in the order are ordered by the columns that are left, so which
            // columns those are has to be decided here.
            let inner: BTreeSet<_> = need
                .iter()
                .copied()
                .chain(by.iter().map(|by| by.column))
                .collect();
            let from = exact(prune(*from, &inner), &inner);
            let given: Vec<_> = inner.into_iter().collect();
            let tree = Tree {
                node: Node::Sort {
                    from: Box::new(from),
                    by: moved_by(&by, &given),
                    limit,
                },
                columns: chosen(&columns, &given),
            };
            (tree, given)
        }
        Node::Limit {
            from,
            rows,
            skip,
            per,
        } => {
            let inner = need.iter().copied().chain(per.iter().copied()).collect();
            let (from, given) = prune(*from, &inner);
            let tree = Tree {
                columns: chosen(&columns, &given),
                node: Node::Limit {
                    from: Box::new(from),
                    rows,
                    skip,
                    per: per.iter().map(|old| at(&given, *old)).collect(),
                },
            };
            (tree, given)
        }
        Node::Union { left, right } => {
            let tree = Tree {
                node: Node::Union {
                    left: Box::new(exact(prune(*left, need), need)),
                    right: Box::new(exact(prune(*right, need), need)),
                },
                columns: chosen(&columns, &need.iter().copied().collect::<Vec<_>>()),
            };
            (tree, need.iter().copied().collect())
        }
        Node::Explode { from, column } => {
            let inner = need.iter().copied().chain([column]).collect();
            let (from, given) = prune(*from, &inner);
            let tree = Tree {
                columns: chosen(&columns, &given),
                node: Node::Explode {
                    from: Box::new(from),
                    column: at(&given, column),
                },
            };
            (tree, given)
        }
    }
}

fn moved_by(by: &[By], given: &[usize]) -> Vec<By> {
    by.iter()
        .map(|by| By {
            column: at(given, by.column),
            ..*by
        })
        .collect()
}

/// Two calculations one after the other become one, unless something would be calculated twice.
fn merge(tree: Tree) -> Tree {
    let Tree { node, columns } = tree;
    let Node::Project { from, exprs } = node else {
        return Tree { node, columns };
    };
    let same = exprs
        .iter()
        .enumerate()
        .all(|(index, expr)| matches!(expr.kind, Kind::Column(at) if at == index));
    if same && exprs.len() == from.columns.len() && columns == from.columns {
        return *from;
    }
    let from = match *from {
        Tree {
            node:
                Node::Project {
                    from: inner,
                    exprs: before,
                },
            columns: names,
        } => {
            let once = before.iter().enumerate().all(|(index, expr)| {
                weight(expr) == 0
                    || exprs.iter().map(|outer| uses(outer, index)).sum::<usize>() <= 1
            });
            if once {
                let exprs = exprs
                    .iter()
                    .map(|expr| replace(expr, &|at| before[at].clone()))
                    .collect();
                return merge(Tree {
                    node: Node::Project { from: inner, exprs },
                    columns,
                });
            }
            Tree {
                node: Node::Project {
                    from: inner,
                    exprs: before,
                },
                columns: names,
            }
        }
        from => from,
    };
    Tree {
        node: Node::Project {
            from: Box::new(from),
            exprs,
        },
        columns,
    }
}

/// Counts the values of a list when only its length is asked for, so that nobody makes the list.
fn lengths(tree: Tree) -> Tree {
    let mut tree = merge(tree.each_input(lengths));
    let Node::Project { from, exprs } = &mut tree.node else {
        return tree;
    };
    let Node::Total {
        keys, functions, ..
    } = &mut from.node
    else {
        return tree;
    };
    for (index, (_, function)) in functions.iter_mut().enumerate() {
        let (at, Total::ToList(values)) = (keys.len() + index, &*function) else {
            continue;
        };
        let used: usize = exprs.iter().map(|one| uses(one, at)).sum();
        if used == 0 || used != exprs.iter().map(|one| asks_length(one, at)).sum::<usize>() {
            continue;
        }
        // A list has no empty values, and a count doesn't count them.
        *function = Total::Count(*values);
        from.columns[at].ty = ColumnType::Int64;
        let count = super::expression::column(at, &from.columns[at]);
        let count = |part: &Expr| is_length(part, at).then(|| count.clone());
        for one in exprs.iter_mut() {
            *one = change(one, &count);
        }
    }
    tree
}

fn is_length(expr: &Expr, list: usize) -> bool {
    matches!(&expr.kind, Kind::Call { function: Function::ListLength, arguments, .. }
        if matches!(arguments[0].kind, Kind::Column(at) if at == list))
}

fn asks_length(expr: &Expr, list: usize) -> usize {
    match &expr.kind {
        _ if is_length(expr, list) => 1,
        Kind::Cast(value) => asks_length(value, list),
        Kind::Call { arguments, .. } => arguments.iter().map(|part| asks_length(part, list)).sum(),
        _ => 0,
    }
}

fn uses(expr: &Expr, column: usize) -> usize {
    match &expr.kind {
        Kind::Column(at) => usize::from(*at == column),
        Kind::Value(_) | Kind::Over { .. } => 0,
        Kind::Cast(value) | Kind::TrueIfFails(value) => uses(value, column),
        Kind::Call { arguments, .. } => arguments.iter().map(|part| uses(part, column)).sum(),
    }
}

/// Every place a total takes a column from.
pub(super) fn total_columns(function: &mut Total, each: &mut dyn FnMut(&mut usize)) {
    match function {
        Total::CountRows => {}
        Total::CountDistinct { columns, .. } => columns.iter_mut().for_each(each),
        Total::Count(column)
        | Total::Sum(column)
        | Total::Avg(column)
        | Total::Min(column)
        | Total::Max(column)
        | Total::Percentile { column, .. }
        | Total::Stddev(column)
        | Total::Variance(column)
        | Total::Any(column)
        | Total::All(column)
        | Total::ToList(column) => each(column),
        Total::Correlation(a, b) => {
            each(a);
            each(b);
        }
        Total::MinBy { value, by } | Total::MaxBy { value, by } => {
            each(value);
            each(by);
        }
    }
}

fn window_columns(function: &mut WindowFunction, each: &mut dyn FnMut(&mut usize)) {
    match function {
        WindowFunction::RowNumber
        | WindowFunction::Rank
        | WindowFunction::DenseRank
        | WindowFunction::Buckets(_) => {}
        WindowFunction::Previous {
            column, default, ..
        }
        | WindowFunction::Next {
            column, default, ..
        } => {
            each(column);
            if let Some(default) = default {
                each(default);
            }
        }
        WindowFunction::First(column) | WindowFunction::Last(column) => each(column),
        WindowFunction::Total(total) => total_columns(total, each),
    }
}

/// The part of the rows that is likely to meet a condition.
fn share(one: &Expr) -> f64 {
    use Function as F;
    let (function, arguments) = match &one.kind {
        Kind::Call {
            function,
            arguments,
            ..
        } => (function, arguments),
        Kind::TrueIfFails(condition) => return share(condition),
        _ => return 0.5,
    };
    let shares = || arguments.iter().map(share);
    match function {
        F::And => shares().product(),
        F::Or => shares().sum::<f64>().min(1.0),
        F::Not => 1.0 - share(&arguments[0]),
        F::Eq | F::SameAs => 0.05,
        F::IsIn => (0.05 * (arguments.len() - 1) as f64).min(0.5),
        F::Ne => 0.95,
        F::Between | F::Contains | F::StartsWith | F::EndsWith | F::Matches => 0.1,
        F::IsNull => 0.1,
        _ => 0.3,
    }
}

impl Sizes {
    /// About how many rows a tree gives. With `all`, how many it would without its conditions.
    pub fn rows(&self, tree: &Tree, all: bool) -> f64 {
        let met = |conditions: &[Expr]| -> f64 {
            if all {
                1.0
            } else {
                conditions.iter().map(share).product()
            }
        };
        match &tree.node {
            Node::Scan {
                table,
                read,
                all: conditions,
                ..
            } => {
                let rows = self.rows.get(table).copied().unwrap_or(0) as f64;
                let one = !all
                    && conditions.iter().any(|one| match &one.kind {
                        Kind::Call {
                            function: Function::Eq,
                            arguments,
                            ..
                        } => arguments.iter().any(|part| {
                            matches!(part.kind, Kind::Column(at) if self.keys.get(table) == Some(&read[at]))
                        }) && reads(one).len() == 1,
                        _ => false,
                    });
                if one {
                    rows.min(1.0)
                } else {
                    rows * met(conditions)
                }
            }
            Node::Filter {
                from,
                all: conditions,
            } => self.rows(from, all) * met(conditions),
            Node::Project { from, .. } | Node::Window { from, .. } => self.rows(from, all),
            Node::Join {
                left,
                right,
                on,
                rest,
                how,
                ..
            } => {
                let (l, r) = (self.rows(left, all), self.rows(right, all));
                let values = self.values(left, right, on);
                let pairs = if on.is_empty() { l * r } else { l * r / values } * met(rest);
                match how {
                    How::Inner => pairs,
                    How::Left => pairs.max(l),
                    How::Right => pairs.max(r),
                    How::Full => pairs.max(l + r),
                    How::Semi => l * (pairs / l.max(1.0)).min(1.0),
                    How::Anti => l * 0.5,
                }
            }
            Node::Total { from, keys, .. } => {
                if keys.is_empty() {
                    1.0
                } else {
                    self.rows(from, all) * 0.2
                }
            }
            Node::Sort { from, limit, .. } => {
                let rows = self.rows(from, all);
                limit.map_or(rows, |limit| rows.min(limit as f64))
            }
            Node::Limit {
                from, rows, per, ..
            } => {
                let from = self.rows(from, all);
                if per.is_empty() {
                    from.min(*rows as f64)
                } else {
                    from * 0.5
                }
            }
            Node::Union { left, right } => self.rows(left, all) + self.rows(right, all),
            Node::Explode { from, .. } => self.rows(from, all) * 4.0,
        }
    }

    /// Whether a value is a column whose values never repeat, as far as the keys of the tables tell.
    fn unique(&self, tree: &Tree, value: &Expr) -> bool {
        let Kind::Column(column) = value.kind else {
            return false;
        };
        match &tree.node {
            Node::Scan { table, read, .. } => self.keys.get(table) == Some(&read[column]),
            Node::Filter { from, .. } | Node::Sort { from, .. } | Node::Limit { from, .. } => {
                self.unique(from, value)
            }
            Node::Project { from, exprs } => self.unique(from, &exprs[column]),
            Node::Join {
                left,
                how: How::Semi | How::Anti,
                ..
            } => self.unique(left, value),
            Node::Total { keys, .. } => keys.len() == 1 && column == 0,
            _ => false,
        }
    }

    /// About how many different values two sides share in what they are joined on.
    ///
    /// When neither side is unique, such as two tables with a country, one column has far fewer values
    /// than rows. Two columns together are taken for a key of several columns.
    fn values(&self, left: &Tree, right: &Tree, on: &[(Expr, Expr)]) -> f64 {
        let fewest = self.rows(left, true).min(self.rows(right, true)).max(1.0);
        let one = matches!(on, [(a, b)] if !self.unique(left, a) && !self.unique(right, b));
        if one { fewest.sqrt() } else { fewest }
    }

    /// Chooses which side of each join goes in memory.
    fn sides(&self, tree: Tree) -> Tree {
        let mut tree = tree.each_input(|from| self.sides(from));
        if let Node::Join {
            left,
            right,
            how,
            build_left,
            ..
        } = &mut tree.node
        {
            let size = |tree: &Tree| {
                let width: f64 = tree.columns.iter().map(|column| width(&column.ty)).sum();
                self.rows(tree, false) * (width + 16.0)
            };
            let (l, r) = (size(left), size(right));
            *build_left = match how {
                How::Inner | How::Semi | How::Right | How::Full => l < r,
                // Rows without a match come last, so the others wait for them.
                How::Left | How::Anti => l * 4.0 < r,
            };
        }
        tree
    }

    /// Joins the tables of inner joins in another order than they were written, when that keeps the
    /// rows on the way fewer.
    fn reorder(&self, tree: Tree) -> Tree {
        if !is_free(&tree.node) {
            return tree.each_input(|from| self.reorder(from));
        }
        let columns = tree.columns.clone();
        let mut group = Group::default();
        let given = self.flatten(tree, &mut group);
        let (tree, places) = self.order(group);
        let exprs = given
            .iter()
            .map(|expr| moved(expr, |old| at(&places, old)))
            .zip(columns)
            .collect();
        tree.project(exprs)
    }

    /// Adds the sources of nested inner joins to a group. Gives its columns over those of the group.
    fn flatten(&self, tree: Tree, group: &mut Group) -> Vec<Expr> {
        let simple = |exprs: &[Expr]| exprs.iter().all(|expr| !can_fail(expr) && weight(expr) < 4);
        match tree.node {
            node if matches!(
                &node,
                Node::Join {
                    how: How::Inner,
                    ..
                }
            ) && !is_free(&node) =>
            {
                let tree = Tree {
                    node,
                    columns: tree.columns,
                };
                group.add(self.reorder(tree))
            }
            Node::Join {
                left,
                right,
                on,
                rest,
                how: How::Inner,
                ..
            } => {
                let mut given = self.flatten(*left, group);
                let right = self.flatten(*right, group);
                for (a, b) in on {
                    let a = replace(&a, &|at| given[at].clone());
                    let b = replace(&b, &|at| right[at].clone());
                    group
                        .all
                        .push(call(Function::Eq, vec![a, b], ColumnType::Bool));
                }
                given.extend(right);
                let rest = rest.iter().map(|one| replace(one, &|at| given[at].clone()));
                group.all.extend(rest);
                given
            }
            Node::Project { from, exprs }
                if simple(&exprs) && matches!(joined(&from), Some(How::Inner)) =>
            {
                let given = self.flatten(*from, group);
                exprs
                    .iter()
                    .map(|expr| replace(expr, &|at| given[at].clone()))
                    .collect()
            }
            // Whether a row has a match depends on one source only, so only that one is asked.
            Node::Join {
                left,
                right,
                on,
                rest,
                how: how @ (How::Semi | How::Anti),
                ..
            } if rest.is_empty()
                && !on.iter().any(|on| can_fail(&on.0))
                && matches!(joined(&left), Some(How::Inner)) =>
            {
                let mut own = Group::default();
                let given = self.flatten(*left, &mut own);
                let on: Vec<_> = on
                    .into_iter()
                    .map(|(a, b)| (replace(&a, &|at| given[at].clone()), b))
                    .collect();
                let sources: BTreeSet<_> = reads_all(on.iter().map(|on| &on.0))
                    .into_iter()
                    .map(|at| own.source(at))
                    .collect();
                let right = self.reorder(*right);
                if sources.len() == 1 {
                    let source = *sources.first().expect("one source");
                    let start = own.starts[source];
                    let on = on
                        .into_iter()
                        .map(|(a, b)| (moved(&a, |at| at - start), b))
                        .collect();
                    let inner = own.sources[source].take().expect("put back below");
                    own.sources[source] = Some(inner.join(right, on, Vec::new(), how));
                    return group.absorb(own, given);
                }
                // Asked of several sources, it waits until they are joined.
                let (tree, places) = self.order(own);
                let on = on
                    .into_iter()
                    .map(|(a, b)| (moved(&a, |old| at(&places, old)), b))
                    .collect();
                let start = group.width();
                group.add(tree.join(right, on, Vec::new(), how));
                given
                    .iter()
                    .map(|expr| moved(expr, |old| start + at(&places, old)))
                    .collect()
            }
            node => {
                let tree = Tree {
                    node,
                    columns: tree.columns,
                };
                group.add(self.reorder(tree))
            }
        }
    }

    /// Joins the sources of a group. Gives which of the group's columns the result has, in order.
    ///
    /// The largest source passes by the others and is never kept in memory. Each other one is joined
    /// first to the source it finds the fewest rows for, so that a small table reduces the middle one
    /// before that meets the largest.
    fn order(&self, group: Group) -> Pruned {
        let Group {
            sources,
            starts,
            all,
        } = group;
        let widths: Vec<_> = sources
            .iter()
            .map(|source| source.as_ref().map_or(0, |tree| tree.columns.len()))
            .collect();
        let of = |at: usize| {
            starts
                .iter()
                .rposition(|start| *start <= at)
                .expect("the first starts at 0")
        };
        let (mut edges, mut later, mut own) =
            (Vec::new(), Vec::new(), vec![Vec::new(); sources.len()]);
        for one in all {
            if let Some((a, b)) = equal_sides(&one, &of).filter(|_| !can_fail(&one)) {
                let place = |expr: &Expr| of(*reads(expr).first().expect("reads one source"));
                edges.push((place(&a), a, place(&b), b));
                continue;
            }
            let places: BTreeSet<_> = reads(&one).into_iter().map(of).collect();
            match places.first() {
                Some(only) if places.len() == 1 && !can_fail(&one) => {
                    own[*only].push(moved(&one, |at| at - starts[*only]));
                }
                _ => later.push(one),
            }
        }
        let sources: Vec<Tree> = sources
            .into_iter()
            .zip(own)
            .map(|(source, own)| push(source.expect("every source is here"), own))
            .collect();
        let rows: Vec<f64> = sources.iter().map(|tree| self.rows(tree, false)).collect();
        let whole: Vec<f64> = sources
            .iter()
            .map(|tree| self.rows(tree, true).max(1.0))
            .collect();
        // For each row of the first source, about how many of the second have its values.
        let mut found: BTreeMap<(usize, usize), f64> = BTreeMap::new();
        for (a, _, b, _) in &edges {
            let on: Vec<_> = edges
                .iter()
                .filter_map(|(c, left, d, right)| match (*c, *d) {
                    pair if pair == (*a, *b) => Some((left, right)),
                    pair if pair == (*b, *a) => Some((right, left)),
                    _ => None,
                })
                .map(|(left, right)| {
                    (
                        moved(left, |at| at - starts[*a]),
                        moved(right, |at| at - starts[*b]),
                    )
                })
                .collect();
            let values = self.values(&sources[*a], &sources[*b], &on);
            for (from, to, one) in [
                (*a, *b, on.iter().any(|on| self.unique(&sources[*b], &on.1))),
                (*b, *a, on.iter().any(|on| self.unique(&sources[*a], &on.0))),
            ] {
                let rows = if one { 1.0 } else { whole[to] / values };
                found.insert((from, to), rows.max(1.0));
            }
        }
        let count = sources.len();
        let root = (0..count)
            .max_by(|a, b| rows[*a].total_cmp(&rows[*b]).then(b.cmp(a)))
            .expect("a group has sources");
        let mut parent: Vec<Option<usize>> = vec![None; count];
        let mut reached = BTreeSet::from([root]);
        while reached.len() < count {
            let mut best: Option<(f64, f64, usize, usize)> = None;
            for (a, _, b, _) in &edges {
                for (from, to) in [(*a, *b), (*b, *a)] {
                    if !reached.contains(&from) || reached.contains(&to) {
                        continue;
                    }
                    let next = (found[&(from, to)], whole[from], to, from);
                    let better = |known: &(f64, f64, usize, usize)| {
                        (next.0.total_cmp(&known.0))
                            .then(next.1.total_cmp(&known.1))
                            .then((next.2, next.3).cmp(&(known.2, known.3)))
                            .is_lt()
                    };
                    if best.as_ref().is_none_or(better) {
                        best = Some(next);
                    }
                }
            }
            // Without any equal values, all pairs are tried, with the smallest source first.
            let (to, from) = best.map_or_else(
                || {
                    let to = (0..count)
                        .filter(|at| !reached.contains(at))
                        .min_by(|a, b| rows[*a].total_cmp(&rows[*b]))
                        .expect("one is left");
                    (to, root)
                },
                |best| (best.2, best.3),
            );
            parent[to] = Some(from);
            reached.insert(to);
        }
        let mut work = Ordering {
            sizes: self,
            sources: sources.into_iter().map(Some).collect(),
            starts,
            widths,
            whole,
            parent,
            edges,
            later,
        };
        let (tree, places) = work.build(root);
        let left: Vec<_> = work
            .later
            .iter()
            .map(|one| moved(one, |old| at(&places, old)))
            .collect();
        (tree.filter(left), places)
    }
}

/// Whether an inner join can be done before or after others. One whose keys can fail can't: another join
/// may take away the row for which they do.
fn is_free(node: &Node) -> bool {
    match node {
        Node::Join {
            on,
            how: How::Inner,
            ..
        } => !on.iter().any(|(a, b)| can_fail(a) || can_fail(b)),
        _ => false,
    }
}

fn joined(tree: &Tree) -> Option<How> {
    match &tree.node {
        Node::Join { how, .. } => Some(*how),
        Node::Project { from, .. } => joined(from),
        _ => None,
    }
}

/// Sources that inner joins put together, and all their conditions. Columns are numbered through all
/// the sources.
#[derive(Default)]
struct Group {
    sources: Vec<Option<Tree>>,
    starts: Vec<usize>,
    all: Vec<Expr>,
}

impl Group {
    fn width(&self) -> usize {
        self.sources
            .iter()
            .flatten()
            .map(|tree| tree.columns.len())
            .sum()
    }

    fn add(&mut self, tree: Tree) -> Vec<Expr> {
        let start = self.width();
        let given = all_columns(&tree.columns)
            .iter()
            .map(|expr| moved(expr, |at| at + start))
            .collect();
        self.sources.push(Some(tree));
        self.starts.push(start);
        given
    }

    /// Takes in another group. Gives its columns as they are numbered here.
    fn absorb(&mut self, other: Self, given: Vec<Expr>) -> Vec<Expr> {
        let start = self.width();
        self.sources.extend(other.sources);
        self.starts.extend(other.starts.iter().map(|at| at + start));
        self.all
            .extend(other.all.iter().map(|one| moved(one, |at| at + start)));
        given
            .iter()
            .map(|expr| moved(expr, |at| at + start))
            .collect()
    }

    fn source(&self, column: usize) -> usize {
        self.starts
            .iter()
            .rposition(|start| *start <= column)
            .expect("the first starts at 0")
    }
}

struct Ordering<'a> {
    sizes: &'a Sizes,
    sources: Vec<Option<Tree>>,
    starts: Vec<usize>,
    widths: Vec<usize>,
    whole: Vec<f64>,
    parent: Vec<Option<usize>>,
    edges: Vec<(usize, Expr, usize, Expr)>,
    /// Conditions that need more than one source.
    later: Vec<Expr>,
}

impl Ordering<'_> {
    /// A source joined with everything that hangs from it.
    fn build(&mut self, root: usize) -> Pruned {
        let children: Vec<_> = (0..self.parent.len())
            .filter(|child| self.parent[*child] == Some(root))
            .collect();
        let mut below: Vec<_> = children
            .into_iter()
            .map(|child| {
                let (tree, places) = self.build(child);
                let kept = self.sizes.rows(&tree, false) / self.whole[child];
                (kept, tree, places)
            })
            .collect();
        below.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut tree = self.sources[root].take().expect("each is used once");
        let mut places: Vec<_> =
            (self.starts[root]..self.starts[root] + self.widths[root]).collect();
        for (_, child, others) in below {
            let has =
                |places: &[usize], expr: &Expr| reads(expr).iter().all(|at| places.contains(at));
            let mut on = Vec::new();
            self.edges.retain(|(_, a, _, b)| {
                for (a, b) in [(a, b), (b, a)] {
                    if has(&places, a) && has(&others, b) {
                        on.push((
                            moved(a, |old| at(&places, old)),
                            moved(b, |old| at(&others, old)),
                        ));
                        return false;
                    }
                }
                true
            });
            places.extend(others);
            let rest = part(&mut self.later, |one| has(&places, one) && !can_fail(one));
            let rest = rest
                .iter()
                .map(|one| moved(one, |old| at(&places, old)))
                .collect();
            tree = tree.join(child, on, rest, How::Inner);
        }
        (tree, places)
    }
}

/// About how many bytes a value takes.
fn width(ty: &ColumnType) -> f64 {
    match ty {
        ColumnType::Bool | ColumnType::Int8 => 1.0,
        ColumnType::Int16 => 2.0,
        ColumnType::Int32 | ColumnType::Float32 | ColumnType::Date => 4.0,
        ColumnType::Int64 | ColumnType::Float64 | ColumnType::Timestamp => 8.0,
        ColumnType::Decimal { .. } => 16.0,
        ColumnType::Utf8 | ColumnType::Bytes => 24.0,
        ColumnType::List(_) | ColumnType::Record(_) => 48.0,
    }
}
