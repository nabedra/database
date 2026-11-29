//! Tests of the table index against a model of the range's log (contract-w2 1.1 W). The harness
//! delivers generated pages with repeats, overlaps, losses and gaps, retains by time, holds pins
//! across applies, reinstalls snapshots and asks `latest` and `snapshot` queries; every answer must
//! be the model's. Each worker-side mutant of the specs breaks it, or breaks a focused scenario
//! below where only the row map guards the rule (the column indexes check it again themselves).

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use nabedra_check::Gen;
use nabedra_rt::fs::{FaultFs, Fs};

use super::mutant::MUTANT;
use super::*;

const R: RangeId = RangeId(7);
const DENSE: u16 = 1;
const TEXT: u16 = 2;
const SPARSE: u16 = 3;
const MULTI: u16 = 4;
const KEYS: u8 = 6;

fn spec(multi: bool) -> TableSpec {
    let mut columns = vec![
        ColumnSpec::Dense {
            id: DENSE,
            dim: 3,
            seed: 5,
        },
        ColumnSpec::Text {
            id: TEXT,
            language: "english".into(),
        },
        ColumnSpec::Sparse { id: SPARSE },
    ];
    if multi {
        columns.push(ColumnSpec::Multi {
            id: MULTI,
            dim: 2,
            seed: 9,
        });
    }
    TableSpec {
        table_id: 42,
        filter_columns: vec![("tag".into(), ColumnType::Text)],
        partition_by: None,
        columns,
    }
}

fn cfg(retain_ms: u64) -> WorkerConfig {
    WorkerConfig {
        shards: 2,
        retain_ms,
    }
}

fn key(k: u8) -> Key {
    Arc::from(vec![b'k', k])
}

fn gen_row(g: &mut Gen, k: u8, ts: u64) -> FeedRow {
    let small = |g: &mut Gen| g.range_i64(-8, 8) as f32 / 4.0;
    let tag: Arc<str> = ["a", "b"][g.below(2) as usize].into();
    let mut row = FeedRow {
        cols: vec![Value::Text(tag)],
        image: format!("{k}:{ts}").into_bytes().into(),
        ..FeedRow::default()
    };
    if !g.chance(1, 6) {
        row.dense.push((DENSE, (0..3).map(|_| small(g)).collect()));
    }
    let words = ["red", "blue", "green"];
    let text: Vec<&str> = (0..1 + g.below(3)).map(|_| *g.pick(&words)).collect();
    row.texts.push((TEXT, text.join(" ").into()));
    let mut idx: Vec<u32> = (0..1 + g.below(3)).map(|_| g.below(8) as u32).collect();
    idx.sort_unstable();
    idx.dedup();
    let w: Vec<f32> = idx.iter().map(|_| 0.25 + g.below(4) as f32).collect();
    row.sparse.push((SPARSE, idx.into(), w.into()));
    if !g.chance(1, 6) {
        let n = 1 + g.below(3) as usize;
        row.multi
            .push((MULTI, n, (0..n * 2).map(|_| small(g)).collect()));
    }
    row
}

/// A range's log: per key increasing timestamps, each above the floor closed before it.
fn gen_log(g: &mut Gen, n: u64) -> Vec<FeedEntry> {
    let (mut floor, mut last) = (0u64, [0u64; KEYS as usize]);
    (1..=n)
        .map(|at| {
            let mut changes = Vec::new();
            let mut used = [false; KEYS as usize];
            for _ in 0..g.below(3) {
                if g.chance(1, 6) {
                    floor += g.below(6);
                    changes.push(FeedChange::Closed {
                        ts: floor,
                        unix_ms: at * 100,
                    });
                    continue;
                }
                let k = g.below(KEYS as u64) as u8;
                if std::mem::replace(&mut used[k as usize], true) {
                    continue;
                }
                let ts = floor.max(last[k as usize]) + 1 + g.below(4);
                last[k as usize] = ts;
                let row = (!g.chance(1, 5)).then(|| gen_row(g, k, ts));
                changes.push(FeedChange::Row {
                    key: key(k),
                    commit_ts: ts,
                    row,
                });
            }
            FeedEntry {
                at,
                term: 1 + at / 20,
                changes,
            }
        })
        .collect()
}

type Rows = BTreeMap<Key, (u64, FeedRow)>;

/// The newest version of each key with a timestamp at or below `cut` among entries at or below
/// `pos`.
fn model(log: &[FeedEntry], pos: Pos, cut: CommitTs) -> Rows {
    let mut rows = Rows::new();
    for e in log.iter().filter(|e| e.at <= pos) {
        for c in &e.changes {
            if let FeedChange::Row {
                key,
                commit_ts,
                row,
            } = c
                && *commit_ts <= cut
            {
                match row {
                    Some(r) => rows.insert(key.clone(), (*commit_ts, r.clone())),
                    None => rows.remove(key),
                };
            }
        }
    }
    rows
}

fn expect(rows: &Rows, has: impl Fn(&FeedRow) -> bool) -> BTreeMap<Key, u64> {
    rows.iter()
        .filter(|(_, (_, r))| has(r))
        .map(|(k, (ts, _))| (k.clone(), *ts))
        .collect()
}

fn listed(res: &TableResult, list: usize) -> BTreeMap<Key, u64> {
    res.lists[list]
        .iter()
        .map(|s| (res.rows[s.row].key.clone(), res.rows[s.row].commit_ts))
        .collect()
}

fn multi_exact() -> Ranking {
    Ranking {
        column: MULTI,
        op: RankOp::Dot,
        probe: Probe::Tokens(vec![1.0, 0.5]),
        stats: None,
    }
}

fn dense_dot() -> Ranking {
    Ranking {
        column: DENSE,
        op: RankOp::Dot,
        probe: Probe::Dense(vec![1.0, 0.5, -0.25]),
        stats: None,
    }
}

fn text_match() -> Ranking {
    Ranking {
        column: TEXT,
        op: RankOp::Match,
        probe: Probe::Text("red".into()),
        stats: None,
    }
}

fn sparse_dot() -> Ranking {
    let probe = Probe::Sparse {
        indices: vec![1, 3, 5],
        weights: vec![1.0, 2.0, 0.5],
    };
    Ranking {
        column: SPARSE,
        op: RankOp::Dot,
        probe,
        stats: None,
    }
}

fn tq(rankings: Vec<Ranking>, exact: bool) -> TableQuery {
    TableQuery {
        rankings,
        limit: 1000,
        candidates: 1000,
        recall: 1.0,
        exact,
        filter: None,
        rerank: None,
    }
}

fn pin_for(t: &mut TableIndex, read: ReadAt, q: &TableQuery) -> Result<TablePin> {
    let columns: Vec<u16> = q.rankings.iter().map(|r| r.column).collect();
    t.pin(&PinRequest {
        reads: &[(R, read)],
        filter: q.filter.as_ref(),
        columns: &columns,
        exact: q.exact,
    })
}

fn query(t: &mut TableIndex, read: ReadAt, q: &TableQuery) -> Result<TableResult> {
    let pin = pin_for(t, read, q)?;
    t.search(&pin, q, Budget::UNLIMITED)
}

fn schema(t: &mut TableIndex, id: RangeId) {
    t.set_schema(
        id,
        1,
        vec![DENSE, SPARSE, MULTI],
        vec![TEXT],
        vec![DENSE, SPARSE, MULTI, TEXT],
    )
    .unwrap();
}

/// A range installed from a snapshot of the log at `at`, and caught up.
fn install(t: &mut TableIndex, log: &[FeedEntry], at: Pos) {
    let rows: Vec<_> = model(log, at, u64::MAX)
        .into_iter()
        .map(|(k, (ts, r))| (k, ts, r))
        .collect();
    t.begin_install(R, at, bound_at(log, at)).unwrap();
    t.install_rows(R, &rows).unwrap();
    t.finish_install(R).unwrap();
    schema(t, R);
    t.caught_up(R, at).unwrap();
}

/// The largest commit timestamp at or below a position, deletes included (DB-8).
fn bound_at(log: &[FeedEntry], at: Pos) -> u64 {
    let ts = log.iter().filter(|e| e.at <= at).flat_map(|e| &e.changes);
    ts.filter_map(|c| match c {
        FeedChange::Row { commit_ts, .. } => Some(*commit_ts),
        _ => None,
    })
    .max()
    .unwrap_or(0)
}

fn page(log: &[FeedEntry], after: Pos, through: Pos) -> Vec<FeedEntry> {
    log.iter()
        .filter(|e| after < e.at && e.at <= through)
        .cloned()
        .collect()
}

/// Checks that a result is the model's on every list it can check exactly.
fn check(
    res: &TableResult,
    rows: &Rows,
    lists: &[u16],
    what: &str,
) -> std::result::Result<(), String> {
    for (i, c) in lists.iter().enumerate() {
        let want = match *c {
            DENSE => expect(rows, |r| r.dense(DENSE).is_some()),
            MULTI => expect(rows, |r| r.multi(MULTI).is_some()),
            _ => {
                // Impact rankings return rows that share a term: each must be the model's version.
                for (k, ts) in listed(res, i) {
                    if rows.get(&k).map(|(t, _)| *t) != Some(ts) {
                        return Err(format!(
                            "{what}: list {c} returned {k:?}@{ts}, the model has {:?}",
                            rows.get(&k).map(|r| r.0)
                        ));
                    }
                }
                continue;
            }
        };
        let got = listed(res, i);
        if got != want {
            return Err(format!(
                "{what}: list {c} returned {got:?}, the model has {want:?}"
            ));
        }
    }
    for h in &res.rows {
        if rows.get(&h.key).map(|(t, r)| (*t, &r.image)) != Some((h.commit_ts, &h.row.image)) {
            return Err(format!("{what}: row {:?} is not the model's", h.key));
        }
    }
    Ok(())
}

/// One run of the harness. `Err` names the property that broke.
fn run(g: &mut Gen, multi: bool, steps: usize) -> std::result::Result<(), String> {
    let n = 40;
    let log = gen_log(g, n);
    let mut t = TableIndex::new(spec(multi), cfg(300), None).map_err(|e| e.to_string())?;
    install(&mut t, &log, 0);
    let (mut pos, mut now) = (0u64, 0u64);
    let mut pins: Vec<(TablePin, Pos, u64)> = Vec::new();
    let lists: Vec<u16> = if multi {
        vec![MULTI, DENSE]
    } else {
        vec![DENSE, TEXT, SPARSE]
    };
    let rankings = |exact: bool| {
        let mut r = vec![dense_dot(), text_match(), sparse_dot()];
        if multi {
            r = vec![multi_exact(), dense_dot()];
        }
        tq(r, exact)
    };
    for step in 0..steps {
        let what = format!("step {step}");
        match g.below(10) {
            0..=3 => {
                let after = match g.below(10) {
                    0..=6 => pos.saturating_sub(g.below(3)),
                    7 => g.below(pos + 1),
                    _ => pos + 1 + g.below(3),
                };
                let through = (after + 1 + g.below(5)).min(n);
                if through < after {
                    continue;
                }
                now += 20 + g.below(60);
                let got = t.apply(R, after, through, &page(&log, after, through), now);
                match got {
                    Err(Error::Gap { .. }) if after > pos => {}
                    Ok(p) if after <= pos && p == pos.max(through) => pos = p,
                    other => {
                        return Err(format!(
                            "{what}: page ({after}, {through}] at {pos} gave {other:?}"
                        ));
                    }
                }
                if t.applied(R).ok() != Some(pos) {
                    return Err(format!(
                        "{what}: applied {:?}, the worker took {pos}",
                        t.applied(R)
                    ));
                }
            }
            4 => t.retain(now),
            5 => {
                let q = rankings(true);
                let pin = pin_for(&mut t, ReadAt::Latest { barrier: pos }, &q)
                    .map_err(|e| format!("{what}: pin {e}"))?;
                pins.push((pin, pos, u64::MAX));
            }
            6 if !pins.is_empty() => {
                let i = g.below(pins.len() as u64) as usize;
                let (pin, p, cut) = pins[i].clone();
                let res = t
                    .search(&pin, &rankings(true), Budget::UNLIMITED)
                    .map_err(|e| format!("{what}: held pin {e}"))?;
                check(
                    &res,
                    &model(&log, p, cut),
                    &lists,
                    &format!("{what}: held pin at {p}"),
                )?;
                if g.bool() {
                    pins.swap_remove(i);
                }
            }
            7 => {
                let barrier = if g.chance(1, 4) {
                    pos + 1 + g.below(3)
                } else {
                    pos.saturating_sub(g.below(2))
                };
                let res = query(&mut t, ReadAt::Latest { barrier }, &rankings(true));
                match res {
                    Err(Error::Behind { .. }) if barrier > pos => {}
                    Ok(res) => check(
                        &res,
                        &model(&log, barrier.max(pos), u64::MAX),
                        &lists,
                        &what,
                    )?,
                    Err(e) => {
                        return Err(format!(
                            "{what}: latest at barrier {barrier}, applied {pos}: {e}"
                        ));
                    }
                }
            }
            8 => {
                let (bound, floor) = (t.bound(R), t.floor(R).map(|f| f.0));
                let cut = match (g.below(4), floor) {
                    (0, _) if bound > 0 => g.below(bound),
                    (1, Some(f)) => f + 1 + g.below(4),
                    (_, Some(f)) if f >= bound => bound + g.below(f - bound + 1),
                    _ => continue,
                };
                let servable = floor.is_some_and(|f| bound <= cut && cut <= f);
                match query(&mut t, ReadAt::Cut(cut), &rankings(true)) {
                    Err(Error::CutTooOld { .. } | Error::CutTooNew { .. }) if !servable => {}
                    // Any later entry commits above the floor, so the whole log's answer is final.
                    Ok(res) => check(
                        &res,
                        &model(&log, n, cut),
                        &lists,
                        &format!("{what}: cut {cut} in [{bound}, {floor:?}]"),
                    )?,
                    other => {
                        return Err(format!(
                            "{what}: cut {cut} in [{bound}, {floor:?}] gave {:?}",
                            other.map(|_| ())
                        ));
                    }
                }
            }
            9 if g.chance(1, 3) => {
                // A purge behind the worker: drop, then load a snapshot of a newer position.
                let at = pos + g.below(n - pos + 1);
                let rows: Vec<_> = model(&log, at, u64::MAX)
                    .into_iter()
                    .map(|(k, (ts, r))| (k, ts, r))
                    .collect();
                t.begin_install(R, at, bound_at(&log, at))
                    .map_err(|e| e.to_string())?;
                let half = rows.len() / 2;
                t.install_rows(R, &rows[..half])
                    .map_err(|e| e.to_string())?;
                if query(&mut t, ReadAt::Latest { barrier: 0 }, &rankings(true)).is_ok() {
                    return Err(format!("{what}: served during an install"));
                }
                t.install_rows(R, &rows[half..])
                    .map_err(|e| e.to_string())?;
                t.finish_install(R).map_err(|e| e.to_string())?;
                schema(&mut t, R);
                if query(&mut t, ReadAt::Latest { barrier: 0 }, &rankings(true)).is_ok() {
                    return Err(format!("{what}: served before catching up"));
                }
                t.caught_up(R, at).map_err(|e| e.to_string())?;
                pos = at;
                for (pin, ..) in pins.drain(..) {
                    if !matches!(
                        t.search(&pin, &rankings(true), Budget::UNLIMITED),
                        Err(Error::PinFailed)
                    ) {
                        return Err(format!("{what}: a pin of the old generation still answers"));
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[test]
fn vs02_pages_lost_repeated_overlapping_and_gapped_give_the_model_answers() {
    for seed in 0..300 {
        if let Err(e) = run(&mut Gen::from_seed(seed), false, 120) {
            panic!("seed {seed}: {e}");
        }
    }
}

#[test]
fn vs05_multi_vector_columns_answer_at_the_same_pin_as_the_others() {
    for seed in 0..6 {
        if let Err(e) = run(&mut Gen::from_seed(seed), true, 60) {
            panic!("seed {seed}: {e}");
        }
    }
}

/// The mutants that the harness itself kills.
#[test]
fn vs02_the_harness_catches_the_feed_and_pin_mutants() {
    let mut missed = Vec::new();
    for name in ["gap_in_tail", "serve_before_catchup", "expose_prepared"] {
        MUTANT.with(|m| m.set(name));
        let hit = (0..300).find(|&seed| run(&mut Gen::from_seed(seed), false, 120).is_err());
        if hit.is_none() {
            missed.push(name);
        }
    }
    MUTANT.with(|m| m.set("none"));
    assert!(missed.is_empty(), "not caught: {missed:?}");
}

fn with_mutant<T>(name: &'static str, f: impl FnOnce() -> T) -> T {
    MUTANT.with(|m| m.set(name));
    let out = f();
    MUTANT.with(|m| m.set("none"));
    out
}

fn multi_row(k: u8, tokens: &[f32]) -> FeedRow {
    FeedRow {
        cols: vec![Value::Text("a".into())],
        multi: vec![(MULTI, tokens.len() / 2, tokens.into())],
        image: vec![k].into(),
        ..FeedRow::default()
    }
}

fn put(at: Pos, k: u8, ts: u64) -> FeedEntry {
    FeedEntry {
        at,
        term: 1,
        changes: vec![FeedChange::Row {
            key: key(k),
            commit_ts: ts,
            row: Some(multi_row(k, &[1.0, ts as f32])),
        }],
    }
}

fn closed(at: Pos, ts: u64) -> FeedEntry {
    FeedEntry {
        at,
        term: 1,
        changes: vec![FeedChange::Closed {
            ts,
            unix_ms: at * 100,
        }],
    }
}

/// A table with only a multi-vector column: an exact query reads only the row map, so these
/// scenarios show the table's own checks (the column indexes repeat them for their pins).
fn multi_table() -> TableIndex {
    let spec = TableSpec {
        columns: vec![ColumnSpec::Multi {
            id: MULTI,
            dim: 2,
            seed: 9,
        }],
        ..spec(false)
    };
    let mut t = TableIndex::new(spec, cfg(1_000), None).unwrap();
    t.begin_install(R, 0, 0).unwrap();
    t.finish_install(R).unwrap();
    schema(&mut t, R);
    t.caught_up(R, 0).unwrap();
    t
}

fn exact_multi(t: &mut TableIndex, read: ReadAt) -> Result<BTreeMap<Key, u64>> {
    query(t, read, &tq(vec![multi_exact()], true)).map(|r| listed(&r, 0))
}

#[test]
fn vs09_a_cut_above_the_closed_floor_is_refused() {
    let scenario = || {
        let mut t = multi_table();
        t.apply(R, 0, 3, &[put(1, 1, 5), closed(2, 10), put(3, 2, 12)], 0)
            .unwrap();
        exact_multi(&mut t, ReadAt::Cut(15))
    };
    assert!(
        matches!(scenario(), Err(Error::CutTooNew { newest: 10 })),
        "{:?}",
        scenario()
    );
    // Without the floor check the worker answers {k1}, and a later commit at 14 changes the cut.
    assert!(with_mutant("serve_above_floor", scenario).is_ok());
}

#[test]
fn vs09_a_cut_below_what_retention_dropped_is_refused() {
    let scenario = || {
        let mut t = multi_table();
        t.apply(R, 0, 3, &[put(1, 1, 5), put(2, 1, 9), closed(3, 20)], 0)
            .unwrap();
        t.retain(5_000);
        assert_eq!(t.bound(R), 9);
        exact_multi(&mut t, ReadAt::Cut(7))
    };
    assert!(
        matches!(scenario(), Err(Error::CutTooOld { oldest: 9 })),
        "{:?}",
        scenario()
    );
    // The version at 5 is gone, so the cut would miss k1 entirely.
    assert_eq!(
        with_mutant("serve_below_retained", scenario).unwrap(),
        BTreeMap::new()
    );
}

#[test]
fn vs09_an_installed_snapshot_refuses_cuts_older_than_its_data() {
    let mut t = multi_table();
    t.begin_install(R, 4, 9).unwrap();
    t.install_rows(R, &[(key(1), 9, multi_row(1, &[1.0, 9.0]))])
        .unwrap();
    t.finish_install(R).unwrap();
    schema(&mut t, R);
    t.caught_up(R, 4).unwrap();
    t.apply(R, 4, 5, &[closed(5, 30)], 0).unwrap();
    assert!(matches!(
        exact_multi(&mut t, ReadAt::Cut(8)),
        Err(Error::CutTooOld { oldest: 9 })
    ));
    assert_eq!(
        exact_multi(&mut t, ReadAt::Cut(9)).unwrap(),
        BTreeMap::from([(key(1), 9)])
    );
}

#[test]
fn vs05_a_range_being_installed_serves_nothing() {
    let scenario = || {
        let mut t = multi_table();
        t.apply(R, 0, 1, &[put(1, 1, 5)], 0).unwrap();
        t.begin_install(R, 6, 9).unwrap();
        schema(&mut t, R);
        t.install_rows(R, &[(key(2), 9, multi_row(2, &[1.0, 1.0]))])
            .unwrap();
        exact_multi(&mut t, ReadAt::Latest { barrier: 6 })
    };
    assert!(
        matches!(scenario(), Err(Error::Behind { .. })),
        "{:?}",
        scenario()
    );
    // The position moved before the data: half a snapshot is served as the range at 6.
    assert!(with_mutant("position_before_install", scenario).is_ok());
}

#[test]
fn vs14_a_column_added_later_is_syncing_until_the_range_is_installed_again() {
    let scenario = || {
        let spec = TableSpec {
            columns: vec![ColumnSpec::Dense {
                id: DENSE,
                dim: 3,
                seed: 5,
            }],
            ..spec(false)
        };
        let mut t = TableIndex::new(spec, cfg(1_000), None).unwrap();
        t.begin_install(R, 0, 0).unwrap();
        // The snapshot was taken before the column existed: it has no values for it.
        let before = FeedRow {
            multi: Vec::new(),
            ..multi_row(1, &[])
        };
        t.install_rows(R, &[(key(1), 3, before)]).unwrap();
        t.finish_install(R).unwrap();
        schema(&mut t, R);
        t.caught_up(R, 0).unwrap();
        t.add_column(ColumnSpec::Multi {
            id: MULTI,
            dim: 2,
            seed: 9,
        })
        .unwrap();
        t.apply(R, 0, 1, &[put(1, 2, 5)], 0).unwrap();
        assert_eq!(t.status(R).unwrap().syncing, vec![MULTI]);
        let partial = exact_multi(&mut t, ReadAt::Latest { barrier: 1 });
        t.begin_install(R, 1, 5).unwrap();
        let rows = [
            (key(1), 3, multi_row(1, &[1.0, 1.0])),
            (key(2), 5, multi_row(2, &[1.0, 5.0])),
        ];
        t.install_rows(R, &rows).unwrap();
        t.finish_install(R).unwrap();
        schema(&mut t, R);
        t.caught_up(R, 1).unwrap();
        assert!(t.status(R).unwrap().syncing.is_empty());
        (
            partial,
            exact_multi(&mut t, ReadAt::Latest { barrier: 1 }).unwrap(),
        )
    };
    let (partial, whole) = scenario();
    assert!(matches!(partial, Err(Error::Behind { .. })), "{partial:?}");
    assert_eq!(whole, BTreeMap::from([(key(1), 3), (key(2), 5)]));
    // Served while syncing, the column misses the row installed before it existed.
    let (partial, _) = with_mutant("serve_while_syncing", scenario);
    assert_eq!(partial.unwrap(), BTreeMap::from([(key(2), 5)]));
}

#[test]
fn vs14_a_column_the_range_schema_does_not_serve_is_refused() {
    let mut t = multi_table();
    t.apply(R, 0, 1, &[put(1, 1, 5)], 0).unwrap();
    let drop = FeedEntry {
        at: 2,
        term: 1,
        changes: vec![FeedChange::Schema {
            epoch: 2,
            serving: vec![],
            text: vec![],
            fenced: vec![],
        }],
    };
    t.apply(R, 1, 2, &[drop], 0).unwrap();
    assert_eq!(
        exact_multi(&mut t, ReadAt::Latest { barrier: 2 }),
        Err(Error::InvalidQuery(NOT_SERVED))
    );
}

const C1: RangeId = RangeId(8);
const C2: RangeId = RangeId(9);

fn split() -> [(RangeId, KeySpanBytes); 2] {
    [(C1, (None, Some(key(3)))), (C2, (Some(key(3)), None))]
}

fn child_query(t: &mut TableIndex, id: RangeId, cut: u64) -> Result<BTreeMap<Key, u64>> {
    let q = tq(vec![multi_exact()], true);
    let pin = t.pin(&PinRequest {
        reads: &[(id, ReadAt::Cut(cut))],
        filter: None,
        columns: &[MULTI],
        exact: true,
    })?;
    t.search(&pin, &q, Budget::UNLIMITED).map(|r| listed(&r, 0))
}

#[test]
fn vs06_a_split_source_is_retagged_only_once_every_entry_to_the_freeze_is_here() {
    let scenario = || {
        let mut t = multi_table();
        t.apply(R, 0, 2, &[put(1, 1, 5), put(2, 4, 6)], 0).unwrap();
        let early = t.retag(R, 3, split());
        if early.is_err() {
            t.apply(R, 2, 3, &[put(3, 2, 7)], 0).unwrap();
            t.retag(R, 3, split()).unwrap();
        }
        for c in [C1, C2] {
            t.apply(c, 0, 1, &[closed(1, 50)], 0).unwrap();
            t.caught_up(c, 1).unwrap();
        }
        (early.is_err(), child_query(&mut t, C1, 50).unwrap())
    };
    assert_eq!(
        scenario(),
        (true, BTreeMap::from([(key(1), 5), (key(2), 7)]))
    );
    // Re-tagged at once, the children never get the source's entry at 3.
    assert_eq!(
        with_mutant("prefix_retag_before_cut", scenario).1,
        BTreeMap::from([(key(1), 5)])
    );
}

#[test]
fn vs06_split_children_inherit_the_bound_of_what_was_dropped() {
    let scenario = || {
        let mut t = multi_table();
        let delete = FeedEntry {
            at: 2,
            term: 1,
            changes: vec![FeedChange::Row {
                key: key(1),
                commit_ts: 9,
                row: None,
            }],
        };
        t.apply(R, 0, 3, &[put(1, 1, 5), delete, put(3, 2, 6)], 0)
            .unwrap();
        t.retag(R, 3, split()).unwrap();
        t.apply(C1, 0, 1, &[closed(1, 50)], 0).unwrap();
        t.caught_up(C1, 1).unwrap();
        child_query(&mut t, C1, 7)
    };
    assert!(
        matches!(scenario(), Err(Error::CutTooOld { oldest: 9 })),
        "{:?}",
        scenario()
    );
    // Without the bound the child answers the cut at 7 without k1, which a delete at 9 dropped.
    assert_eq!(
        with_mutant("prefix_retag_drops_retained", scenario).unwrap(),
        BTreeMap::from([(key(2), 6)])
    );
}

#[test]
fn vs05_a_pin_keeps_the_versions_it_sees_while_retention_moves_on() {
    let mut t = multi_table();
    t.apply(R, 0, 1, &[put(1, 1, 5)], 0).unwrap();
    let q = tq(vec![multi_exact()], true);
    let pin = pin_for(&mut t, ReadAt::Latest { barrier: 1 }, &q).unwrap();
    t.apply(R, 1, 2, &[put(2, 1, 9)], 1_000).unwrap();
    t.retain(10_000);
    let held = t.search(&pin, &q, Budget::UNLIMITED).unwrap();
    assert_eq!(listed(&held, 0), BTreeMap::from([(key(1), 5)]));
    drop(pin);
    t.retain(10_000);
    assert_eq!(t.bound(R), 9);
}

#[test]
fn vs17_the_rows_of_the_hits_count_against_the_memory_budget() {
    let spec = TableSpec {
        filter_columns: (0..64)
            .map(|i| (format!("c{i}"), ColumnType::Text))
            .collect(),
        columns: vec![ColumnSpec::Dense {
            id: DENSE,
            dim: 1,
            seed: 1,
        }],
        ..spec(false)
    };
    let mut t = TableIndex::new(spec, cfg(1_000), None).unwrap();
    t.begin_install(R, 0, 0).unwrap();
    t.finish_install(R).unwrap();
    schema(&mut t, R);
    t.caught_up(R, 0).unwrap();
    let wide = |k: u8| FeedRow {
        cols: (0..64)
            .map(|_| Value::Text("x".repeat(200).into()))
            .collect(),
        dense: vec![(DENSE, vec![1.0 + f32::from(k)].into())],
        image: vec![0; 4_000].into(),
        ..FeedRow::default()
    };
    let entries: Vec<_> = (1..=10)
        .map(|k| FeedEntry {
            at: u64::from(k),
            term: 1,
            changes: vec![FeedChange::Row {
                key: key(k),
                commit_ts: u64::from(k),
                row: Some(wide(k)),
            }],
        })
        .collect();
    t.apply(R, 0, 10, &entries, 0).unwrap();
    let q = tq(
        vec![Ranking {
            probe: Probe::Dense(vec![1.0]),
            ..dense_dot()
        }],
        true,
    );
    let budget = |memory| Budget {
        memory,
        ..Budget::UNLIMITED
    };
    let pin = pin_for(&mut t, ReadAt::Latest { barrier: 10 }, &q).unwrap();
    let held: u64 = (1..=10).map(|k| wide(k).bytes()).sum();
    assert!(matches!(
        t.search(&pin, &q, budget(held / 2)),
        Err(Error::OverBudget("memory"))
    ));
    let res = t.search(&pin, &q, budget(held * 4)).unwrap();
    assert_eq!(res.rows.len(), 10);
    assert!(res.usage.peak >= held, "{} < {held}", res.usage.peak);
}

#[test]
fn vs07_exact_rankings_and_rerank_equal_brute_force_while_partitions_move() {
    let mut g = Gen::from_seed(11);
    let mut t = TableIndex::new(spec(false), cfg(1_000), None).unwrap();
    install(&mut t, &[], 0);
    let mut rows = Rows::new();
    for at in 1..=300u64 {
        let k = g.below(200) as u8;
        let mut row = gen_row(&mut g, k, at);
        if g.chance(1, 10) {
            row.dense = vec![(DENSE, vec![0.0; 3].into())];
        }
        let change = FeedChange::Row {
            key: key(k),
            commit_ts: at,
            row: Some(row.clone()),
        };
        t.apply(
            R,
            at - 1,
            at,
            &[FeedEntry {
                at,
                term: 1,
                changes: vec![change],
            }],
            0,
        )
        .unwrap();
        rows.insert(key(k), (at, row));
        if at % 50 == 0 {
            while t.maintain(64) {}
        }
    }
    let probe = vec![0.5, -1.0, 2.0];
    for op in [RankOp::Dot, RankOp::Cosine, RankOp::L2] {
        let ranking = Ranking {
            op,
            probe: Probe::Dense(probe.clone()),
            ..dense_dot()
        };
        let rerank = Ranking {
            op: RankOp::Cosine,
            ..sparse_dot()
        };
        let q = TableQuery {
            rerank: Some(rerank.clone()),
            limit: 10,
            candidates: 10,
            ..tq(vec![ranking.clone()], true)
        };
        let res = query(&mut t, ReadAt::Latest { barrier: 300 }, &q).unwrap();
        let dense_op = super::dense_op(op).unwrap();
        let mut want: Vec<(f32, Key)> = (rows.iter())
            .filter_map(|(k, (_, r))| {
                Some((index::exact(dense_op, &probe, r.dense(DENSE)?)?, k.clone()))
            })
            .collect();
        want.sort_by(|a, b| {
            if op == RankOp::L2 {
                a.0.total_cmp(&b.0)
            } else {
                b.0.total_cmp(&a.0)
            }
            .then(a.1.cmp(&b.1))
        });
        want.truncate(10);
        let got: Vec<(f32, Key)> = res.lists[0]
            .iter()
            .map(|s| (s.score, res.rows[s.row].key.clone()))
            .collect();
        assert_eq!(got, want, "{op:?}");
        for s in &res.lists[0] {
            let (di, dw) = res.rows[s.row].row.sparse(SPARSE).unwrap();
            assert_eq!(
                s.rerank,
                sparse_score(RankOp::Cosine, &[1, 3, 5], &[1.0, 2.0, 0.5], di, dw)
            );
        }
    }
}

fn checkpointed(fs: &FaultFs, multi: bool) -> (TableIndex, Vec<FeedEntry>) {
    let log = gen_log(&mut Gen::from_seed(3), 30);
    let dir: (Arc<dyn Fs>, PathBuf) = (Arc::new(fs.clone()), PathBuf::from("/w/t42"));
    let mut t = TableIndex::new(spec(multi), cfg(1_000), Some(dir)).unwrap();
    install(&mut t, &log, 0);
    t.set_tag(
        R,
        RangeTag {
            group_format_version: 1,
            routing_epoch: 4,
        },
    )
    .unwrap();
    t.apply(R, 0, 20, &page(&log, 0, 20), 0).unwrap();
    t.set_dropped_epoch(3);
    t.checkpoint().unwrap();
    (t, log)
}

fn recover(fs: &FaultFs, multi: bool) -> (TableIndex, Vec<Damage>) {
    let dir: (Arc<dyn Fs>, PathBuf) = (Arc::new(fs.clone()), PathBuf::from("/w/t42"));
    TableIndex::recover(spec(multi), cfg(1_000), dir).unwrap()
}

#[test]
fn vs10_a_recovered_table_resumes_at_its_checkpoint_and_serves_after_a_barrier() {
    let fs = FaultFs::new();
    let (mut t, log) = checkpointed(&fs, true);
    t.apply(R, 20, 25, &page(&log, 20, 25), 0).unwrap();
    let (mut back, damage) = recover(&fs.crash(), true);
    assert!(damage.is_empty(), "{damage:?}");
    let s = back.status(R).unwrap();
    assert_eq!(
        (
            s.applied,
            s.serving,
            s.tag.routing_epoch,
            back.dropped_epoch()
        ),
        (20, false, 4, 3)
    );
    assert!(matches!(
        query(
            &mut back,
            ReadAt::Latest { barrier: 0 },
            &tq(vec![multi_exact()], true)
        ),
        Err(Error::Behind { .. })
    ));
    // The tail resumes at the minimum and every part ignores what it has.
    back.apply(R, 18, 30, &page(&log, 18, 30), 0).unwrap();
    back.caught_up(R, 30).unwrap();
    let q = tq(vec![multi_exact(), dense_dot()], true);
    let res = query(&mut back, ReadAt::Latest { barrier: 30 }, &q).unwrap();
    check(
        &res,
        &model(&log, 30, u64::MAX),
        &[MULTI, DENSE],
        "recovered",
    )
    .unwrap();
}

#[test]
fn vs10_a_crash_at_any_step_of_a_checkpoint_recovers_the_old_or_the_new_one() {
    let fs = FaultFs::new();
    let (mut t, log) = checkpointed(&fs, false);
    t.apply(R, 20, 30, &page(&log, 20, 30), 0).unwrap();
    let start = fs.mutating_ops();
    let mut seen = std::collections::BTreeSet::new();
    for n in 0.. {
        let fs = FaultFs::new();
        let (mut t, _) = checkpointed(&fs, false);
        t.apply(R, 20, 30, &page(&log, 20, 30), 0).unwrap();
        fs.crash_after(start + n);
        let done = t.checkpoint().is_ok();
        let (mut back, damage) = recover(&fs.crash(), false);
        assert!(damage.is_empty(), "op {n}: {damage:?}");
        let at = back.status(R).unwrap().applied;
        assert!(at == 20 || at == 30, "op {n}: {at}");
        back.apply(R, at, 30, &page(&log, at, 30), 0).unwrap();
        back.caught_up(R, 30).unwrap();
        let res = query(
            &mut back,
            ReadAt::Latest { barrier: 30 },
            &tq(vec![dense_dot()], true),
        )
        .unwrap();
        check(
            &res,
            &model(&log, 30, u64::MAX),
            &[DENSE],
            &format!("op {n}"),
        )
        .unwrap();
        seen.insert(at);
        if done {
            assert_eq!(at, 30);
            break;
        }
    }
    assert_eq!(seen.len(), 2, "{seen:?}");
}

#[test]
fn vs10_a_damaged_manifest_or_another_identity_resyncs() {
    let fs = FaultFs::new();
    checkpointed(&fs, false);
    let crashed = fs.crash();
    manifest::corrupt_manifest(&crashed, Path::new("/w/t42"));
    let (back, damage) = recover(&crashed, false);
    assert_eq!(damage.len(), 1);
    assert!(back.ranges().is_empty());
    // Another seed for the dense codec: that column starts empty and syncing; the others recover.
    let fs = FaultFs::new();
    checkpointed(&fs, false);
    let mut other = spec(false);
    other.columns[0] = ColumnSpec::Dense {
        id: DENSE,
        dim: 3,
        seed: 6,
    };
    let dir: (Arc<dyn Fs>, PathBuf) = (Arc::new(fs.crash()), PathBuf::from("/w/t42"));
    let (back, damage) = TableIndex::recover(other, cfg(1_000), dir).unwrap();
    assert!(damage.is_empty(), "{damage:?}");
    assert_eq!(back.status(R).unwrap().syncing, vec![DENSE]);
}

#[test]
fn vs10_a_dropped_range_never_comes_back_from_the_manifest() {
    let fs = FaultFs::new();
    let (mut t, _) = checkpointed(&fs, false);
    t.drop_range(R).unwrap();
    let (back, damage) = recover(&fs.crash(), false);
    assert!(damage.is_empty() && back.ranges().is_empty(), "{damage:?}");
}

#[test]
fn vs02_a_page_out_of_log_order_or_of_an_older_term_takes_nothing() {
    let mut t = multi_table();
    t.apply(
        R,
        0,
        2,
        &[
            put(1, 1, 5),
            FeedEntry {
                term: 2,
                ..put(2, 2, 6)
            },
        ],
        0,
    )
    .unwrap();
    let older_term = FeedEntry {
        term: 1,
        ..put(3, 3, 7)
    };
    assert!(matches!(
        t.apply(R, 2, 3, &[older_term], 0),
        Err(Error::InvalidFeed(_))
    ));
    let outside = put(9, 3, 7);
    assert!(matches!(
        t.apply(R, 2, 3, &[outside], 0),
        Err(Error::InvalidFeed(_))
    ));
    assert_eq!(t.applied(R).unwrap(), 2);
    // A version of a key at a lower timestamp than the one held breaks the feed: the range resyncs.
    assert!(
        t.apply(
            R,
            2,
            3,
            &[FeedEntry {
                term: 2,
                ..put(3, 1, 4)
            }],
            0
        )
        .is_err()
    );
    assert!(t.status(R).unwrap().damage.is_some());
}

/// A table checkpointed once under `/w/t42`, then a crash that keeps only what was synced.
fn checkpoint_then_crash(columns: Vec<ColumnSpec>) -> (TableIndex, Vec<Damage>) {
    let fs = FaultFs::new();
    let dir: (Arc<dyn Fs>, PathBuf) = (Arc::new(fs.clone()), PathBuf::from("/w/t42"));
    let spec = TableSpec {
        columns: columns.clone(),
        ..spec(false)
    };
    let mut t = TableIndex::new(spec.clone(), cfg(1_000), Some(dir)).unwrap();
    install(&mut t, &[], 0);
    t.checkpoint().unwrap();
    let dir: (Arc<dyn Fs>, PathBuf) = (Arc::new(fs.crash()), PathBuf::from("/w/t42"));
    TableIndex::recover(spec, cfg(1_000), dir).unwrap()
}

#[test]
fn vs10_the_manifest_rename_survives_a_crash_only_after_its_directory_is_synced() {
    let columns = vec![ColumnSpec::Dense {
        id: DENSE,
        dim: 3,
        seed: 5,
    }];
    let (back, damage) = checkpoint_then_crash(columns.clone());
    assert!(damage.is_empty(), "{damage:?}");
    assert_eq!(back.ranges(), vec![R]);
    // LSM-10: without the directory sync the crash loses the rename, and the range with it.
    let (back, _) = with_mutant("manifest_without_dir_sync", || {
        checkpoint_then_crash(columns)
    });
    assert!(back.ranges().is_empty());
}

#[test]
fn vs10_a_new_checkpoint_directory_survives_a_crash_only_after_its_parents_are_synced() {
    // No column: only the table's own checkpoint creates `/w/t42`.
    let (back, damage) = checkpoint_then_crash(Vec::new());
    assert!(damage.is_empty(), "{damage:?}");
    assert_eq!(back.ranges(), vec![R]);
    let (back, _) = with_mutant("checkpoint_dir_without_parent_sync", || {
        checkpoint_then_crash(Vec::new())
    });
    assert!(back.ranges().is_empty());
}
