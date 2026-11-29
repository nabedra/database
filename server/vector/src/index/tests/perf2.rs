use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;

#[derive(Clone, Default)]
struct CountRotations(Arc<AtomicUsize>);

impl Codec for CountRotations {
    type Block = <ExactCodec as Codec>::Block;
    type Query = <ExactCodec as Codec>::Query;

    fn rotate(&self, dir: &[f32]) -> Vec<f32> {
        self.0.fetch_add(1, Ordering::Relaxed);
        ExactCodec.rotate(dir)
    }

    fn rotation_cache_capacity(&self) -> usize {
        16
    }

    fn block(&self) -> Self::Block {
        ExactCodec.block()
    }

    fn push(&self, block: &mut Self::Block, dir: &[f32], centroid: &[f32], len: f32) {
        ExactCodec.push(block, dir, centroid, len);
    }

    fn swap_remove(&self, block: &mut Self::Block, i: usize) {
        ExactCodec.swap_remove(block, i);
    }

    fn query(&self, dir: &[f32], centroid: &[f32]) -> Self::Query {
        ExactCodec.query(dir, centroid)
    }

    fn scan(&self, q: &Self::Query, block: &Self::Block, out: &mut Vec<Estimate>) {
        ExactCodec.scan(q, block, out);
    }

    fn refine(&self, q: &Self::Query, block: &Self::Block, i: usize) -> Estimate {
        ExactCodec.refine(q, block, i)
    }
}

#[test]
fn vs07_split_reuses_row_rotations_across_shards() {
    let codec = CountRotations::default();
    let mut cfg = Config::new(schema(2, &[], None), 3);
    cfg.part_min = 0;
    let mut ix = serving(cfg, codec.clone(), None);
    let p = page(
        0,
        vec![
            (0, Some(row(&[1.0, 0.0], vec![], 0))),
            (1, Some(row(&[0.0, 1.0], vec![], 1))),
            (2, Some(row(&[0.0, 1.0], vec![], 2))),
        ],
    );
    feed(&mut ix, RANGE, &p);
    let source = *ix.shared.dir.first_key_value().unwrap().0;
    let before = codec.0.load(Ordering::Relaxed);
    assert!(ix.split(source));
    settle(&mut ix);
    assert_eq!(
        codec.0.load(Ordering::Relaxed) - before,
        2,
        "only the two new centroids rotate"
    );
    let pin = latest(&mut ix, None);
    let hits = ix.search(&pin, &query(Op::Dot, &[1.0, 0.0], 3)).unwrap();
    assert_eq!(images(&hits), [0, 1, 2]);
}

#[test]
fn vs07_filter_bitmap_yields_only_matching_rows_across_word_boundaries() {
    use std::ops::Bound::{Excluded, Included, Unbounded};

    use super::super::filter::evaluate;

    let mut vals = vec![Value::Int(1); 131];
    for (i, v) in [(0, i64::MIN), (63, -5), (64, -3), (130, i64::MAX)] {
        vals[i] = Value::Int(v);
    }
    let cols = [vals];
    let below_zero = Filter::Range(0, Unbounded, Excluded(Value::Int(0)));
    let above_max = Filter::Range(0, Excluded(Value::Int(i64::MAX)), Unbounded);
    let below_min = Filter::Range(0, Unbounded, Excluded(Value::Int(i64::MIN)));
    let last = Filter::Range(0, Included(Value::Int(i64::MAX)), Unbounded);
    let f = Filter::And(vec![
        Filter::Or(vec![below_zero, above_max, below_min, last]),
        Filter::Not(Box::new(Filter::Eq(0, Value::Int(-3)))),
    ]);
    let matching = |filter: &Filter| evaluate(filter, &cols, 131).ones().collect::<Vec<_>>();
    assert_eq!(matching(&f), [0, 63, 130]);
    let inverse = Filter::Not(Box::new(f));
    let expected: Vec<_> = (0..131).filter(|i| ![0, 63, 130].contains(i)).collect();
    assert_eq!(matching(&inverse), expected);
}

#[test]
fn vs07_high_recall_reads_on_when_one_of_many_units_may_reach_the_floor() {
    use super::super::scan::tests::reaches_floor;

    let few = || std::iter::repeat_n(-1.0, 299).chain([0.0]);
    assert!(!reaches_floor(few(), Op::Cosine, 0.99, 0.32));
    assert!(reaches_floor([0.0; 300], Op::Cosine, 0.99, 0.32));
    assert!(reaches_floor(few(), Op::Cosine, 1.0, 0.32));
    assert!(reaches_floor(few(), Op::Cosine, 0.99, 0.1), "a tie can rank");
}

#[test]
fn vs07_dot_at_095_budgets_for_more_than_four_unseen_units() {
    use super::super::scan::tests::reaches_floor;

    assert!(!reaches_floor([0.0; 4], Op::Dot, 0.95, 0.26));
    assert!(reaches_floor([0.0; 300], Op::Dot, 0.95, 0.26));
}

#[test]
fn vs07_strict_dot_reads_the_more_promising_populated_band_first() {
    struct First;
    impl StopRule for First {
        fn enough(&mut self, _: &Progress<'_>) -> bool {
            true
        }
    }

    // Both lengths fall in the same nominal band. The farther centroid's row
    // wins by length, which is visible in that partition's own band summary.
    let mut cfg = Config::new(schema(2, &[ColumnType::Int], Some(0)), 1);
    cfg.flat = 0;
    let mut ix = serving(cfg, ExactCodec, None);
    feed(
        &mut ix,
        RANGE,
        &page(
            0,
            vec![
                (0, Some(row(&[1.0, 0.0], vec![Value::Int(0)], 0))),
                (1, Some(row(&[1.33, 0.43], vec![Value::Int(1)], 1))),
            ],
        ),
    );
    let pin = latest(&mut ix, None);
    let q = Query { exact: false, recall: 0.95, ..query(Op::Dot, &[1.0, 0.0], 1) };
    let mut scan = ix.scan(&pin, &q, Box::new(First)).unwrap();
    assert!(!ix.visit(&mut scan).unwrap());
    assert_eq!(images(&ix.finish(scan).unwrap()), [1]);
}

// ----- rv-perf (Opus review, 2026-11-29): proof tests.

/// The ranked 0.99 rule is a fitted estimate, not a bound. One partition per group; the
/// outlier group's centroid points away from the query, yet it holds the best row by far.
/// Its radius admits that row (`Scan::reach`), but the stop rule never gets that far.
#[test]
#[ignore = "L27 accepts a single-query miss under the workload mean recall contract"]
fn rvperf_strict_dot_stops_before_a_unit_whose_row_beats_the_result() {
    let mut cfg = Config::new(schema(2, &[ColumnType::Int], Some(0)), 1);
    cfg.flat = 0;
    let mut ix = serving(cfg, ExactCodec, None);
    let mut changes = Vec::new();
    for g in 0..40u64 {
        let c = 0.99 - 0.01 * g as f32;
        let s = (1.0 - c * c).sqrt();
        changes.push((g, Some(row(&[c, s], vec![Value::Int(g as i64)], g))));
    }
    // The outlier: its centroid is made by the first row, which points away.
    changes.push((100, Some(row(&[-0.6, 0.8], vec![Value::Int(100)], 100))));
    changes.push((101, Some(row(&[1.393, 0.1397], vec![Value::Int(100)], 101))));
    feed(&mut ix, RANGE, &page(0, changes));
    settle(&mut ix);
    let pin = latest(&mut ix, None);
    let exact = ix.search(&pin, &query(Op::Dot, &[1.0, 0.0], 1)).unwrap();
    assert_eq!(images(&exact), [101], "brute force");
    let q = Query { exact: false, recall: 0.99, ..query(Op::Dot, &[1.0, 0.0], 1) };
    let approx = ix.search(&pin, &q).unwrap();
    assert_eq!(images(&approx), [101], "the 0.99 scan stopped before the outlier unit");
}

/// A band keeps the longest length placed in it, not only its first one: removing
/// `band.hi = band.hi.max(len)` (shard.rs) survives every other test.
#[test]
fn rvperf_a_later_longer_row_raises_its_band_promise() {
    struct First;
    impl StopRule for First {
        fn enough(&mut self, _: &Progress<'_>) -> bool {
            true
        }
    }
    let mut cfg = Config::new(schema(2, &[ColumnType::Int], Some(0)), 1);
    cfg.flat = 0;
    let mut ix = serving(cfg, ExactCodec, None);
    let changes = vec![
        (0, Some(row(&[1.0, 0.0], vec![Value::Int(0)], 0))),
        // Group 1: a short row first, then a longer one in the same nominal band.
        (1, Some(row(&[0.95, 0.312], vec![Value::Int(1)], 1))),
        (2, Some(row(&[1.3205, 0.4337], vec![Value::Int(1)], 2))),
    ];
    feed(&mut ix, RANGE, &page(0, changes));
    let pin = latest(&mut ix, None);
    let q = Query { exact: false, recall: 0.95, ..query(Op::Dot, &[1.0, 0.0], 1) };
    let mut scan = ix.scan(&pin, &q, Box::new(First)).unwrap();
    assert!(!ix.visit(&mut scan).unwrap());
    assert_eq!(images(&ix.finish(scan).unwrap()), [2]);
}
