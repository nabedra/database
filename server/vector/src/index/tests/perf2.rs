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
    use super::super::scan::{excess_bound, unit_confidence};

    let excess = [-0.1, 0.1].repeat(16);
    let enough = |recall, entries| {
        RecallEstimate.enough(&Progress {
            limit: 10,
            recall,
            units: 32,
            origins: &[0; 10],
            floor: 0.4,
            reach: excess_bound(&excess, 32, unit_confidence(Op::Cosine, recall, entries)),
        })
    };
    assert!(enough(0.99, 4));
    assert!(!enough(0.99, 100_000));
    assert_eq!(unit_confidence(Op::Cosine, 0.95, 4), unit_confidence(Op::Cosine, 0.95, 100_000));
    assert!(enough(0.95, 100_000));
}

#[test]
fn vs07_dot_at_095_budgets_for_more_than_four_unseen_units() {
    use super::super::scan::{excess_bound, unit_confidence};

    let excess = [-0.1, 0.1].repeat(16);
    let enough = |op| {
        RecallEstimate.enough(&Progress {
            limit: 10,
            recall: 0.95,
            units: 32,
            origins: &[0; 10],
            floor: 0.25,
            reach: excess_bound(&excess, 32, unit_confidence(op, 0.95, 100_000)),
        })
    };
    assert!(enough(Op::Cosine));
    assert!(!enough(Op::Dot));
}
