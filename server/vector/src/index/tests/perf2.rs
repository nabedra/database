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
