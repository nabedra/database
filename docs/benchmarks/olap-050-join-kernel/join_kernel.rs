use std::collections::{BTreeMap, HashMap};
use std::hint::black_box;
use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::Instant;

type Key = Option<i64>;
type Row = (Key, Option<i64>);
type Aggregate = (u64, Option<i64>);
type Outcome = Result<BTreeMap<String, Aggregate>, &'static str>;
type Kernel = fn(&[Row], &[Nation]) -> Option<Outcome>;

#[derive(Default)]
struct Totals {
    count: u128,
    sum: Option<i128>,
}

impl Totals {
    fn add(&mut self, copies: u64, cents: Option<i64>) {
        if copies == 0 {
            return;
        }
        self.count += u128::from(copies);
        if let Some(cents) = cents {
            let contribution = i128::from(cents) * i128::from(copies);
            self.sum = Some(self.sum.unwrap_or_default() + contribution);
        }
    }

    fn finish(self) -> Result<Aggregate, &'static str> {
        let count = u64::try_from(self.count).map_err(|_| "count overflow")?;
        let sum = self
            .sum
            .map(i64::try_from)
            .transpose()
            .map_err(|_| "sum overflow")?;
        Ok((count, sum))
    }
}

#[derive(Debug)]
struct Nation {
    key: Key,
    name: String,
}

struct Groups<'a> {
    names: Vec<&'a str>,
    totals: Vec<Totals>,
}

impl<'a> Groups<'a> {
    fn build(nations: &'a [Nation]) -> (Self, Vec<(Key, usize)>) {
        let mut names = Vec::new();
        let mut ids = HashMap::new();
        let rows = nations
            .iter()
            .map(|nation| {
                let name = nation.name.as_str();
                let id = *ids.entry(name).or_insert_with(|| {
                    names.push(name);
                    names.len() - 1
                });
                (nation.key, id)
            })
            .collect();
        let totals = names.iter().map(|_| Totals::default()).collect();
        (Self { names, totals }, rows)
    }

    fn finish(self) -> Outcome {
        self.names
            .into_iter()
            .zip(self.totals)
            .filter(|(_, totals)| totals.count != 0)
            .map(|(name, totals)| Ok((name.to_owned(), totals.finish()?)))
            .collect()
    }
}

fn dense(suppliers: &[Row], nations: &[Nation]) -> Option<Outcome> {
    let mut keys = nations.iter().filter_map(|nation| nation.key);
    let Some(first) = keys.next() else {
        return Some(Ok(BTreeMap::new()));
    };
    let (min, max) = keys.fold((first, first), |(min, max), key| {
        (min.min(key), max.max(key))
    });
    let span = i128::from(max) - i128::from(min) + 1;
    let limit = nations.len().saturating_mul(4).clamp(64, 65_536);
    if span > limit as i128 {
        return None;
    }

    let (mut groups, rows) = Groups::build(nations);
    let mut index = vec![Vec::new(); span as usize];
    for (key, id) in rows {
        if let Some(key) = key {
            index[(key - min) as usize].push(id);
        }
    }

    for &(key, cents) in suppliers {
        if let Some(key) = key
            && (min..=max).contains(&key)
        {
            for &id in &index[(key - min) as usize] {
                groups.totals[id].add(1, cents);
            }
        }
    }
    Some(groups.finish())
}

fn hash(suppliers: &[Row], nations: &[Nation]) -> Option<Outcome> {
    let (mut groups, rows) = Groups::build(nations);
    let mut index = HashMap::<i64, Vec<usize>>::with_capacity(nations.len());
    for (key, id) in rows {
        if let Some(key) = key {
            index.entry(key).or_default().push(id);
        }
    }
    for &(key, cents) in suppliers {
        if let Some(key) = key
            && let Some(ids) = index.get(&key)
        {
            for &id in ids {
                groups.totals[id].add(1, cents);
            }
        }
    }
    Some(groups.finish())
}

fn nested(suppliers: &[Row], nations: &[Nation]) -> Option<Outcome> {
    let (mut groups, rows) = Groups::build(nations);
    for &(key, cents) in suppliers {
        if key.is_some() {
            for &(build_key, id) in &rows {
                if key == build_key {
                    groups.totals[id].add(1, cents);
                }
            }
        }
    }
    Some(groups.finish())
}

// Enumerate each matching pair in the opposite visitation order.
fn oracle(suppliers: &[Row], nations: &[Nation]) -> Outcome {
    let mut groups = BTreeMap::<String, (u128, Option<i128>)>::new();
    for nation in nations {
        for &(supplier_nation, cents) in suppliers {
            if nation.key.is_some() && nation.key == supplier_nation {
                let (count, sum) = groups.entry(nation.name.clone()).or_default();
                *count += 1;
                if let Some(cents) = cents {
                    *sum = Some(sum.unwrap_or_default() + i128::from(cents));
                }
            }
        }
    }
    groups
        .into_iter()
        .map(|(name, (count, sum))| {
            let count = u64::try_from(count).map_err(|_| "count overflow")?;
            let sum = sum
                .map(i64::try_from)
                .transpose()
                .map_err(|_| "sum overflow")?;
            Ok((name, (count, sum)))
        })
        .collect()
}

const KERNELS: [(&str, Kernel); 3] = [("dense", dense), ("hash", hash), ("nested", nested)];

fn verify(label: &str, suppliers: &[Row], nations: &[Nation], dense_allowed: bool) -> Outcome {
    let expected = oracle(suppliers, nations);
    for (name, kernel) in KERNELS {
        let expected = if name == "dense" && !dense_allowed {
            None
        } else {
            Some(&expected)
        };
        assert_eq!(
            kernel(suppliers, nations).as_ref(),
            expected,
            "{label}: {name}"
        );
    }
    eprintln!("{label}: {expected:?}; dense eligible: {dense_allowed}");
    expected
}

fn verify_edges() {
    fn nation(key: Key, name: &str) -> Nation {
        Nation {
            key,
            name: name.to_owned(),
        }
    }

    let groups = verify(
        "duplicate, NULL, unmatched, negative and skew",
        &[
            (Some(-3), Some(5)),
            (Some(-3), None),
            (Some(-3), Some(-9)),
            (Some(-3), Some(12)),
            (Some(-2), Some(5)),
            (Some(7), Some(80)),
            (None, Some(99)),
        ],
        &[
            nation(Some(-3), "A"),
            nation(Some(-3), "B"),
            nation(Some(-3), "A"),
            nation(None, "NULL"),
            nation(Some(-2), "B"),
        ],
        true,
    )
    .unwrap();
    assert_eq!(
        groups,
        BTreeMap::from([
            ("A".to_owned(), (8, Some(16))),
            ("B".to_owned(), (5, Some(13)))
        ])
    );
    verify(
        "sparse extreme signed keys",
        &[
            (Some(i64::MIN), Some(9)),
            (Some(i64::MAX), Some(-3)),
            (Some(0), Some(99)),
        ],
        &[nation(Some(i64::MIN), "A"), nation(Some(i64::MAX), "B")],
        false,
    )
    .unwrap();
    assert!(
        verify(
            "NULL-only build",
            &[(None, Some(15))],
            &[nation(None, "A")],
            true
        )
        .unwrap()
        .is_empty()
    );
    assert_eq!(
        verify(
            "NULL-only aggregate payload",
            &[(Some(3), None)],
            &[nation(Some(3), "A")],
            true
        )
        .unwrap()["A"],
        (1, None),
    );
    verify(
        "maximum signed key",
        &[(Some(i64::MAX), Some(7)), (Some(i64::MIN), Some(9))],
        &[nation(Some(i64::MAX), "A")],
        true,
    )
    .unwrap();
    for cents in [i64::MAX, i64::MIN] {
        assert_eq!(
            verify(
                "sum overflow",
                &[(Some(4), Some(cents))],
                &[nation(Some(4), "A"), nation(Some(4), "A")],
                true
            ),
            Err("sum overflow")
        );
    }
    assert_eq!(
        verify(
            "cancellation after wide accumulator",
            &[
                (Some(4), Some(i64::MAX)),
                (Some(4), Some(1)),
                (Some(4), Some(-1))
            ],
            &[nation(Some(4), "A")],
            true
        )
        .unwrap()["A"],
        (3, Some(i64::MAX))
    );
    assert_eq!(
        Totals {
            count: u128::from(u64::MAX) + 1,
            sum: None
        }
        .finish(),
        Err("count overflow"),
    );
    eprintln!("count overflow guard: verified with a preassembled accumulator");
}
// The fixture exports are JSONL with integer-only nation and cents fields.
fn integer_field(line: &str, field: &str) -> Option<i64> {
    let marker = format!("\"{field}\"");
    let (_, value) = line.split_once(&marker).expect("fixture field");
    let value = value.trim_start().strip_prefix(':').expect("colon");
    let value = value.split([',', '}']).next().unwrap().trim();
    if value == "null" {
        return None;
    }
    Some(value.parse().expect("signed integer fixture value"))
}

fn read<T>(path: &Path, parse: impl Fn(&str) -> T) -> Vec<T> {
    BufReader::new(std::fs::File::open(path).unwrap())
        .lines()
        .map(|line| parse(&line.unwrap()))
        .collect()
}

fn main() {
    const ROUNDS: usize = 21;
    const BATCH: u32 = 8;
    let path = std::env::args()
        .nth(1)
        .expect("usage: join-kernel <SF10 JSONL directory>");
    let path = Path::new(&path);
    let suppliers = read(&path.join("supplier.jsonl"), |line| {
        (integer_field(line, "nation"), integer_field(line, "cents"))
    });
    let nations = read(&path.join("nation.jsonl"), |line| {
        let (_, quoted) = line.split_once("\"name\"").expect("nation name field");
        let text = quoted.trim_start().strip_prefix(':').expect("colon");
        let name = text
            .trim_start()
            .strip_prefix('"')
            .expect("quoted name")
            .split('"')
            .next()
            .unwrap();
        assert!(
            !name.contains('\\'),
            "fixture name requires JSON unescaping"
        );
        Nation {
            key: integer_field(line, "nation"),
            name: name.to_owned(),
        }
    });
    assert_eq!((suppliers.len(), nations.len()), (100_000, 25));

    verify_edges();
    let expected = verify("SF10", &suppliers, &nations, true).unwrap();
    assert_eq!(expected.len(), 25);
    assert_eq!(expected.values().map(|group| group.0).sum::<u64>(), 100_000);
    assert_eq!(
        expected.values().map(|group| group.1.unwrap()).sum::<i64>(),
        45_182_517_428
    );
    let orders = [
        [0, 1, 2],
        [1, 2, 0],
        [2, 0, 1],
        [0, 2, 1],
        [2, 1, 0],
        [1, 0, 2],
    ];
    let mut samples = [Vec::new(), Vec::new(), Vec::new()];
    println!("round,position,kernel,iterations,batch_ns,ns_per_iteration");
    for round in 0..ROUNDS {
        for (position, index) in orders[round % orders.len()].into_iter().enumerate() {
            let (name, kernel) = KERNELS[index];
            let start = Instant::now();
            let mut observed = None;
            for _ in 0..BATCH {
                observed = black_box(kernel(black_box(&suppliers), black_box(&nations)));
            }
            let elapsed = start.elapsed().as_nanos();
            assert_eq!(
                observed.as_ref().map(|result| result.as_ref()),
                Some(Ok(&expected))
            );
            let per_iteration = elapsed as f64 / f64::from(BATCH);
            println!(
                "{},{},{name},{BATCH},{elapsed},{per_iteration:.3}",
                round + 1,
                position + 1
            );
            samples[index].push(per_iteration);
        }
    }
    for ((name, _), times) in KERNELS.into_iter().zip(&mut samples) {
        times.sort_unstable_by(f64::total_cmp);
        eprintln!(
            "{name}: n={ROUNDS}, median={:.3} us, p95={:.3} us, p99={:.3} us, range={:.3}..{:.3} us",
            times[ROUNDS / 2] / 1000.0,
            times[(ROUNDS * 95).div_ceil(100) - 1] / 1000.0,
            times[(ROUNDS * 99).div_ceil(100) - 1] / 1000.0,
            times[0] / 1000.0,
            times[ROUNDS - 1] / 1000.0,
        );
    }
}
