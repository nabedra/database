//! Task I: `query.rank` and `query.rank_many` on the gateway, against
//! `testkit::FakeWorker` (brute force over an in-memory table, with gaps,
//! overlaps, stale spans, slow replicas, `CutTooNew` and refusals), a stateful
//! Control and Catalog, and `testkit::FakeQueryEmbedder`.
use super::{MUTANT, RankPorts, Ranker, SearchCatalog, coverage, merge};
use crate::{
    oltp::mvcc::{
        catalog::{CatalogSearchColumn, CatalogSearchKind, ColumnLife},
        store::KeySpan,
        vector::{SearchColumn, VectorKind},
    },
    oltp_replication::{
        search_rpc::*,
        types::{Digest, GroupIdentity, GroupKind, Text, WorkerEnrollment},
    },
    oltp_runtime::search::{
        ports::{SearchControl, SearchFuture},
        testkit::{
            FakeQueryEmbedder, FakeWorker,
            brute::{self, Brute, BruteTable, FakeReplica, ProbeValue},
        },
    },
    protocol::{
        ErrorCode, Fusion, Key, Operation, ProtocolError, Query, RankOp, RankValue, Ranking,
        Request, Row, Scalar, TableDescriptor, Vector, parse_oltp_request,
    },
};
use nabedra_check::r#gen::Gen;
use nabedra_protocol::query_semantics::matches_filter;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use uuid::Uuid;

mod sdk;

const TABLE: Uuid = Uuid::from_u128(0x7a);
const SCHEMA_EPOCH: u64 = 3;
const DOCS: &str = r#"{"id":"00000000-0000-0000-0000-00000000007a","name":"docs","schema":{"id":"utf8","tenant":"utf8","year":"int64","tags":{"type":"list","item":"utf8"},"body":"utf8","v":{"type":"vector","dim":4},"s":{"type":"vector","sparse":true},"t":{"type":"list","item":{"type":"vector","dim":2}},"e":{"type":"vector","dim":3}},"key":"id","format":"parquet","full_text":{"body":"english"},"embed":{"e":{"source":"body","model":"m1"}}}"#;

// ---- the world: a table, its ranges, Control, the Catalog, the workers ----

fn group(n: u128) -> GroupIdentity {
    GroupIdentity {
        cluster_id: Uuid::from_u128(1),
        database: Text::new("db".to_owned()).unwrap(),
        group_id: Uuid::from_u128(0x100 + n),
        kind: GroupKind::Data {
            table_id: TABLE,
            shard_id: Uuid::from_u128(0x200 + n),
        },
        group_format_version: 1,
    }
}
fn worker(n: usize) -> Uuid {
    Uuid::from_u128(0x1000 + n as u128)
}
fn key(s: &str) -> Key {
    Key::Utf8(s.to_owned())
}
fn span(start: Option<&str>, end: Option<&str>) -> KeySpan {
    KeySpan {
        start: start.map(key),
        end: end.map(key),
    }
}
/// Ranges cut at `splits`, numbered from `first`.
fn ranges(splits: &[Key], first: u128) -> Vec<QueryRange> {
    let mut bounds: Vec<Option<Key>> = vec![None];
    bounds.extend(splits.iter().cloned().map(Some));
    bounds.push(None);
    bounds
        .windows(2)
        .enumerate()
        .map(|(i, w)| QueryRange {
            group: group(first + i as u128),
            routing_epoch: 1,
            span: KeySpan {
                start: w[0].clone(),
                end: w[1].clone(),
            },
        })
        .collect()
}
fn member(id: Uuid, zone: &str) -> SearchMember {
    SearchMember {
        database: Text::new("db".to_owned()).unwrap(),
        role: SearchRole::Worker,
        enrollment: WorkerEnrollment {
            worker_id: id,
            incarnation: Uuid::from_u128(9),
            certificate_sha256: Digest::from_bytes([7; 32]),
            endpoint: Text::new("127.0.0.1:1".to_owned()).unwrap(),
            server_name: Text::new("w".to_owned()).unwrap(),
            enrollment_revision: 1,
        },
        zone: Text::new(zone.to_owned()).unwrap(),
        budget_bytes: 1 << 30,
    }
}
/// Column incarnations, by name.
type Ids = Vec<(u16, String)>;
fn brute_columns(table: &TableDescriptor, ids: &Ids) -> Vec<(u16, String, bool)> {
    ids.iter()
        .map(|(id, n)| (*id, n.clone(), !table.schema[n].is_vector()))
        .collect()
}
/// One incarnation per vector and full-text column, numbered in schema order.
fn ids_of(table: &TableDescriptor) -> Ids {
    table
        .schema
        .iter()
        .filter(|(name, ty)| ty.is_vector() || table.search.full_text.contains_key(*name))
        .enumerate()
        .map(|(i, (name, _))| (i as u16 + 1, name.clone()))
        .collect()
}
fn id_of(ids: &Ids, name: &str) -> u16 {
    ids.iter().find(|(_, n)| n == name).unwrap().0
}
/// The published columns Control lists for `ids`.
fn columns(table: &TableDescriptor, ids: &Ids) -> Vec<CatalogSearchColumn> {
    use crate::protocol::ColumnType;
    fn text<const N: usize>(s: &str) -> Text<N> {
        Text::new(s.to_owned()).unwrap()
    }
    ids.iter()
        .map(|(id, name)| {
            let vector = |kind, dim| {
                CatalogSearchKind::Vector(SearchColumn {
                    id: *id,
                    kind,
                    dim,
                    source: table.search.embed.get(name).map(|e| text(&e.source)),
                })
            };
            CatalogSearchColumn {
                id: *id,
                name: text(name),
                kind: match table.schema[name] {
                    ColumnType::Vector(dim) => vector(VectorKind::Dense, u32::from(dim)),
                    ColumnType::SparseVector => vector(VectorKind::Sparse, 0),
                    ColumnType::VectorList(dim) => vector(VectorKind::Multi, u32::from(dim)),
                    _ => CatalogSearchKind::FullText {
                        column: text(name),
                        language: text(&table.search.full_text[name]),
                    },
                },
                state: ColumnLife::Ready,
            }
        })
        .collect()
}

struct ControlState {
    assignment: Option<SearchAssignment>,
    ranges: Vec<QueryRange>,
    columns: Vec<CatalogSearchColumn>,
    members: Vec<SearchMember>,
    /// Ranges per `Routes` page.
    page: usize,
}
struct TestControl {
    state: Mutex<ControlState>,
    reads: Mutex<usize>,
    catalog: Arc<TestCatalog>,
}
async fn delay_route_call(block: bool) {
    if block {
        nabedra_rt::time::sleep(super::GATEWAY_DEADLINE * 2).await;
    }
}
impl SearchControl for TestControl {
    fn assignment<'a>(&'a self, _table_id: Uuid) -> SearchFuture<'a, Option<SearchAssignment>> {
        *self.reads.lock().unwrap() += 1;
        let a = self.state.lock().unwrap().assignment.clone();
        let block = self.catalog.blocked("assignment");
        Box::pin(async move {
            delay_route_call(block).await;
            Ok(a)
        })
    }
    fn members<'a>(&'a self) -> SearchFuture<'a, Vec<SearchMember>> {
        let m = self.state.lock().unwrap().members.clone();
        let block = self.catalog.blocked("members");
        Box::pin(async move {
            delay_route_call(block).await;
            Ok(m)
        })
    }
    fn models<'a>(&'a self) -> SearchFuture<'a, Vec<EmbedModel>> {
        Box::pin(async move { Ok(Vec::new()) })
    }
    fn report<'a>(&'a self, _report: SearchReport) -> SearchFuture<'a, ()> {
        Box::pin(async move { Ok(()) })
    }
    fn routes<'a>(&'a self, req: RoutesRequest) -> SearchFuture<'a, RoutesReply> {
        let state = self.state.lock().unwrap();
        let from = req.after.map_or(0, |cursor| cursor.page_id.as_u128() as usize);
        let descriptor = self.catalog.0.lock().unwrap().clone().unwrap();
        assert_eq!(req.table_id, descriptor.id);
        let page = state.page.min(usize::from(req.max)).max(1);
        let shards: Vec<_> = state.ranges[from..]
            .iter()
            .take(page)
            .map(|r| crate::oltp::mvcc::catalog::ShardRoute {
                group: r.group.clone(),
                span: r.span.clone(),
                schema_epoch: SCHEMA_EPOCH,
                routing_epoch: r.routing_epoch,
            })
            .collect();
        let next = from + shards.len();
        let next = (next < state.ranges.len()).then(|| RoutesCursor {
            page_id: Uuid::from_u128(next as u128),
            table_version: crate::oltp_replication::types::CommitTs::new(1).unwrap(),
            shard_offset: 0,
        });
        let reply = RoutesReply {
            descriptor,
            schema_epoch: SCHEMA_EPOCH,
            routing_epoch: 1,
            shards,
            next,
            building_embeddings: Vec::new(),
            columns: state.columns.clone(),
        };
        let block = self.catalog.blocked("routes") || (from > 0 && self.catalog.blocked("next page"));
        Box::pin(async move {
            delay_route_call(block).await;
            Ok(reply)
        })
    }
}
struct TestCatalog(Mutex<Option<TableDescriptor>>, Mutex<Option<&'static str>>);
impl TestCatalog {
    fn blocked(&self, method: &str) -> bool {
        *self.1.lock().unwrap() == Some(method)
    }
}
impl SearchCatalog for TestCatalog {
    fn describe<'a>(&'a self, _table_id: Uuid) -> SearchFuture<'a, Option<(TableDescriptor, u64)>> {
        let d = self.0.lock().unwrap().clone();
        let block = self.blocked("describe");
        Box::pin(async move {
            delay_route_call(block).await;
            Ok(d.map(|d| (d, SCHEMA_EPOCH)))
        })
    }
}

struct World {
    ranker: Arc<Ranker>,
    control: Arc<TestControl>,
    catalog: Arc<TestCatalog>,
    workers: Arc<FakeWorker>,
    embedder: Arc<FakeQueryEmbedder>,
}
type Versions = Vec<(Key, u64, Option<Row>)>;

impl World {
    /// `shards[i]` lists the ranges of search shard `i`; its replicas are
    /// workers `2i` (zone z1, the gateway's) and `2i + 1` (z2).
    fn new(descriptor: &str, versions: Versions, ranges: Vec<QueryRange>, shards: &[Vec<usize>]) -> Self {
        let descriptor: TableDescriptor = serde_json::from_str(descriptor).unwrap();
        let ids = ids_of(&descriptor);
        let mut ranges = ranges;
        for range in &mut ranges {
            if let GroupKind::Data { table_id, .. } = &mut range.group.kind {
                *table_id = descriptor.id;
            }
        }
        let table = BruteTable {
            columns: brute_columns(&descriptor, &ids),
            descriptor: descriptor.clone(),
            versions,
        };
        let workers = FakeWorker::brute(Brute {
            table: Arc::new(table),
            replicas: HashMap::new(),
        });
        let catalog = Arc::new(TestCatalog(Mutex::new(Some(descriptor.clone())), Mutex::new(None)));
        let control = Arc::new(TestControl {
            state: Mutex::new(ControlState {
                assignment: None,
                ranges: Vec::new(),
                columns: columns(&descriptor, &ids),
                members: Vec::new(),
                page: 2,
            }),
            reads: Mutex::new(0),
            catalog: catalog.clone(),
        });
        let embedder = Arc::new(FakeQueryEmbedder::default());
        let ranker = Ranker::new(RankPorts {
            control: control.clone(),
            catalog: catalog.clone(),
            workers: workers.clone(),
            embedder: embedder.clone(),
            zone: "z1".to_owned(),
        });
        let world = Self {
            ranker,
            control,
            catalog,
            workers,
            embedder,
        };
        world.place(ranges, shards, 1);
        world
    }
    fn docs(versions: Versions, splits: &[&str], shards: &[Vec<usize>]) -> Self {
        let splits: Vec<Key> = splits.iter().map(|s| key(s)).collect();
        Self::new(DOCS, versions, ranges(&splits, 0), shards)
    }
    /// Control's assignment and the workers' holdings: every replica holds
    /// exactly its shard's ranges.
    fn place(&self, ranges: Vec<QueryRange>, shards: &[Vec<usize>], epoch: u64) {
        let mut state = self.control.state.lock().unwrap();
        let mut members = Vec::new();
        let mut search = Vec::new();
        for (i, shard) in shards.iter().enumerate() {
            let held: Vec<QueryRange> = shard.iter().map(|&r| ranges[r].clone()).collect();
            for (j, zone) in [(2 * i, "z1"), (2 * i + 1, "z2")] {
                members.push(member(worker(j), zone));
                self.workers.replica(worker(j), |r| {
                    *r = FakeReplica {
                        holds: held.clone(),
                        floor: r.floor,
                        bound: r.bound,
                        ..Default::default()
                    }
                });
            }
            search.push(SearchShard {
                spans: held.iter().map(|r| r.span.clone()).collect(),
                replicas: [2 * i, 2 * i + 1]
                    .iter()
                    .map(|&j| SearchReplica {
                        worker_id: worker(j),
                        since_epoch: epoch,
                        draining: None,
                    })
                    .collect(),
            });
        }
        state.assignment = Some(SearchAssignment {
            table_id: self.catalog.0.lock().unwrap().as_ref().unwrap().id,
            epoch,
            shards: search,
            next: None,
        });
        state.ranges = ranges;
        state.members = members;
    }
    fn table(&self) -> Arc<BruteTable> {
        self.workers.brute.lock().unwrap().as_ref().unwrap().table.clone()
    }
    fn ids(&self) -> Ids {
        self.table().columns.iter().map(|(id, n, _)| (*id, n.clone())).collect()
    }
    /// New incarnations: Control publishes them and the workers serve them.
    fn reincarnate(&self, ids: Ids) {
        let mut brute = self.workers.brute.lock().unwrap();
        let brute = brute.as_mut().unwrap();
        let old = &brute.table;
        self.control.state.lock().unwrap().columns = columns(&old.descriptor, &ids);
        brute.table = Arc::new(BruteTable {
            columns: brute_columns(&old.descriptor, &ids),
            descriptor: old.descriptor.clone(),
            versions: old.versions.clone(),
        });
    }
    fn each_replica(&self, f: impl Fn(&mut FakeReplica)) {
        let mut brute = self.workers.brute.lock().unwrap();
        brute.as_mut().unwrap().replicas.values_mut().for_each(f);
    }
    async fn call(&self, operation: &str, payload: Value) -> Result<Value, ProtocolError> {
        let request = request(operation, payload);
        let response = self.ranker.rank(&request).await?;
        assert_eq!(response.status, 200);
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        Ok(body["data"].clone())
    }
    /// The gateway's answer and the brute-force one, as (key, score) lists.
    async fn compare(&self, operation: &str, payload: Value, cut: Option<u64>) -> Result<(), String> {
        let request = request(operation, payload.clone());
        let embedded: Vec<Arc<[f32]>> = Vec::new();
        let expected = reference(&self.table(), &request, &embedded, cut);
        let data = self
            .call(operation, payload.clone())
            .await
            .map_err(|e| format!("{e} for {payload}"))?;
        let got = lists(&data, operation == "query.rank_many");
        if got != expected {
            return Err(format!("gateway {got:?}\nbrute   {expected:?}\nfor {payload}"));
        }
        Ok(())
    }
}

fn request(operation: &str, payload: Value) -> Request {
    let body = json!({
        "request_id": "00000000-0000-0000-0000-0000000000aa",
        "operation": operation,
        "payload": payload,
    });
    parse_oltp_request(&serde_json::to_vec(&body).unwrap()).unwrap()
}
fn lists(data: &Value, many: bool) -> Vec<Vec<(Key, f32)>> {
    let one = |rows: &Value| {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|r| (key(r["id"].as_str().unwrap()), r["_score"].as_f64().unwrap() as f32))
            .collect::<Vec<_>>()
    };
    if many {
        data.as_array().unwrap().iter().map(one).collect()
    } else {
        vec![one(data)]
    }
}
fn vector(v: Vector) -> Value {
    serde_json::to_value(Scalar::Vector(Box::new(v))).unwrap()
}
fn dense(v: &[f32]) -> Value {
    vector(Vector::Dense(v.to_vec()))
}
fn ranking(column: &str, op: &str, value: Value) -> Value {
    json!({"column": column, "op": op, "value": value})
}
fn rank(select: &[&str], filter: Value, limit: u64, rank: Value) -> Value {
    json!({"table_id": TABLE, "query": {"select": select, "filter": filter, "limit": limit}, "rank": rank})
}
fn simple(column: &str, op: &str, value: Value, limit: u64) -> Value {
    rank(&["id"], Value::Null, limit, json!({"rankings": [ranking(column, op, value)]}))
}

// ---- brute force over the whole table, the gateway rules applied once ----

/// The expected result of `request` over every row of `table` at `cut`:
/// lists truncated at `candidates` (fused) or at `max(limit, rerank pool)`,
/// fusion by reciprocal rank, rerank of the fused top, then `limit`.
/// `embedded[i]` is the vector of the i-th query string, in request order.
fn reference(
    table: &BruteTable,
    request: &Request,
    embedded: &[Arc<[f32]>],
    cut: Option<u64>,
) -> Vec<Vec<(Key, f32)>> {
    let (query, options, rankings, many) = match &request.operation {
        Operation::Rank(p) => (&p.query, &p.rank, &p.rank.rankings, false),
        Operation::RankMany(p) => (&p.query, &p.rank, &p.batch, true),
        _ => unreachable!(),
    };
    let filter = Query {
        select: None,
        filter: query.filter.clone(),
        order_by: None,
        limit: None,
    };
    let rows: Vec<(&Key, u64, &Row)> = table
        .visible(cut)
        .into_iter()
        .filter(|(_, _, row)| matches_filter(&filter, row))
        .collect();
    let all = table.visible(None);
    let mut texts = embedded.iter();
    let mut probe = |r: &Ranking| match &r.value {
        RankValue::Vector(v) => ProbeValue::of_vector(v),
        RankValue::Text(t) if r.op == RankOp::Match => ProbeValue::Text(t.clone()),
        RankValue::Text(_) => ProbeValue::Dense(texts.next().unwrap().to_vec()),
    };
    let scorer = |r: &Ranking, probe: ProbeValue| {
        let analyzer = table.analyzer(&r.column);
        let stats = analyzer.as_ref().map(|a| match &probe {
            ProbeValue::Text(q) => brute::count(
                a,
                q,
                all.iter().filter_map(|(_, _, row)| match row.get(&r.column) {
                    Some(Scalar::Utf8(d)) => Some(d.as_str()),
                    _ => None,
                }),
            ),
            _ => TextStats {
                docs: 0,
                words: 0,
                df: Vec::new(),
            },
        });
        let (op, column) = (r.op, r.column.clone());
        move |row: &Row| brute::score(op, &probe, row.get(&column), analyzer.as_ref().zip(stats.as_ref()))
    };
    let scorers: Vec<_> = rankings.iter().map(|r| (r.op, scorer(r, probe(r)))).collect();
    let rerank = options
        .rerank
        .as_ref()
        .map(|r| (r.ranking.op, scorer(&r.ranking, probe(&r.ranking)), r.candidates as usize));
    let limit = query.limit as usize;
    let pool = rerank.as_ref().map(|(_, _, p)| *p);
    let depth = if !many && rankings.len() > 1 {
        options.candidates as usize
    } else {
        limit.max(pool.unwrap_or(0)).max(1)
    };
    let take = pool.unwrap_or(limit);
    let lists: Vec<Vec<(Key, f32)>> = scorers
        .iter()
        .map(|(op, score)| {
            let mut list: Vec<(Key, f32)> = rows
                .iter()
                .filter_map(|(k, _, row)| Some(((*k).clone(), score(row)?)))
                .collect();
            list.sort_by(|a, b| brute::best(*op, (&a.0, a.1), (&b.0, b.1)));
            list.truncate(depth);
            list
        })
        .collect();
    let mut results: Vec<Vec<(Key, f32)>> = if many || lists.len() == 1 {
        lists.into_iter().map(|mut l| {
            l.truncate(take);
            l
        }).collect()
    } else {
        let weights = match &options.fusion {
            Fusion::Rrf => vec![1.0; lists.len()],
            Fusion::Weights(w) => w.clone(),
        };
        let mut sums: BTreeMap<Vec<u8>, (Key, f64)> = BTreeMap::new();
        for (list, w) in lists.iter().zip(&weights) {
            for (rank, (k, _)) in list.iter().enumerate() {
                let slot = sums
                    .entry(merge::key_bytes(k).to_vec())
                    .or_insert((k.clone(), 0.0));
                slot.1 += w / (60.0 + rank as f64 + 1.0);
            }
        }
        let mut fused: Vec<(Key, f32)> = sums
            .into_values()
            .map(|(k, s)| (k, (s as f32).clamp(f32::MIN, f32::MAX)))
            .collect();
        fused.sort_by(|a, b| brute::best(RankOp::Dot, (&a.0, a.1), (&b.0, b.1)));
        fused.truncate(take);
        vec![fused]
    };
    if let Some((op, score, _)) = &rerank {
        let by_key: HashMap<&Key, &Row> = rows.iter().map(|(k, _, r)| (*k, *r)).collect();
        for list in &mut results {
            let mut rated = Vec::new();
            let mut unrated = Vec::new();
            for (key, first_score) in std::mem::take(list) {
                match score(by_key[&key]) {
                    Some(score) => rated.push((key, score)),
                    None => unrated.push((key, first_score)),
                }
            }
            rated.sort_by(|a, b| brute::best(*op, (&a.0, a.1), (&b.0, b.1)));
            rated.extend(unrated);
            *list = rated;
        }
    }
    for list in &mut results {
        list.truncate(limit);
    }
    results
}

// ---- generated tables and queries ----

const WORDS: [&str; 8] = ["reset", "password", "login", "error", "network", "disk", "alpha", "beta"];
const SMALL: [f32; 7] = [-2.0, -1.0, -0.5, 0.0, 0.5, 1.0, 2.0];

fn small(g: &mut Gen) -> f32 {
    *g.pick(&SMALL)
}
fn nonzero(g: &mut Gen, n: usize) -> Vec<f32> {
    let mut v: Vec<f32> = (0..n).map(|_| small(g)).collect();
    if v.iter().all(|x| *x == 0.0) {
        v[0] = 1.0;
    }
    v
}
fn sparse(g: &mut Gen, nonzero: bool) -> Vector {
    let mut indices: Vec<u32> = (0..6).filter(|_| g.bool()).collect();
    if nonzero && indices.is_empty() {
        indices.push(g.below(6) as u32);
    }
    let mut weights: Vec<f32> = indices.iter().map(|_| small(g)).collect();
    if nonzero && weights.iter().all(|w| *w == 0.0) {
        weights[0] = 1.0;
    }
    Vector::Sparse { indices, weights }
}
fn multi(g: &mut Gen, count: u16, nonzero: bool) -> Vector {
    let mut values = Vec::new();
    for _ in 0..count {
        let v = if nonzero { self::nonzero(g, 2) } else { vec![small(g), small(g)] };
        values.extend(v);
    }
    Vector::Multi { values, count }
}
fn text(g: &mut Gen, max: u64) -> String {
    (0..1 + g.below(max)).map(|_| *g.pick(&WORDS)).collect::<Vec<_>>().join(" ")
}
fn row(g: &mut Gen, id: &str) -> Row {
    let mut row = Row::new();
    row.insert("id".into(), Scalar::Utf8(id.to_owned()));
    row.insert("tenant".into(), Scalar::Utf8((*g.pick(&["a", "b", "c"])).to_owned()));
    row.insert("year".into(), Scalar::Int64(2000 + g.below(5) as i64));
    let tags: Vec<String> = ["x", "y", "z"].iter().filter(|_| g.bool()).map(|t| t.to_string()).collect();
    row.insert("tags".into(), Scalar::Utf8List(tags.into()));
    row.insert("body".into(), Scalar::Utf8(text(g, 5)));
    let nullable = |g: &mut Gen, v: Vector| {
        if g.chance(1, 8) { Scalar::Null } else { Scalar::Vector(Box::new(v)) }
    };
    let v = Vector::Dense((0..4).map(|_| small(g)).collect());
    row.insert("v".into(), nullable(g, v));
    let s = sparse(g, false);
    row.insert("s".into(), nullable(g, s));
    let n = g.below(3) as u16;
    let t = multi(g, n, false);
    row.insert("t".into(), nullable(g, t));
    let e = Vector::Dense((0..3).map(|_| small(g)).collect());
    row.insert("e".into(), nullable(g, e));
    row
}
fn id(n: u64) -> String {
    format!("k{n:03}")
}
fn versions(g: &mut Gen, max: u64) -> Versions {
    let mut ids: Vec<u64> = (0..g.below(max)).map(|_| g.below(200)).collect();
    ids.sort_unstable();
    ids.dedup();
    let mut out = Versions::new();
    for n in ids {
        let id = id(n);
        out.push((key(&id), 1 + g.below(4), Some(row(g, &id))));
        // A newer version or a delete, seen only by reads at or after it.
        if g.chance(1, 4) {
            let newer = if g.chance(1, 3) { None } else { Some(row(g, &id)) };
            out.push((key(&id), 5 + g.below(4), newer));
        }
    }
    out
}
/// Split keys and shards of one or two consecutive ranges.
fn layout(g: &mut Gen) -> (Vec<String>, Vec<Vec<usize>>) {
    let mut splits: Vec<u64> = (0..g.below(5)).map(|_| 1 + g.below(198)).collect();
    splits.sort_unstable();
    splits.dedup();
    let n = splits.len() + 1;
    let mut shards = Vec::new();
    let mut i = 0;
    while i < n {
        let size = if i + 1 < n && g.bool() { 2 } else { 1 };
        shards.push((i..i + size).collect());
        i += size;
    }
    (splits.into_iter().map(id).collect(), shards)
}
fn gen_ranking(g: &mut Gen) -> Value {
    match g.below(4) {
        0 => {
            let op = *g.pick(&["cosine", "dot", "l2"]);
            let v = if op == "cosine" { nonzero(g, 4) } else { (0..4).map(|_| small(g)).collect() };
            ranking("v", op, dense(&v))
        }
        1 => {
            let op = *g.pick(&["cosine", "dot"]);
            ranking("s", op, vector(sparse(g, op == "cosine")))
        }
        2 => {
            let op = *g.pick(&["cosine", "dot"]);
            let n = 1 + g.below(2) as u16;
            ranking("t", op, vector(multi(g, n, op == "cosine")))
        }
        _ => ranking("body", "match", json!(text(g, 3))),
    }
}
fn gen_filter(g: &mut Gen) -> Value {
    let leaf = |g: &mut Gen| match g.below(7) {
        0 => json!({"op": "eq", "column": "tenant", "value": "a"}),
        1 => json!({"op": "ge", "column": "year", "value": 2002}),
        2 => json!({"op": "contains", "column": "tags", "value": "x"}),
        3 => json!({"op": "starts_with", "column": "id", "value": format!("k{}", g.below(2))}),
        4 => json!({"op": "lt", "column": "id", "value": id(g.below(200))}),
        5 => json!({"op": "ge", "column": "id", "value": id(g.below(200))}),
        _ => json!({"op": "eq", "column": "id", "value": id(g.below(200))}),
    };
    match g.below(5) {
        0 => Value::Null,
        1 => json!({"op": "and", "args": [leaf(g), leaf(g)]}),
        2 => json!({"op": "or", "args": [leaf(g), leaf(g)]}),
        _ => leaf(g),
    }
}
fn gen_options(g: &mut Gen, n: usize) -> Value {
    let fusion = if g.bool() {
        json!("rrf")
    } else {
        json!((0..n).map(|_| *g.pick(&[0.0, 0.5, 1.0, 2.0])).collect::<Vec<f64>>())
    };
    let rerank = if g.chance(1, 3) {
        json!({"ranking": gen_ranking(g), "candidates": 1 + g.below(12)})
    } else {
        Value::Null
    };
    json!({"fusion": fusion, "candidates": 1 + g.below(12), "rerank": rerank})
}
fn gen_query(g: &mut Gen) -> (&'static str, Value) {
    let filter = gen_filter(g);
    let limit = g.below(12);
    if g.chance(1, 3) {
        let batch: Vec<Value> = (0..1 + g.below(3)).map(|_| gen_ranking(g)).collect();
        let mut options = gen_options(g, 1);
        options["rankings"] = json!([]);
        let mut payload = rank(&["id"], filter, limit, options);
        payload["batch"] = json!(batch);
        ("query.rank_many", payload)
    } else {
        let n = 1 + g.below(3) as usize;
        let mut options = gen_options(g, n);
        options["rankings"] = json!((0..n).map(|_| gen_ranking(g)).collect::<Vec<_>>());
        ("query.rank", rank(&["id"], filter, limit, options))
    }
}
fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(f)
}

// ---- D: the gateway equals brute force ----

/// Every operation (cosine, dot, l2, sparse, MaxSim, BM25), fusion by rrf
/// and weights, rerank and rank_many, filters that prune by key, over 1 to 5
/// ranges on 1 to 5 shards: the gateway's rows and `_score`s are brute
/// force's over the whole table.
#[test]
fn d_rank_equals_brute_force_over_the_whole_table() {
    nabedra_check::prop::check("d_rank_equals_brute_force", |g| {
        let (splits, shards) = layout(g);
        let splits: Vec<&str> = splits.iter().map(String::as_str).collect();
        let world = World::docs(versions(g, 40), &splits, &shards);
        let queries: Vec<_> = (0..3).map(|_| gen_query(g)).collect();
        block_on(async {
            for (operation, payload) in queries {
                world.compare(operation, payload, None).await?;
            }
            Ok(())
        })
    });
}

/// The three dense operations one by one, on unequal and zero-length vectors,
/// with ties broken by key.
#[tokio::test]
async fn d_cosine_dot_and_l2_equal_brute_force_with_ties_and_zero_rows() {
    let rows: Versions = [
        ("k01", [1.0, 0.0, 0.0, 0.0]),
        ("k02", [2.0, 0.0, 0.0, 0.0]),
        ("k03", [0.0, 0.0, 0.0, 0.0]),
        ("k04", [0.5, 0.5, 0.0, 0.0]),
        ("k05", [-1.0, 0.0, 0.0, 0.0]),
        ("k06", [1.0, 0.0, 0.0, 0.0]),
    ]
    .iter()
    .map(|(k, v)| {
        let mut row = Row::new();
        row.insert("id".into(), Scalar::Utf8(k.to_string()));
        row.insert("v".into(), Scalar::Vector(Box::new(Vector::Dense(v.to_vec()))));
        (key(k), 1, Some(row))
    })
    .collect();
    let world = World::docs(rows, &["k03", "k05"], &[vec![0], vec![1, 2]]);
    for op in ["cosine", "dot", "l2"] {
        let payload = simple("v", op, dense(&[1.0, 0.0, 0.0, 0.0]), 10);
        world.compare("query.rank", payload.clone(), None).await.unwrap();
        let data = world.call("query.rank", payload).await.unwrap();
        let got = lists(&data, false).remove(0);
        // cosine skips the zero row; dot and l2 rank it.
        assert_eq!(got.len(), if op == "cosine" { 5 } else { 6 }, "{op}");
        // k01 and k06 tie on every operation: the key decides.
        let pos = |k: &str| got.iter().position(|(x, _)| *x == key(k)).unwrap();
        assert!(pos("k01") < pos("k06"), "{op} {got:?}");
        let score = |k: &str| got[pos(k)].1;
        assert_eq!(score("k01"), score("k06"), "{op}");
    }
}

/// Fusion: rrf and weights against brute force, and a weight of 0 that
/// leaves a ranking out of the sum.
#[tokio::test]
async fn d_fusion_by_rrf_and_by_weights_equals_brute_force() {
    let mut g = Gen::from_seed(11);
    let world = World::docs(versions(&mut g, 60), &["k080", "k150"], &[vec![0, 1], vec![2]]);
    for fusion in [json!("rrf"), json!([1.0, 0.5]), json!([0.0, 1.0]), json!([2.0, 0.0])] {
        let payload = rank(
            &["id"],
            Value::Null,
            8,
            json!({"rankings": [ranking("v", "dot", dense(&[1.0, -1.0, 0.5, 0.0])), ranking("body", "match", json!("reset password"))],
                   "fusion": fusion, "candidates": 6}),
        );
        world.compare("query.rank", payload, None).await.unwrap();
    }
}

/// Rerank takes the global top `rerank_candidates` by the fused score and
/// orders them by the rerank ranking: brute force, with one and several
/// rankings, MaxSim and `l2` reranks.
#[tokio::test]
async fn d_rerank_equals_brute_force() {
    let mut g = Gen::from_seed(12);
    let world = World::docs(versions(&mut g, 60), &["k050", "k100", "k150"], &[vec![0], vec![1, 2], vec![3]]);
    for (rankings, rerank) in [
        (json!([ranking("v", "cosine", dense(&[1.0, 1.0, 0.0, 0.0]))]), ranking("t", "dot", vector(multi(&mut g, 2, true)))),
        (json!([ranking("s", "dot", vector(sparse(&mut g, true))), ranking("body", "match", json!("login error"))]), ranking("v", "l2", dense(&[0.0, 0.0, 1.0, 1.0]))),
        (json!([ranking("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]))]), ranking("body", "match", json!("disk network"))),
    ] {
        for pool in [1, 3, 50] {
            let payload = rank(&["id"], Value::Null, 5, json!({"rankings": rankings, "candidates": 10, "rerank": {"ranking": rerank, "candidates": pool}}));
            world.compare("query.rank", payload, None).await.unwrap();
        }
    }
}

/// `snapshot`: the cut is the lowest floor of the ranges asked, and the rows
/// are brute force's at that cut (newer versions and deletes unseen).
#[tokio::test]
async fn d_snapshot_reads_brute_force_at_the_lowest_floor() {
    let mut g = Gen::from_seed(13);
    let world = World::docs(versions(&mut g, 80), &["k100"], &[vec![0], vec![1]]);
    let now = nabedra_rt::time::unix_ms();
    world.workers.replica(worker(0), |r| r.floor = Some((6, now)));
    world.workers.replica(worker(1), |r| r.floor = Some((6, now)));
    world.workers.replica(worker(2), |r| r.floor = Some((5, now)));
    world.workers.replica(worker(3), |r| r.floor = Some((5, now)));
    let payload = rank(&["id"], Value::Null, 20, json!({"rankings": [ranking("v", "dot", dense(&[1.0, 2.0, 0.0, -1.0]))], "consistency": "snapshot"}));
    world.compare("query.rank", payload, Some(5)).await.unwrap();
    let cuts: Vec<_> = world.workers.queries.lock().unwrap().iter().map(|(_, q, _)| q.read.clone()).collect();
    assert!(cuts.iter().all(|c| *c == ReadMode::Snapshot { cut: crate::oltp_replication::types::CommitTs::new(5).unwrap() }), "{cuts:?}");
}

// ---- SearchRoute FinishQuery: tiles over what came back ----

/// A replica that holds only part of its range (a gap), one that also
/// answers for its neighbour's keys (an overlap), and one whose reported spans
/// differ from the route sent: each is refused, the route is refreshed once,
/// and the query answers `search_unavailable`, never a partial result.
async fn fault_is_refused(fault: &str) -> Result<(), String> {
    let mut g = Gen::from_seed(20);
    let world = World::docs(versions(&mut g, 80), &["k100"], &[vec![0], vec![1]]);
    let half = span(Some("k100"), Some("k150"));
    let fault = fault.to_owned();
    world.each_replica(|r| {
        if r.holds.first().is_some_and(|h| h.span.start.is_some()) {
            match fault.as_str() {
                "gap" => r.has = Some(vec![half.clone()]),
                "overlap" => r.has = Some(vec![span(Some("k090"), None)]),
                _ => {}
            }
        }
    });
    let payload = simple("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]), 100);
    match world.call("query.rank", payload).await {
        Err(e) if e.code == ErrorCode::SearchUnavailable => {}
        other => return Err(format!("{fault}: expected search_unavailable, got {other:?}")),
    }
    // One refresh: the route was read twice.
    let reads = *world.control.reads.lock().unwrap();
    if reads != 2 {
        return Err(format!("{fault}: {reads} route reads"));
    }
    Ok(())
}
#[tokio::test]
async fn vs06_a_span_gap_is_refused_after_one_refresh() {
    fault_is_refused("gap").await.unwrap();
}
#[tokio::test]
async fn vs06_an_overlap_is_refused_after_one_refresh() {
    fault_is_refused("overlap").await.unwrap();
}
#[tokio::test]
async fn red_accept_span_gap() {
    MUTANT.with(|m| m.set("accept_span_gap"));
    let result = fault_is_refused("gap").await;
    MUTANT.with(|m| m.set("none"));
    assert!(result.is_err(), "the mutant accept_span_gap survives");
}
#[tokio::test]
async fn red_accept_overlap() {
    MUTANT.with(|m| m.set("accept_overlap"));
    let result = fault_is_refused("overlap").await;
    MUTANT.with(|m| m.set("none"));
    assert!(result.is_err(), "the mutant accept_overlap survives");
}

/// A worker still on the route sent but holding less of it (a split it
/// re-tagged to one child): the gateway checks what came back, not the route
/// it sent (mutant `trust_route` returns the half result as a success).
async fn short_answer_is_refused() -> Result<(), String> {
    let mut g = Gen::from_seed(21);
    let world = World::docs(versions(&mut g, 80), &[], &[vec![0]]);
    world.each_replica(|r| r.has = Some(vec![span(None, Some("k100"))]));
    let payload = simple("v", "l2", dense(&[0.0, 0.0, 0.0, 0.0]), 200);
    match world.call("query.rank", payload).await {
        Err(e) if e.code == ErrorCode::SearchUnavailable => Ok(()),
        other => Err(format!("expected search_unavailable, got {other:?}")),
    }
}
#[tokio::test]
async fn vs06_spans_that_came_back_decide_not_the_route_sent() {
    short_answer_is_refused().await.unwrap();
}
#[tokio::test]
async fn red_trust_route() {
    MUTANT.with(|m| m.set("trust_route"));
    let result = short_answer_is_refused().await;
    MUTANT.with(|m| m.set("none"));
    assert!(result.is_err(), "the mutant trust_route survives");
}

// ---- VS06: stale routes ----

/// A move: Control moved shard 1 to two new workers; the old ones answer
/// `NotHosted`. The gateway refreshes once (SearchAssign `Retry`) and the
/// answer is brute force's. Mutant `no_refresh` keeps the stale route.
async fn moved_shard_is_found() -> Result<(), String> {
    let mut g = Gen::from_seed(22);
    let world = World::docs(versions(&mut g, 80), &["k100"], &[vec![0], vec![1]]);
    let payload = simple("v", "dot", dense(&[1.0, 1.0, 0.0, 0.0]), 50);
    world.compare("query.rank", payload.clone(), None).await?;
    // Shard 1 moves to workers 4 and 5; 2 and 3 drop it.
    let routes = world.control.state.lock().unwrap().ranges.clone();
    {
        let mut state = world.control.state.lock().unwrap();
        let assignment = state.assignment.as_mut().unwrap();
        assignment.epoch += 1;
        for (j, r) in assignment.shards[1].replicas.iter_mut().enumerate() {
            r.worker_id = worker(4 + j);
        }
        state.members.push(member(worker(4), "z1"));
        state.members.push(member(worker(5), "z2"));
    }
    for j in [4, 5] {
        world.workers.replica(worker(j), |r| r.holds = vec![routes[1].clone()]);
    }
    for j in [2, 3] {
        world.workers.replica(worker(j), |r| r.holds.clear());
    }
    world.compare("query.rank", payload, None).await?;
    if world.workers.queries.lock().unwrap().iter().all(|(w, _, _)| *w != worker(4)) {
        return Err("the new worker was never asked".into());
    }
    Ok(())
}
#[tokio::test]
async fn vs06_a_moved_shard_is_found_after_one_refresh() {
    moved_shard_is_found().await.unwrap();
}
#[tokio::test]
async fn red_no_refresh() {
    MUTANT.with(|m| m.set("no_refresh"));
    let result = moved_shard_is_found().await;
    MUTANT.with(|m| m.set("none"));
    assert!(result.is_err(), "the mutant no_refresh survives");
}

/// A split: the cached route names the parent; the workers re-tagged to the
/// children and answer `StaleRoute` for it. After one refresh the children
/// tile the table and the answer is brute force's.
#[tokio::test]
async fn vs06_a_split_is_followed_after_one_refresh() {
    let mut g = Gen::from_seed(23);
    let world = World::docs(versions(&mut g, 80), &[], &[vec![0]]);
    let payload = simple("v", "dot", dense(&[0.0, 1.0, 1.0, 0.0]), 50);
    world.compare("query.rank", payload.clone(), None).await.unwrap();
    let children = ranges(&[key("k100")], 10);
    world.place(children.clone(), &[vec![0, 1]], 2);
    world.each_replica(|r| r.unheld = Some(Refusal::StaleRoute));
    world.compare("query.rank", payload, None).await.unwrap();
    let last = world.workers.queries.lock().unwrap().last().unwrap().1.ranges.clone();
    assert_eq!(last, children);
    assert_eq!(*world.control.reads.lock().unwrap(), 2);
}

/// A drop and re-add: the column has a new incarnation the workers serve;
/// the cached one is refused with `SchemaChanged`, the refresh finds the new
/// one. A column dropped for good fails validation after the refresh.
#[tokio::test]
async fn vs06_a_dropped_column_is_refreshed_then_refused() {
    let mut g = Gen::from_seed(24);
    let world = World::docs(versions(&mut g, 60), &["k100"], &[vec![0], vec![1]]);
    let payload = simple("v", "cosine", dense(&[1.0, 0.0, 0.0, 1.0]), 20);
    world.compare("query.rank", payload.clone(), None).await.unwrap();
    // Re-added as incarnation 9.
    let mut ids = world.ids();
    ids.iter_mut().find(|(_, n)| n == "v").unwrap().0 = 9;
    world.reincarnate(ids.clone());
    world.compare("query.rank", payload.clone(), None).await.unwrap();
    assert_eq!(world.workers.queries.lock().unwrap().last().unwrap().1.rankings[0].column, 9);
    assert_eq!(*world.control.reads.lock().unwrap(), 2);
    // Dropped: the Catalog no longer has it, nor Control's published list.
    ids.retain(|(_, n)| n != "v");
    world.reincarnate(ids);
    world.each_replica(|r| r.refuse = Some(Refusal::SchemaChanged));
    let mut descriptor: TableDescriptor = serde_json::from_str(DOCS).unwrap();
    descriptor.schema.remove("v");
    *world.catalog.0.lock().unwrap() = Some(descriptor);
    let error = world.call("query.rank", payload).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::ValidationError, "{error}");
}

/// Every search replica of one range down: an explicit `search_unavailable`
/// after one refresh, never the other shard's rows alone.
#[tokio::test(start_paused = true)]
async fn vs06_every_replica_of_a_range_down_is_search_unavailable() {
    let mut g = Gen::from_seed(25);
    let world = World::docs(versions(&mut g, 60), &["k100"], &[vec![0], vec![1]]);
    for j in [2, 3] {
        world.workers.replica(worker(j), |r| r.down = true);
    }
    let error = world
        .call("query.rank", simple("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]), 10))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    assert_eq!(error.outcome, crate::protocol::Outcome::NotApplied);
    assert_eq!(*world.control.reads.lock().unwrap(), 2);
    // And slow rather than down: the deadline, then the same answer.
    for j in [2, 3] {
        world.workers.replica(worker(j), |r| {
            r.down = false;
            r.delay = Duration::from_secs(60);
        });
    }
    let start = nabedra_rt::time::now();
    let error = world
        .call("query.rank", simple("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]), 10))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    assert!(nabedra_rt::time::elapsed(start) <= Duration::from_secs(21));
}

// ---- one worker per shard, one hedge ----

/// Own zone first: replica `2i` (z1, the gateway's) answers; the other is
/// not asked. A reported queue moves the choice within a zone.
#[tokio::test]
async fn vs06_one_worker_per_shard_own_zone_then_shortest_queue() {
    let mut g = Gen::from_seed(26);
    let world = World::docs(versions(&mut g, 40), &["k100"], &[vec![0], vec![1]]);
    let payload = simple("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]), 10);
    world.call("query.rank", payload.clone()).await.unwrap();
    let asked: Vec<Uuid> = world.workers.queries.lock().unwrap().iter().map(|(w, _, _)| *w).collect();
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert!(asked.contains(&worker(0)) && asked.contains(&worker(2)), "{asked:?}");
    // Both replicas of shard 0 in z1; worker 0 reports a long queue.
    world.control.state.lock().unwrap().members[1] = member(worker(1), "z1");
    world.workers.queries.lock().unwrap().clear();
    world.workers.replica(worker(0), |r| r.queue = 50);
    world.call("query.rank", payload.clone()).await.unwrap(); // learns the queue
    super::route::RouteCache::forget(&world.ranker.routes, TABLE);
    world.workers.queries.lock().unwrap().clear();
    world.call("query.rank", payload).await.unwrap();
    let asked: Vec<Uuid> = world.workers.queries.lock().unwrap().iter().map(|(w, _, _)| *w).collect();
    assert!(asked.contains(&worker(1)) && !asked.contains(&worker(0)), "{asked:?}");
}

/// A slow replica: after 20% of the deadline the other one gets the same
/// request, and its answer wins. Never more than two requests per shard.
#[tokio::test(start_paused = true)]
async fn vs06_a_slow_replica_is_hedged_once() {
    let mut g = Gen::from_seed(27);
    let world = World::docs(versions(&mut g, 60), &[], &[vec![0]]);
    world.workers.replica(worker(0), |r| r.delay = Duration::from_secs(8));
    let payload = simple("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]), 10);
    let start = nabedra_rt::time::now();
    world.compare("query.rank", payload.clone(), None).await.unwrap();
    let took = nabedra_rt::time::elapsed(start);
    assert!(took >= Duration::from_secs(2) && took < Duration::from_secs(3), "{took:?}");
    assert_eq!(world.workers.calls("query"), 2);
    // Both slow: still two requests, the first answer wins.
    world.workers.replica(worker(1), |r| r.delay = Duration::from_secs(5));
    world.workers.seen.lock().unwrap().clear();
    world.compare("query.rank", payload, None).await.unwrap();
    assert_eq!(world.workers.calls("query"), 2);
}

/// A refusal (`Behind`, `CutTooNew`) sends the query to the other replica.
#[tokio::test]
async fn vs06_a_refusal_goes_to_the_other_replica() {
    let mut g = Gen::from_seed(28);
    let world = World::docs(versions(&mut g, 60), &["k100"], &[vec![0], vec![1]]);
    world.workers.replica(worker(0), |r| r.refuse = Some(Refusal::Behind));
    world.compare("query.rank", simple("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]), 10), None).await.unwrap();
    // Both refuse with an overload: 429, retryable, nothing partial.
    world.workers.replica(worker(1), |r| r.refuse = Some(Refusal::Overloaded));
    world.workers.replica(worker(0), |r| r.refuse = Some(Refusal::Overloaded));
    let error = world
        .call("query.rank", simple("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]), 10))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Overloaded);
}

/// Both replicas of a small query receive a per-call wire budget.
#[tokio::test]
async fn vs17_small_queries_pass_a_reply_budget_to_each_replica() {
    let mut g = Gen::from_seed(29);
    let world = World::docs(versions(&mut g, 10), &[], &[vec![0]]);
    world.workers.replica(worker(0), |replica| {
        replica.refuse = Some(Refusal::Behind);
    });
    let payload = rank(
        &["year"],
        Value::Null,
        1,
        json!({"rankings": [ranking("v", "dot", dense(&[1.0; 4]))]}),
    );
    world.call("query.rank", payload).await.unwrap();

    let queries = world.workers.queries.lock().unwrap();
    assert_eq!(queries.len(), 2);
    let first = queries[0].2;
    assert_eq!(queries[1].2, first);
    assert!((1024..16 * 1024).contains(&first), "{first} bytes");
}

/// Each reply is bounded by what was asked (rows per list, the selected
/// columns at their largest): a worker that answers more is not believed, and
/// the other replica answers. The bound is not tighter than real rows.
#[tokio::test]
async fn vs17_a_reply_larger_than_asked_goes_to_the_other_replica() {
    let mut g = Gen::from_seed(29);
    let world = World::docs(versions(&mut g, 60), &["k100"], &[vec![0], vec![1]]);
    let payload = rank(&["year"], Value::Null, 10, json!({"rankings": [ranking("v", "dot", dense(&[1.0; 4]))]}));
    let plain = world.call("query.rank", payload.clone()).await.unwrap();
    world.workers.replica(worker(0), |r| r.pad = 4096);
    world.workers.queries.lock().unwrap().clear();
    let data = world.call("query.rank", payload).await.unwrap();
    assert_eq!(data, plain);
    let asked: Vec<Uuid> = world.workers.queries.lock().unwrap().iter().map(|(w, _, _)| *w).collect();
    assert!(asked.contains(&worker(0)) && asked.contains(&worker(1)), "{asked:?}");
    // Both oversized: an explicit refusal, nothing partial.
    world.workers.replica(worker(1), |r| r.pad = 4096);
    let error = world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 10)).await;
    // With `id` selected (utf8, up to 1 MiB a row) the padding fits the bound.
    assert!(error.is_ok(), "{error:?}");
    let error = world
        .call("query.rank", rank(&["year"], Value::Null, 10, json!({"rankings": [ranking("v", "dot", dense(&[1.0; 4]))]})))
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    let bound = super::reply_bound(&serde_json::from_str(DOCS).unwrap(), &["year".to_owned()], 2, 10);
    assert_eq!(bound, super::ReplyBound { rows: 20, bytes: 20 * (1024 + 64) });
}

/// A ranked query is a read: an error that leaves the outcome open (a worker,
/// Control or the embedder answering `outcome_unknown`) is `not_applied`.
#[tokio::test]
async fn vs06_a_ranked_query_never_answers_outcome_unknown() {
    use crate::protocol::Outcome;
    let unknown = ProtocolError::new(ErrorCode::OutcomeUnknown, "lost", Outcome::Unknown);
    let mut g = Gen::from_seed(38);
    let world = World::docs(versions(&mut g, 30), &["k100"], &[vec![0], vec![1]]);
    let unknown_overload = ProtocolError::new(ErrorCode::Overloaded, "full", Outcome::Unknown);
    for fail in [unknown.clone(), unknown_overload] {
        world.each_replica(|r| r.fail = Some(fail.clone()));
        let error = world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 5)).await.unwrap_err();
        assert_eq!(error.outcome, Outcome::NotApplied, "{error}");
        assert_ne!(error.code, ErrorCode::OutcomeUnknown);
    }
    world.each_replica(|r| r.fail = None);
    world.embedder.embed.push(Err(unknown));
    let error = world.call("query.rank", simple("e", "dot", json!("q"), 5)).await.unwrap_err();
    assert_eq!((error.code, error.outcome), (ErrorCode::SearchUnavailable, Outcome::NotApplied));
}

// ---- snapshot cuts ----

fn snapshot_world(g: &mut Gen) -> World {
    World::docs(versions(g, 60), &["k100"], &[vec![0], vec![1]])
}
fn snapshot_query() -> Value {
    rank(&["id"], Value::Null, 10, json!({"rankings": [ranking("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]))], "consistency": "snapshot"}))
}

#[tokio::test(start_paused = true)]
async fn vs06_worker_validation_still_takes_precedence_over_a_peer_timeout() {
    let world = World::docs(Vec::new(), &[], &[vec![0]]);
    world.workers.replica(worker(0), |r| r.fail = Some(super::invalid("worker validation")));
    world.workers.replica(worker(1), |r| r.delay = super::GATEWAY_DEADLINE * 2);
    let result = world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 5)).await;
    assert_eq!(result.unwrap_err().code, ErrorCode::ValidationError);
    assert_eq!(*world.control.reads.lock().unwrap(), 1);
}

/// A floor older than 2 s by its wall time is 503; a range without a floor
/// waits once, at most 1 s, then is 503 (never a timestamp read); a floor
/// that appears during the wait is used.
#[tokio::test(start_paused = true)]
async fn vs06_snapshot_floors_old_or_missing_are_search_unavailable() {
    let mut g = Gen::from_seed(30);
    let world = snapshot_world(&mut g);
    let old = nabedra_rt::time::unix_ms() - 5_000;
    world.each_replica(|r| r.floor = Some((8, old)));
    let error = world.call("query.rank", snapshot_query()).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    assert!(error.message.contains("older than 2 s"), "{error}");
    assert_eq!(world.workers.calls("query"), 0);
    // No floor on shard 1: one wait, two Floors rounds, then 503.
    let now = nabedra_rt::time::unix_ms();
    world.each_replica(|r| r.floor = Some((8, now)));
    world.workers.replica(worker(2), |r| r.floor = None);
    world.workers.replica(worker(3), |r| r.floor = None);
    tokio::time::advance(Duration::from_secs(1)).await; // past the floors cache
    world.workers.seen.lock().unwrap().clear();
    let start = nabedra_rt::time::now();
    let error = world.call("query.rank", snapshot_query()).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    assert!(error.message.contains("no closed floor"), "{error}");
    assert!(nabedra_rt::time::elapsed(start) <= Duration::from_secs(1));
    assert_eq!(world.workers.calls("query"), 0);
    assert_eq!(world.workers.calls("floors"), 4);
}

/// `CutTooNew` from one replica: the other one; from both: 503.
#[tokio::test]
async fn vs06_cut_too_new_tries_the_other_replica_then_fails() {
    let mut g = Gen::from_seed(31);
    let world = snapshot_world(&mut g);
    let now = nabedra_rt::time::unix_ms();
    world.each_replica(|r| r.floor = Some((8, now)));
    // Worker 0 reported floor 8 but serves only up to 6.
    world.workers.replica(worker(0), |r| r.serves = Some(6));
    world.compare("query.rank", snapshot_query(), Some(8)).await.unwrap();
    let asked: Vec<Uuid> = world.workers.queries.lock().unwrap().iter().map(|(w, _, _)| *w).collect();
    assert!(asked.contains(&worker(0)) && asked.contains(&worker(1)), "{asked:?}");
    world.workers.replica(worker(1), |r| r.serves = Some(6));
    let error = world.call("query.rank", snapshot_query()).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
}

// ---- BM25 counts, query embedding, validation ----

/// `match` over several shards scores with table-wide counts (brute force
/// over the whole table), read once and cached 5 s.
#[tokio::test(start_paused = true)]
async fn vs06_bm25_uses_table_wide_counts_cached_five_seconds() {
    let mut g = Gen::from_seed(32);
    let world = World::docs(versions(&mut g, 120), &["k060", "k130"], &[vec![0], vec![1], vec![2]]);
    let payload = simple("body", "match", json!("reset login"), 20);
    world.compare("query.rank", payload.clone(), None).await.unwrap();
    assert_eq!(world.workers.calls("stats"), 3);
    let sent = world.workers.queries.lock().unwrap()[0].1.stats.clone();
    assert!(matches!(&sent[..], [Some(s)] if s.df.len() == 2), "{sent:?}");
    // The same analyzed text ("Resets LOGIN" stems alike) is a cache hit.
    world.compare("query.rank", simple("body", "match", json!("Resets LOGIN"), 20), None).await.unwrap();
    assert_eq!(world.workers.calls("stats"), 3);
    tokio::time::advance(Duration::from_secs(6)).await;
    world.compare("query.rank", payload, None).await.unwrap();
    assert_eq!(world.workers.calls("stats"), 6);
}

/// A query string on a vector column is embedded once through
/// `QueryEmbedder` with the column's model, then ranked as that vector.
#[tokio::test]
async fn vs06_a_query_string_is_embedded_with_the_column_model() {
    let mut g = Gen::from_seed(33);
    let world = World::docs(versions(&mut g, 60), &["k100"], &[vec![0], vec![1]]);
    let vector: Arc<[f32]> = Arc::from(vec![1.0f32, -0.5, 2.0]);
    world.embedder.embed.push(Ok(vector.clone()));
    let payload = simple("e", "cosine", json!("reset my password"), 10);
    let request = request("query.rank", payload.clone());
    let expected = reference(&world.table(), &request, &[vector], None);
    let data = world.call("query.rank", payload).await.unwrap();
    assert_eq!(lists(&data, false), expected);
    assert_eq!(
        world.embedder.embed.calls(),
        vec![(TABLE, id_of(&world.ids(), "e"), "m1".to_owned(), "reset my password".to_owned())]
    );
    // A vector of another dimension, or zero under cosine, is refused.
    world.embedder.embed.push(Ok(Arc::from(vec![1.0f32; 2])));
    let error = world.call("query.rank", simple("e", "dot", json!("x"), 10)).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    world.embedder.embed.push(Ok(Arc::from(vec![0.0f32; 3])));
    let error = world.call("query.rank", simple("e", "cosine", json!("y"), 10)).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::ValidationError);
}

/// Validation runs before any search request: an operation the column does
/// not support, a zero query under cosine, the limits, an unknown column.
#[tokio::test]
async fn vs17_invalid_ranked_queries_are_refused_before_any_request() {
    let mut g = Gen::from_seed(34);
    let world = World::docs(versions(&mut g, 20), &["k100"], &[vec![0], vec![1]]);
    let zero = dense(&[0.0; 4]);
    let many: Vec<Value> = (0..257).map(|_| ranking("v", "dot", dense(&[1.0; 4]))).collect();
    for (payload, code) in [
        (simple("v", "match", json!("x"), 10), ErrorCode::ValidationError),
        (simple("s", "l2", vector(Vector::Sparse { indices: vec![1], weights: vec![1.0] }), 10), ErrorCode::ValidationError),
        (simple("t", "l2", vector(Vector::Multi { values: vec![1.0, 1.0], count: 1 }), 10), ErrorCode::ValidationError),
        (simple("tenant", "match", json!("x"), 10), ErrorCode::ValidationError),
        (simple("v", "cosine", zero, 10), ErrorCode::ValidationError),
        (simple("v", "dot", dense(&[1.0; 3]), 10), ErrorCode::ValidationError),
        (simple("v", "dot", dense(&[1.0; 4]), 1001), ErrorCode::LimitExceeded),
        (simple("nope", "dot", dense(&[1.0; 4]), 10), ErrorCode::ValidationError),
        (simple("t", "dot", json!("text"), 10), ErrorCode::ValidationError),
        (rank(&["id"], Value::Null, 10, json!({"rankings": many})), ErrorCode::LimitExceeded),
        (rank(&["id"], json!({"op": "eq", "column": "year", "value": "x"}), 10, json!({"rankings": [ranking("v", "dot", dense(&[1.0; 4]))]})), ErrorCode::ValidationError),
    ] {
        let body = json!({"request_id": "00000000-0000-0000-0000-0000000000aa", "operation": "query.rank", "payload": payload});
        let error = match parse_oltp_request(&serde_json::to_vec(&body).unwrap()) {
            Ok(request) => world.ranker.rank(&request).await.err().unwrap(),
            Err(error) => error,
        };
        assert_eq!(error.code, code, "{payload}: {error}");
    }
    assert!(world.workers.seen.lock().unwrap().is_empty());
    assert!(world.embedder.embed.calls().is_empty());
}

/// `limit` 0 and a filter that no range's keys can match answer empty lists
/// without asking a worker; key bounds prune the shards asked.
#[tokio::test]
async fn vs06_key_bounds_prune_the_shards_asked() {
    let mut g = Gen::from_seed(35);
    let world = World::docs(versions(&mut g, 120), &["k050", "k100", "k150"], &[vec![0], vec![1], vec![2], vec![3]]);
    let v = dense(&[1.0, 0.0, 0.0, 0.0]);
    let filter = json!({"op": "and", "args": [{"op": "ge", "column": "id", "value": "k060"}, {"op": "starts_with", "column": "id", "value": "k0"}]});
    let payload = rank(&["id", "tenant"], filter, 50, json!({"rankings": [ranking("v", "dot", v.clone())]}));
    world.compare("query.rank", payload, None).await.unwrap();
    let asked: Vec<_> = world.workers.queries.lock().unwrap().iter().map(|(_, q, _)| q.ranges.clone()).collect();
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert_eq!(asked[0][0].span, span(Some("k050"), Some("k100")));
    world.workers.queries.lock().unwrap().clear();
    let none = json!({"op": "and", "args": [{"op": "lt", "column": "id", "value": "k010"}, {"op": "gt", "column": "id", "value": "k190"}]});
    let data = world.call("query.rank", rank(&["id"], none, 10, json!({"rankings": [ranking("v", "dot", v.clone())]}))).await.unwrap();
    assert_eq!(data, json!([]));
    let data = world.call("query.rank_many", {
        let mut p = rank(&["id"], Value::Null, 0, json!({"rankings": []}));
        p["batch"] = json!([ranking("v", "dot", v.clone()), ranking("v", "l2", v)]);
        p
    }).await.unwrap();
    assert_eq!(data, json!([[], []]));
    assert!(world.workers.queries.lock().unwrap().is_empty());
}

/// Selected columns come from the worker's row image, in the order asked,
/// then `_score`; no select means every column but the vectors.
#[tokio::test]
async fn vs06_select_and_score_shape_the_rows() {
    let mut g = Gen::from_seed(36);
    let world = World::docs(versions(&mut g, 60), &["k100"], &[vec![0], vec![1]]);
    let payload = rank(&["year", "id", "v"], Value::Null, 3, json!({"rankings": [ranking("v", "dot", dense(&[1.0; 4]))]}));
    let data = world.call("query.rank", payload).await.unwrap();
    let table = world.table();
    let visible = table.visible(None);
    for row in data.as_array().unwrap() {
        let mut keys: Vec<&str> = row.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["_score", "id", "v", "year"]);
        let (_, _, stored) = visible.iter().find(|(k, _, _)| **k == key(row["id"].as_str().unwrap())).unwrap();
        assert_eq!(row["v"], serde_json::to_value(&stored["v"]).unwrap());
        assert_eq!(row["year"], serde_json::to_value(&stored["year"]).unwrap());
    }
    let payload = json!({"table_id": TABLE, "query": {"select": null, "filter": null, "limit": 2}, "rank": {"rankings": [ranking("v", "dot", dense(&[1.0; 4]))]}});
    let data = world.call("query.rank", payload).await.unwrap();
    for row in data.as_array().unwrap() {
        let mut keys: Vec<&str> = row.as_object().unwrap().keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, ["_score", "body", "id", "tags", "tenant", "year"]);
    }
}

/// The Routes reply is read page by page.
#[tokio::test]
async fn vs06_routes_are_read_page_by_page() {
    let mut g = Gen::from_seed(37);
    let world = World::docs(versions(&mut g, 120), &["k020", "k040", "k060", "k080", "k100"], &[vec![0, 1, 2], vec![3, 4, 5]]);
    world.control.state.lock().unwrap().page = 1;
    world.compare("query.rank", simple("v", "l2", dense(&[0.5; 4]), 30), None).await.unwrap();
}

// ---- units ----

/// A filter as the gateway receives it: decoded inside a request.
fn predicate(filter: Value) -> crate::protocol::Predicate {
    let payload = rank(&["id"], filter, 1, json!({"rankings": [ranking("v", "dot", dense(&[1.0; 4]))]}));
    match request("query.rank", payload).operation {
        Operation::Rank(p) => p.query.filter.unwrap(),
        _ => unreachable!(),
    }
}

#[test]
fn vs06_tiles_needs_every_requested_key_once() {
    let s = |a: Option<&str>, b: Option<&str>| span(a, b);
    let all = [s(None, None)];
    assert!(coverage::tiles(&all, &[s(None, Some("m")), s(Some("m"), None)]));
    assert!(!coverage::tiles(&all, &[s(None, Some("m")), s(Some("n"), None)]));
    assert!(!coverage::tiles(&all, &[s(None, Some("n")), s(Some("m"), None)]));
    assert!(!coverage::tiles(&all, &[s(None, Some("m"))]));
    assert!(!coverage::tiles(&all, &[]));
    // Only the requested keys count: a wider or overlapping answer outside them is fine.
    let asked = [s(Some("c"), Some("f")), s(Some("p"), Some("q"))];
    assert!(coverage::tiles(&asked, &[s(Some("a"), Some("g")), s(Some("o"), None), s(Some("g"), Some("h"))]));
    assert!(!coverage::tiles(&asked, &[s(Some("a"), Some("e")), s(Some("o"), None)]));
    assert!(coverage::tiles(&[], &[]));
}

#[test]
fn vs06_key_bounds_follow_the_filter() {
    let bounds = |filter: Value| {
        let p = predicate(filter);
        coverage::key_bounds(Some(&p), "id", crate::protocol::ColumnType::Utf8)
            .into_iter()
            .map(coverage::span)
            .collect::<Vec<_>>()
    };
    let one = |a: Option<&str>, b: Option<&str>| vec![span(a, b)];
    assert_eq!(bounds(json!({"op": "starts_with", "column": "id", "value": "ab"})), one(Some("ab"), Some("ac")));
    assert_eq!(bounds(json!({"op": "starts_with", "column": "id", "value": "a\u{10FFFF}"})), one(Some("a\u{10FFFF}"), Some("b")));
    assert_eq!(bounds(json!({"op": "eq", "column": "id", "value": "k"})), one(Some("k"), Some("k\0")));
    assert_eq!(bounds(json!({"op": "lt", "column": "id", "value": "k"})), one(None, Some("k")));
    assert_eq!(bounds(json!({"op": "ne", "column": "id", "value": "k"})), one(None, None));
    assert_eq!(bounds(json!({"op": "eq", "column": "tenant", "value": "k"})), one(None, None));
    assert_eq!(
        bounds(json!({"op": "or", "args": [{"op": "lt", "column": "id", "value": "c"}, {"op": "ge", "column": "id", "value": "x"}]})),
        vec![span(None, Some("c")), span(Some("x"), None)]
    );
    assert_eq!(
        bounds(json!({"op": "and", "args": [{"op": "lt", "column": "id", "value": "c"}, {"op": "ge", "column": "id", "value": "x"}]})),
        Vec::<KeySpan>::new()
    );
    assert_eq!(bounds(json!({"op": "not", "arg": {"op": "lt", "column": "id", "value": "c"}})), one(None, None));
    let int = |filter: Value| {
        let p = predicate(filter);
        coverage::key_bounds(Some(&p), "id", crate::protocol::ColumnType::Int64)
            .into_iter()
            .map(coverage::span)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        int(json!({"op": "le", "column": "id", "value": 9})),
        vec![KeySpan { start: None, end: Some(Key::Int64(10)) }]
    );
    assert_eq!(int(json!({"op": "gt", "column": "id", "value": i64::MAX})), Vec::<KeySpan>::new());
}

/// Every key a filter can match lies in its bounds: no row is pruned away.
#[test]
fn vs06_key_bounds_never_prune_a_matching_key() {
    nabedra_check::prop::check("key_bounds_cover_matches", |g| {
        let filter = gen_filter(g);
        if filter.is_null() {
            return Ok(());
        }
        let filter = predicate(filter);
        let bounds = coverage::key_bounds(Some(&filter), "id", crate::protocol::ColumnType::Utf8);
        let spans: Vec<KeySpan> = bounds.into_iter().map(coverage::span).collect();
        let query = Query { select: None, filter: Some(filter.clone()), order_by: None, limit: None };
        for n in 0..200 {
            let mut row = row(g, &id(n));
            row.insert("id".into(), Scalar::Utf8(id(n)));
            if matches_filter(&query, &row) && !coverage::contains(&spans, &key(&id(n))) {
                return Err(format!("{} matches {filter:?} but is pruned", id(n)));
            }
        }
        Ok(())
    });
}

#[test]
fn vs06_key_bytes_keep_the_key_order() {
    nabedra_check::prop::check("key_bytes_order", |g| {
        let k = |g: &mut Gen| {
            if g.bool() {
                Key::Int64(g.u64() as i64)
            } else {
                Key::Utf8(g.ascii(4))
            }
        };
        let (a, b) = (k(g), k(g));
        if merge::same_order(&a, &b) { Ok(()) } else { Err(format!("{a:?} {b:?}")) }
    });
}

// ---- rv-mi3 proof tests (review of 32c74384). Each asserts the correct
// behaviour, so each fails on 32c74384. ----

/// A descriptor change invalidates stale validation before the gateway calls a worker.
#[tokio::test]
async fn rv_mi3_a_column_added_after_the_route_was_cached_is_not_invalid() {
    let mut g = Gen::from_seed(40);
    let world = World::docs(versions(&mut g, 20), &["k100"], &[vec![0], vec![1]]);
    world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 5)).await.unwrap();
    let mut docs: Value = serde_json::from_str(DOCS).unwrap();
    docs["schema"]["w"] = json!({"type": "vector", "dim": 4});
    let descriptor: TableDescriptor = serde_json::from_value(docs).unwrap();
    *world.catalog.0.lock().unwrap() = Some(descriptor.clone());
    let ids = ids_of(&descriptor);
    world.control.state.lock().unwrap().columns = columns(&descriptor, &ids);
    {
        let mut workers = world.workers.brute.lock().unwrap();
        let table = Arc::get_mut(&mut workers.as_mut().unwrap().table).unwrap();
        table.columns = brute_columns(&descriptor, &ids);
        table.descriptor = descriptor;
    }
    world.call("query.rank", simple("w", "dot", dense(&[1.0; 4]), 5)).await.unwrap();
    assert_eq!(*world.control.reads.lock().unwrap(), 2);
}

#[tokio::test(start_paused = true)]
async fn vs06_cached_routes_expire_five_seconds_after_insertion() {
    let world = World::docs(Vec::new(), &[], &[vec![0]]);
    let payload = simple("v", "dot", dense(&[1.0; 4]), 5);
    world.call("query.rank", payload.clone()).await.unwrap();
    tokio::time::advance(Duration::from_millis(4999)).await;
    world.call("query.rank", payload.clone()).await.unwrap();
    assert_eq!(*world.control.reads.lock().unwrap(), 1);
    tokio::time::advance(Duration::from_millis(1)).await;
    world.call("query.rank", payload).await.unwrap();
    assert_eq!(*world.control.reads.lock().unwrap(), 2);
}

#[tokio::test]
async fn vs06_embedder_model_mismatch_refreshes_the_descriptor_once() {
    use crate::oltp_runtime::search::{
        query_embed::CachedQueryEmbedder,
        testkit::{FakeControl, FakeProvider},
    };

    let mut world = World::docs(Vec::new(), &[], &[vec![0]]);
    let registry = Arc::new(FakeControl::default());
    let provider = Arc::new(FakeProvider::default());
    let model = EmbedModel {
        name: Text::try_from("m2").unwrap(),
        endpoint: Text::try_from("https://example.test").unwrap(),
        model: Text::try_from("model").unwrap(),
        dim: 3,
        credential_ref: Text::try_from("local").unwrap(),
        max_batch: 1,
        max_rps: 1,
        allow_hosts: Vec::new(),
    };
    registry.models.push(Ok(vec![model.clone()]));
    registry.models.push(Ok(vec![model]));
    provider.embed.push(Ok(vec![vec![1.0; 3]]));
    Arc::get_mut(&mut world.ranker).unwrap().ports.embedder =
        Arc::new(CachedQueryEmbedder::new(registry.clone(), provider.clone(), 1024));
    world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 5)).await.unwrap();
    world.catalog.0.lock().unwrap().as_mut().unwrap().search.embed.get_mut("e").unwrap().model =
        "m2".to_owned();
    world.call("query.rank", simple("e", "dot", json!("question"), 5)).await.unwrap();
    assert_eq!(*world.control.reads.lock().unwrap(), 2);
    assert_eq!(registry.models.calls().len(), 2);
    assert_eq!(provider.embed.calls().len(), 1);
}

/// Reject a pool above worker depth and verify the largest supported pool
/// against brute force.
#[tokio::test]
async fn rv_mi3_a_rerank_pool_at_the_worker_cap_equals_brute_force() {
    let rows: Versions = (0..1200u32)
        .map(|i| {
            let id = format!("k{i:04}");
            let mut row = Row::new();
            row.insert("id".into(), Scalar::Utf8(id.clone()));
            let x = 1.0 - i as f32 / 2000.0;
            row.insert("v".into(), Scalar::Vector(Box::new(Vector::Dense(vec![x, 0.0, 0.0, 0.0]))));
            (key(&id), 1, Some(row))
        })
        .collect();
    let world = World::docs(rows, &[], &[vec![0]]);
    let payload = rank(
        &["id"],
        Value::Null,
        10,
        json!({"rankings": [ranking("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]))],
               "rerank": {"ranking": ranking("v", "l2", dense(&[0.0; 4])), "candidates": 1200}}),
    );
    let mut at_cap = payload;
    at_cap["rank"]["rerank"]["candidates"] = json!(1000);
    for (field, operation) in [("rerank", "query.rank"), ("rank", "query.rank"), ("rank", "query.rank_many")] {
        let mut payload = at_cap.clone();
        if field == "rerank" {
            payload["rank"]["rerank"]["candidates"] = json!(1001);
        } else {
            payload["rank"]["candidates"] = json!(1001);
        }
        if operation == "query.rank_many" {
            payload["batch"] = payload["rank"]["rankings"].take();
            payload["rank"]["rankings"] = json!([]);
        }
        let body = json!({"request_id": TABLE, "operation": operation, "payload": payload});
        let error = parse_oltp_request(&serde_json::to_vec(&body).unwrap()).unwrap_err();
        assert_eq!(error.code, ErrorCode::ValidationError);
    }
    at_cap["rank"]["candidates"] = json!(1000);
    world.compare("query.rank", at_cap, None).await.unwrap();
}

/// A selected pending embedding is null, and the ranked row remains visible.
#[tokio::test]
async fn rv_mi3_a_pending_embedded_column_does_not_fail_the_query() {
    let rows: Versions = (0..4u32)
        .map(|i| {
            let id = format!("k{i:02}");
            let mut row = Row::new();
            row.insert("id".into(), Scalar::Utf8(id.clone()));
            row.insert("v".into(), Scalar::Vector(Box::new(Vector::Dense(vec![1.0, i as f32, 0.0, 0.0]))));
            (key(&id), 1, Some(row))
        })
        .collect();
    let world = World::docs(rows, &[], &[vec![0]]);
    let payload = rank(&["id", "e"], Value::Null, 4, json!({"rankings": [ranking("v", "dot", dense(&[1.0; 4]))]}));
    let result = world.call("query.rank", payload).await.unwrap();
    let rows = result.as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|row| row.get("e") == Some(&Value::Null)));
}

#[tokio::test(start_paused = true)]
async fn vs06_every_route_read_shares_the_query_deadline() {
    for method in ["describe", "assignment", "routes", "next page", "members"] {
        let world = World::docs(Vec::new(), &["b", "c"], &[vec![0], vec![1], vec![2]]);
        *world.catalog.1.lock().unwrap() = Some(method);
        let start = nabedra_rt::time::now();
        let result = world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 5)).await;
        assert_eq!(result.unwrap_err().code, ErrorCode::SearchUnavailable, "{method}");
        assert_eq!(nabedra_rt::time::elapsed(start), super::GATEWAY_DEADLINE, "{method}");
        assert_eq!(world.workers.calls("query"), 0, "{method}");
    }
}

#[tokio::test(start_paused = true)]
async fn vs06_expired_worker_calls_do_not_refresh_the_route() {
    let world = World::docs(Vec::new(), &[], &[vec![0]]);
    world.each_replica(|r| r.delay = super::GATEWAY_DEADLINE * 2);
    let start = nabedra_rt::time::now();
    let result = world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 5)).await;
    assert_eq!(result.unwrap_err().code, ErrorCode::SearchUnavailable);
    assert_eq!(nabedra_rt::time::elapsed(start), super::GATEWAY_DEADLINE);
    assert_eq!(*world.control.reads.lock().unwrap(), 1);
    assert_eq!(world.workers.calls("query"), 2);
}

#[tokio::test]
async fn vs06_unrated_rows_fill_the_limit_in_first_stage_order() {
    let rows = [("z", 4.0, None), ("b", 3.0, None), ("a", 2.0, None), ("r", 1.0, Some(-2.0))]
        .into_iter()
        .map(|(id, first, second)| {
            let mut row = Row::new();
            row.insert("id".into(), Scalar::Utf8(id.into()));
            row.insert("v".into(), Scalar::Vector(Box::new(Vector::Dense(vec![first, 0.0, 0.0, 0.0]))));
            if let Some(second) = second {
                row.insert("e".into(), Scalar::Vector(Box::new(Vector::Dense(vec![second, 0.0, 0.0]))));
            }
            (key(id), 1, Some(row))
        })
        .collect();
    let world = World::docs(rows, &["c"], &[vec![0], vec![1]]);
    let mut payload = simple("v", "dot", dense(&[1.0, 0.0, 0.0, 0.0]), 3);
    payload["rank"]["rerank"] = json!({
        "ranking": ranking("e", "dot", dense(&[1.0, 0.0, 0.0])), "candidates": 4,
    });
    let data = world.call("query.rank", payload.clone()).await.unwrap();
    assert_eq!(lists(&data, false), vec![vec![(key("r"), -2.0), (key("z"), 4.0), (key("b"), 3.0)]]);
    world.compare("query.rank", payload, None).await.unwrap();
}

#[test]
fn vs06_merge_refuses_a_row_outside_the_workers_spans() {
    let (mut answer, shape) = merge_fixture();
    answer.rows[0].key = key("z");
    assert!(matches!(merge::merge(&[answer], &shape), Err(super::Fail::Stale(_))));
}

#[test]
fn vs17_merge_refuses_a_list_longer_than_worker_depth() {
    let (mut answer, shape) = merge_fixture();
    let candidate = answer.lists[0][0];
    answer.lists[0].push(candidate);
    assert!(matches!(merge::merge(&[answer], &shape), Err(super::Fail::Final(_))));
}

fn merge_fixture() -> (merge::Answer, merge::Shape) {
    let answer = merge::Answer {
        lists: vec![vec![Candidate { row: 0, score: 1.0, rerank: None }]],
        rows: vec![RowOut {
            key: key("a"),
            commit_ts: crate::oltp_replication::types::CommitTs::new(1).unwrap(),
            columns: RowJson(serde_json::value::RawValue::from_string(r#"{"id":"a"}"#.into()).unwrap()),
        }],
        covered: vec![Covered {
            group: group(0),
            routing_epoch: 1,
            span: span(None, Some("m")),
            at: crate::oltp_replication::types::AppliedPosition { term: 1, node_id: 1, index: 1 },
        }],
    };
    let shape = merge::Shape {
        orders: vec![merge::order(RankOp::Dot)],
        fusion: None,
        depth: 1,
        rerank: None,
        limit: 1,
    };
    (answer, shape)
}

#[tokio::test]
async fn vs06_bm25_counts_must_tile_the_entire_table() {
    let world = World::docs(Vec::new(), &[], &[vec![0]]);
    world.each_replica(|r| r.has = Some(vec![span(None, Some("m"))]));
    let result = world.call("query.rank", simple("body", "match", json!("network"), 5)).await;
    let error = result.unwrap_err();
    assert_eq!(error.code, ErrorCode::SearchUnavailable);
    assert_eq!(error.message, "the text counts do not cover the ranges exactly");
    assert_eq!(*world.control.reads.lock().unwrap(), 2);
    assert_eq!(world.workers.calls("stats"), 2);
    assert_eq!(world.workers.calls("query"), 0);
}

#[tokio::test(start_paused = true)]
async fn vs06_hedge_spends_only_the_time_remaining_when_sent() {
    let world = World::docs(Vec::new(), &[], &[vec![0]]);
    world.workers.replica(worker(0), |r| r.delay = super::GATEWAY_DEADLINE);
    world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 5)).await.unwrap();
    let queries = world.workers.queries.lock().unwrap();
    let [(first, primary, _), (second, hedge, _)] = queries.as_slice() else {
        panic!("expected one primary and one hedge");
    };
    assert_eq!((*first, *second), (worker(0), worker(1)));
    let hedge_delay = super::GATEWAY_DEADLINE / 5;
    assert_eq!(
        u128::from(primary.budget.deadline_ms - hedge.budget.deadline_ms),
        hedge_delay.as_millis(),
    );
    assert_eq!(
        u128::from(primary.budget.cpu_us - hedge.budget.cpu_us),
        hedge_delay.as_micros(),
    );
}

#[tokio::test]
async fn vs17_fake_worker_enforces_the_encoded_reply_bound() {
    use crate::oltp_runtime::search::ports::WorkerClient;
    use bytes::Bytes;

    let world = World::docs(Vec::new(), &[], &[vec![0]]);
    world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 1)).await.unwrap();
    let request = world.workers.queries.lock().unwrap()[0].1.clone();
    let endpoint = world.ranker.routes.cached(TABLE).unwrap().shards[0].replicas[0].0.clone();
    let vectors = Bytes::from_static(&[0; 16]);
    let error = world.workers.query(&endpoint, request.clone(), vectors, 1).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::LimitExceeded);

    let worker = FakeWorker::default();
    let reply = QueryReply::Done { lists: vec![Vec::new()], covered: Vec::new(), rows: Vec::new(), queue: 0 };
    let reply_vectors = Bytes::from_static(b"vector bytes");
    let frame = SearchReplyFrame {
        call: CallId { process: Uuid::nil(), seq: 0 },
        answer: SearchAnswer::Query(reply.clone()),
    };
    let bytes = serde_json::to_vec(&frame).unwrap().len() + reply_vectors.len();
    for max in [bytes, bytes - 1] {
        worker.query.push(Ok((reply.clone(), reply_vectors.clone())));
        let result = worker.query(&endpoint, request.clone(), Bytes::new(), max).await;
        if max == bytes {
            assert_eq!(result.unwrap(), (reply.clone(), reply_vectors.clone()));
        } else {
            assert_eq!(result.unwrap_err().code, ErrorCode::LimitExceeded);
        }
    }
}

#[tokio::test]
async fn vs06_catalog_ranges_must_tile_the_entire_key_space() {
    for start in ["a", "z"] {
        let world = World::docs(Vec::new(), &["m"], &[vec![0], vec![1]]);
        let mut broken = ranges(&[key("m")], 0);
        broken[1].span.start = Some(key(start));
        world.place(broken, &[vec![0], vec![1]], 1);
        let result = world.call("query.rank", simple("v", "dot", dense(&[1.0; 4]), 5)).await;
        assert_eq!(result.unwrap_err().code, ErrorCode::SearchUnavailable, "{start}");
        assert_eq!(world.workers.calls("query"), 0, "{start}");
    }
}

#[tokio::test]
async fn vs06_rejects_coverage_from_another_routing_epoch() {
    check_query_reply_fault("epoch").await;
}

#[tokio::test]
async fn vs06_rejects_coverage_without_an_applied_position() {
    check_query_reply_fault("position").await;
}

#[tokio::test]
async fn vs06_snapshot_rejects_rows_newer_than_the_cut() {
    check_query_reply_fault("cut").await;
}

async fn check_query_reply_fault(fault: &str) {
    use crate::oltp_replication::types::{AppliedPosition, CommitTs};
    let world = World::docs(Vec::new(), &[], &[vec![0]]);
    *world.workers.brute.lock().unwrap() = None;
    let (answer, _) = merge_fixture();
    let covered = Covered {
        group: group(0),
        routing_epoch: if fault == "epoch" { 2 } else { 1 },
        span: span(None, None),
        at: AppliedPosition { term: 0, node_id: 0, index: u64::from(fault != "position") },
    };
    let mut rows = answer.rows;
    let payload = if fault == "cut" {
        let cut = CommitTs::new(5).unwrap();
        rows[0].commit_ts = CommitTs::new(6).unwrap();
        world.workers.floors.push(Ok(FloorsReply {
            floors: vec![(group(0), Some((cut, nabedra_rt::time::unix_ms())), cut)],
        }));
        snapshot_query()
    } else {
        simple("v", "dot", dense(&[1.0; 4]), 5)
    };
    let reply = QueryReply::Done { lists: answer.lists, rows, covered: vec![covered], queue: 0 };
    for _ in 0..4 {
        world.workers.query.push(Ok((reply.clone(), bytes::Bytes::new())));
    }
    let result = world.call("query.rank", payload).await;
    assert_eq!(result.unwrap_err().code, ErrorCode::SearchUnavailable, "{fault}");
}
