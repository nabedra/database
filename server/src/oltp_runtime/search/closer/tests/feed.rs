//! INT1 (contract-w2 section 3, "E+F: real feed and barrier in a test
//! cluster"): a search worker's reader on the real `Tail` and
//! `SnapshotOpen/Page/Close` of the hosted 3-voter cluster, and the real
//! `Barrier` of its leader (`specs/vector/latest/SearchLatest.tla` `SendPage`,
//! `Purge`, `TakePage`, `RecvPage`/`DupPage`/`LosePage`, `StartInstall`/
//! `FinishInstall`, `AnswerBarrier`; `snapshot/SearchSnapshot.tla` `Forget`).
//!
//! Real: Raft, apply and the change records, the log purge after a Raft
//! snapshot, the range image, a leader change, a lagging follower, a missing
//! `'x'` record and the quarantine it causes. Modelled: the network between
//! the worker and the voters, which duplicates, reorders, loses and pipelines
//! pages as the test script says, and the worker, which keeps the newest
//! version per key by `(key, commit_ts)` (the rules W's index keeps).
//!
//! The oracle: after the worker reaches a barrier's answer, its live rows,
//! vector bytes included, equal the rows of every acknowledged write. The feed
//! workload writes directly and creates no intents. The sibling VS01/VS03 test
//! pauses leader apply and checks the barrier with open intents. The test
//! output prints `NABEDRA_SEARCH_TEST_SEED` for replay.
use super::*;
use crate::{
    oltp::mvcc::{
        store::{
            direct::{DirectCommit, DirectReply, DirectWrite},
            search::CollectVersions,
        },
        vector::{RowSearch, VectorChange, VectorValue},
    },
    oltp_replication::search_rpc::{
        SnapshotClose, SnapshotOpen, SnapshotOpenReply, SnapshotPageReply, SnapshotPageRequest,
        TailFrom, TailReply, TailRequest, WireChange, WireRow,
    },
};

/// A row as the worker keeps it: commit timestamp, and the row JSON with the
/// bytes of vector column 1, or `None` for a delete.
type Row = (u64, Option<(serde_json::Value, Vec<u8>)>);
type Live = BTreeMap<i64, (u64, serde_json::Value, Vec<u8>)>;

fn live(rows: &BTreeMap<i64, Row>) -> Live {
    rows.iter()
        .filter_map(|(key, (at, row))| {
            row.as_ref()
                .map(|(value, vector)| (*key, (*at, value.clone(), vector.clone())))
        })
        .collect()
}

const SEED_ENV: &str = "NABEDRA_SEARCH_TEST_SEED";

pub(super) fn test_rng(salt: u64) -> Rng {
    let seed = match std::env::var(SEED_ENV) {
        Ok(value) => match value.strip_prefix("0x") {
            Some(hex) => u64::from_str_radix(hex, 16),
            None => value.parse(),
        }
        .unwrap_or_else(|error| panic!("invalid {SEED_ENV}={value:?}: {error}")),
        Err(std::env::VarError::NotPresent) => salt ^ nabedra_rt::time::unix_ms(),
        Err(error) => panic!("invalid {SEED_ENV}: {error}"),
    };
    eprintln!("{SEED_ENV}={seed:#x}");
    Rng(seed)
}

/// Seeded and stable: a failure names the seed that repeats its script.
pub(super) struct Rng(u64);
impl Rng {
    pub(super) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    pub(super) fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Every acknowledged write, as the client saw it.
#[derive(Default)]
struct Model {
    rows: BTreeMap<i64, Row>,
    /// The acknowledged position and commit timestamp of each write,
    /// deletes included.
    acks: Vec<(u64, u64)>,
    closed: Option<u64>,
}

/// What the scripts made happen, so a test cannot pass without them.
#[derive(Debug, Default)]
struct Seen {
    pages: usize,
    dup: usize,
    reorder: usize,
    lost: usize,
    gap: usize,
    snapshot: usize,
    behind: usize,
    not_hosted: usize,
    quarantined: usize,
}

/// One reply on the wire: the `after` it answers, the reply, section 1, and
/// the reader generation it was sent in.
struct Sent {
    after: u64,
    reply: TailReply,
    vectors: Vec<u8>,
    generation: u64,
}

enum Took {
    Applied,
    /// `after` is beyond the reader's position: rejected, nothing changed.
    Gap,
    Snapshot,
    /// This voter cannot serve the reader: try another.
    Leave,
}

/// The worker's view of one range (W's process keeps one per range).
struct Reader {
    voter: usize,
    pos: u64,
    rows: BTreeMap<i64, Row>,
    closed: Option<u64>,
    schema: Option<u64>,
    /// Bumped by every install: replies sent before it are dropped
    /// (drop-then-load, contract-w2 Q8).
    generation: u64,
    /// Voters that said `Quarantined` or `NotHosted`.
    avoid: Vec<usize>,
    seen: Seen,
}

fn decode(row: &WireRow, section: &[u8]) -> (serde_json::Value, Vec<u8>) {
    let value = serde_json::from_str(row.value.0.get()).unwrap();
    let [(1, VectorKind::Dense, vector)] = row.vectors[..] else {
        panic!("one dense vector per row: {:?}", row.vectors)
    };
    assert!(row.blobs.0.contains_key(&1), "{:?}", row.blobs);
    (value, vector.bytes(section).unwrap().to_vec())
}
fn row_key(key: &MvccKey) -> i64 {
    match key {
        MvccKey::Row {
            primary_key: Key::Int64(key),
            ..
        } => *key,
        other => panic!("{other:?}"),
    }
}

impl Reader {
    fn new(voter: usize) -> Self {
        Self {
            voter,
            pos: 0,
            rows: BTreeMap::new(),
            closed: None,
            schema: None,
            generation: 0,
            avoid: Vec::new(),
            seen: Seen::default(),
        }
    }
    /// `TakePage`: a page is taken only if it starts at or before the
    /// reader's position; each row keeps its newest version.
    fn take(&mut self, sent: &Sent) -> Took {
        if sent.generation != self.generation {
            return Took::Applied;
        }
        match &sent.reply {
            TailReply::Changes {
                entries, through, ..
            } => {
                if sent.after > self.pos {
                    self.seen.gap += 1;
                    return Took::Gap;
                }
                self.seen.pages += 1;
                // Pages are contiguous: increasing indexes in (after, through].
                let mut last = sent.after;
                for entry in entries {
                    assert!(
                        entry.at.index > last && entry.at.index <= through.index,
                        "entry {} after {last} through {}",
                        entry.at.index,
                        through.index
                    );
                    last = entry.at.index;
                    for change in &entry.changes {
                        self.change(change, &sent.vectors);
                    }
                }
                self.pos = self.pos.max(through.index);
                Took::Applied
            }
            TailReply::SnapshotRequired {
                purged_through,
                applied,
            } => {
                assert!(*purged_through > sent.after && *purged_through <= applied.index);
                Took::Snapshot
            }
            TailReply::Behind { applied } => {
                assert!(applied.index < sent.after);
                self.seen.behind += 1;
                Took::Leave
            }
            TailReply::Quarantined => {
                self.seen.quarantined += 1;
                self.avoid.push(self.voter);
                Took::Leave
            }
            TailReply::NotHosted => {
                self.seen.not_hosted += 1;
                self.avoid.push(self.voter);
                Took::Leave
            }
            other => panic!("unexpected tail reply {other:?}"),
        }
    }
    fn change(&mut self, change: &WireChange, section: &[u8]) {
        match change {
            WireChange::Row {
                key,
                commit_ts,
                row,
            } => {
                let key = row_key(key);
                let at = commit_ts.get();
                let new = row.as_ref().map(|row| decode(row, section));
                match self.rows.get(&key) {
                    // An older version: the newer one stays.
                    Some((have, _)) if *have > at => {}
                    Some((have, old)) if *have == at => {
                        assert_eq!(old, &new, "a repeated version is the same row")
                    }
                    _ => {
                        self.rows.insert(key, (at, new));
                    }
                }
            }
            WireChange::Closed { ts, .. } => self.closed = self.closed.max(Some(ts.get())),
            WireChange::Schema { epoch, .. } => self.schema = Some(*epoch),
        }
    }
    /// The next voter to read from.
    fn switch(&mut self, cluster: &Cluster) {
        let count = cluster.voters.len();
        self.voter = (1..=count)
            .map(|step| (self.voter + step) % count)
            .find(|voter| !self.avoid.contains(voter))
            .expect("a voter to read from");
    }
}

/// The network scripts between the reader and its voter.
#[derive(Clone, Copy, Debug)]
enum Script {
    InOrder,
    /// The same reply twice.
    Dup,
    /// A newer reply first, then the older one.
    Reorder,
    /// A reply lost, then asked again.
    Loss,
    /// A pipelined request after a lost one: its page starts past the reader.
    Gap,
}
const SCRIPTS: [Script; 5] = [
    Script::InOrder,
    Script::Dup,
    Script::Reorder,
    Script::Loss,
    Script::Gap,
];

impl Cluster {
    /// One direct commit of `key` on the leader: a row with its vector, or a
    /// tombstone (also of a key that never existed, as OD-2 writes for a miss).
    async fn commit(&self, model: &mut Model, key: i64, row: Option<(serde_json::Value, Vec<u8>)>) {
        let at = self.stamps.next.fetch_add(1, Ordering::SeqCst);
        self.commit_at(model, key, row, at).await;
    }

    async fn commit_at(
        &self,
        model: &mut Model,
        key: i64,
        row: Option<(serde_json::Value, Vec<u8>)>,
        at: u64,
    ) {
        let expected = model.rows.get(&key).map(|(head, _)| ts(*head));
        let command = self.row_command(key, at, expected, row.as_ref());
        let (position, reply) = self.until(command).await;
        assert_eq!(
            reply,
            ParticipantReply::Direct(DirectReply::Applied { commit_ts: ts(at) })
        );
        model.rows.insert(key, (at, row));
        model.acks.push((position.index, at));
    }
    fn row_command(
        &self,
        key: i64,
        at: u64,
        expected_version: Option<CommitTs>,
        row: Option<&(serde_json::Value, Vec<u8>)>,
    ) -> ParticipantCommand {
        let shared = &self.voters[0].shared;
        let json = |value: &serde_json::Value| {
            CanonicalJson::from_serializable(shared, value, crate::protocol::MAX_BODY_BYTES)
                .unwrap()
        };
        let vectors = row
            .iter()
            .map(|(_, bytes)| VectorChange {
                column: 1,
                value: Some(VectorValue::new(shared, VectorKind::Dense, bytes).unwrap()),
            })
            .collect();
        let write = DirectWrite {
            key: MvccKey::Row {
                table_id: self.table,
                primary_key: Key::Int64(key),
            },
            expected_version,
            value: row.map(|(value, _)| json(value)),
            index: Vec::new(),
            search: Some(Box::new(RowSearch {
                vectors,
                backfill: Vec::new(),
            })),
        };
        ParticipantCommand::Direct(DirectCommit {
            authority: self.authority,
            table_id: self.table,
            schema_epoch: self.direct_epoch,
            routing_epoch: 1,
            request_id: nabedra_rt::ids::uuid_v4(),
            digest: digest((at % 251) as u8),
            commit_ts: ts(at),
            writes: vec![write],
            result: json(&serde_json::json!({ "ts": at })),
            applied_unix_ms: at,
        })
    }
    /// One to three random writes.
    async fn burst(&self, model: &mut Model, rng: &mut Rng) {
        let count = 1 + rng.below(3);
        self.writes(model, rng, count).await;
    }
    /// A few random writes: upserts with a fresh vector, deletes, misses,
    /// and now and then a `Closed`.
    async fn writes(&self, model: &mut Model, rng: &mut Rng, count: u64) {
        for _ in 0..count {
            let key = rng.below(10) as i64;
            let n = rng.next();
            match rng.below(8) {
                0 | 1 => self.commit(model, key, None).await,
                2 => {
                    let at = self.stamps.next.fetch_add(1, Ordering::SeqCst);
                    let closed = ParticipantCommand::Closed(Closed {
                        authority: self.authority,
                        ts: ts(at),
                        unix_ms: at,
                    });
                    let (_, reply) = self.until(closed).await;
                    assert_eq!(
                        reply,
                        ParticipantReply::Search(SearchReply::Closed { floor: ts(at) })
                    );
                    model.closed = Some(at);
                }
                _ => {
                    let a = (n % 1000) as f32 / 7.0;
                    let vector = [a, -a]
                        .iter()
                        .flat_map(|v| v.to_le_bytes())
                        .collect::<Vec<u8>>();
                    let value = serde_json::json!({ "id": key, "n": n % 1000 });
                    self.commit(model, key, Some((value, vector))).await;
                }
            }
        }
    }
    /// One `Tail` to `voter` from `after`.
    async fn tail(&self, reader: &Reader, voter: usize, after: u64, max_entries: u16) -> Sent {
        let request = TailRequest {
            group: self.group.clone(),
            routing_epoch: 1,
            assignment_epoch: 1,
            from: TailFrom::After(AppliedPosition {
                term: 0,
                node_id: 0,
                index: after,
            }),
            max_entries,
            max_bytes: 64 << 10,
        };
        match self
            .call_with_vectors(voter, SearchMethod::Tail(request))
            .await
            .unwrap()
        {
            (SearchAnswer::Tail(reply), vectors) => Sent {
                after,
                reply,
                vectors,
                generation: reader.generation,
            },
            (other, _) => panic!("{other:?}"),
        }
    }
    /// Hands `sent` to the reader and follows what it says: another voter,
    /// or an install from this one.
    async fn deliver(&self, reader: &mut Reader, model: &Model, sent: &Sent) -> Took {
        let took = reader.take(sent);
        match took {
            Took::Leave => reader.switch(self),
            Took::Snapshot => self.install(reader, model).await,
            Took::Applied | Took::Gap => {}
        }
        took
    }
    /// One script against the reader's voter. A reply that is not a page
    /// ends the script after the reader followed it.
    async fn script(&self, reader: &mut Reader, model: &mut Model, rng: &mut Rng, script: Script) {
        let voter = reader.voter;
        let size = 1 + rng.below(4) as u16;
        let first = self.tail(reader, voter, reader.pos, size).await;
        if !matches!(first.reply, TailReply::Changes { .. }) {
            self.deliver(reader, model, &first).await;
            return;
        }
        match script {
            Script::InOrder => {
                self.deliver(reader, model, &first).await;
            }
            Script::Dup => {
                self.deliver(reader, model, &first).await;
                let (pos, rows) = (reader.pos, reader.rows.clone());
                self.deliver(reader, model, &first).await;
                assert_eq!((reader.pos, &reader.rows), (pos, &rows), "a repeat changes nothing");
                reader.seen.dup += 1;
            }
            Script::Reorder => {
                self.writes(model, rng, 1).await;
                let newer = self.tail(reader, voter, reader.pos, 1024).await;
                self.deliver(reader, model, &newer).await;
                let (pos, rows) = (reader.pos, reader.rows.clone());
                self.deliver(reader, model, &first).await;
                assert_eq!((reader.pos, &reader.rows), (pos, &rows), "an older page changes nothing");
                reader.seen.reorder += 1;
            }
            Script::Loss => {
                reader.seen.lost += 1;
                let again = self.tail(reader, voter, reader.pos, size).await;
                self.deliver(reader, model, &again).await;
            }
            Script::Gap => {
                let TailReply::Changes { through, .. } = &first.reply else {
                    unreachable!()
                };
                let next = self.tail(reader, voter, through.index, size).await;
                // `first` is lost; `next` starts where it would have ended.
                let (pos, rows) = (reader.pos, reader.rows.clone());
                if let Took::Gap = self.deliver(reader, model, &next).await {
                    assert_eq!((reader.pos, &reader.rows), (pos, &rows), "a gap is rejected");
                }
            }
        }
    }
    /// `StartInstall`/`FinishInstall`: the reader drops its rows and loads the
    /// image of its voter, then tails from the image's position.
    async fn install(&self, reader: &mut Reader, model: &Model) {
        let voter = reader.voter;
        let opened = self
            .call(
                voter,
                SearchMethod::SnapshotOpen(SnapshotOpen {
                    group: self.group.clone(),
                    routing_epoch: 1,
                    assignment_epoch: 1,
                }),
            )
            .await
            .unwrap();
        let SearchAnswer::SnapshotOpen(SnapshotOpenReply::Opened {
            cursor,
            at,
            bound,
            schema,
            closed_floor,
            ..
        }) = opened
        else {
            panic!("{opened:?}")
        };
        let mut rows = BTreeMap::new();
        let mut after = None;
        loop {
            let page = SearchMethod::SnapshotPage(SnapshotPageRequest {
                group: self.group.clone(),
                cursor,
                after: after.clone(),
                max_items: 3,
                max_bytes: 64 << 10,
            });
            let (answer, vectors) = self.call_with_vectors(voter, page).await.unwrap();
            let SearchAnswer::SnapshotPage(SnapshotPageReply::Rows {
                rows: page,
                next,
                done,
            }) = answer
            else {
                panic!("{answer:?}")
            };
            for image in &page {
                let key = row_key(&image.key);
                assert!(rows.keys().all(|seen| *seen < key), "keys ascend");
                let row = decode(&image.row, &vectors);
                rows.insert(key, (image.commit_ts.get(), Some(row)));
            }
            if done {
                break;
            }
            after = next;
        }
        let closed = self
            .call(
                voter,
                SearchMethod::SnapshotClose(SnapshotClose {
                    group: self.group.clone(),
                    cursor,
                }),
            )
            .await
            .unwrap();
        assert_eq!(closed, SearchAnswer::SnapshotClose);
        // DB-8: the bound covers every commit in the image, deletes included.
        let newest = model
            .acks
            .iter()
            .filter(|(index, _)| *index <= at.index)
            .map(|(_, at)| *at)
            .max();
        assert!(
            newest.is_none_or(|newest| bound.get() >= newest),
            "bound {bound:?} below {newest:?}"
        );
        // The floor at `at`: a `Closed` before it never reaches the feed again.
        let floor = closed_floor.map(|(floor, _)| floor.get());
        reader.generation += 1;
        reader.rows = rows;
        reader.pos = at.index;
        reader.closed = floor;
        reader.schema = Some(schema.epoch);
        reader.seen.snapshot += 1;
    }
    /// The leader's barrier answer, through a leader change if one happens.
    async fn barrier_index(&self) -> u64 {
        watchdog(|| async {
            let leader = self.leader().await;
            match self.barrier(leader).await {
                BarrierAnswer::At(position) => Some(position.index),
                _ => None,
            }
        })
        .await
    }
    /// `latest` (plan section 4): a barrier, then the reader tails until it
    /// reaches the answer, after which it holds every acknowledged write.
    async fn caught_up(&self, reader: &mut Reader, model: &mut Model, rng: &mut Rng) {
        let target = self.barrier_index().await;
        let mut stalled = 0;
        for round in 0.. {
            if reader.pos >= target {
                break;
            }
            assert!(round < 10_000, "reader stuck at {} below {target}", reader.pos);
            let script = SCRIPTS[rng.below(SCRIPTS.len() as u64) as usize];
            let script = match script {
                // No write may land while the reader catches up.
                Script::Reorder => Script::Dup,
                other => other,
            };
            let pos = reader.pos;
            self.script(reader, model, rng, script).await;
            // A voter that stopped applying: switch on lag, as on `Behind`.
            stalled = if reader.pos == pos { stalled + 1 } else { 0 };
            if stalled == 8 {
                reader.switch(self);
                stalled = 0;
            }
        }
        assert_eq!(live(&reader.rows), live(&model.rows), "at barrier {target}");
        if let Some(closed) = model.closed {
            assert!(reader.closed >= Some(closed), "{:?} < {closed}", reader.closed);
        }
        // The first fence starts the feed; the image or a `Schema` item names it.
        assert!(reader.schema.is_none_or(|epoch| epoch == 1), "{:?}", reader.schema);
    }
    /// Raft snapshot and log purge on `voter` up to what it applied.
    pub(super) async fn purge(&self, voter: usize, through: u64) {
        purge_replica(&self.voters[voter].consensus, through).await;
    }
    /// Damage on `voter`, as a disk loses records behind the state machine's
    /// back: every vector record of the range's state is gone from the pool's
    /// store (a missing `'x'` is value damage, C2 and L6). The state keys are
    /// `0x40 ‖ group ‖ 's' ‖ generation ‖ key`, the generation at `'a'`.
    pub(super) async fn lose_vectors(&self, voter: usize) -> usize {
        let pool = self.voters[voter].pool.clone();
        let group = self.group.group_id;
        nabedra_rt::task::spawn_blocking(move || {
            let store = pool.kv_store();
            let snapshot = store.snapshot();
            let scope = [&[0x40][..], group.as_bytes()].concat();
            let generation = snapshot
                .get(&[&scope[..], b"a"].concat())
                .unwrap()
                .unwrap();
            let prefix = [&scope[..], b"s", &generation[..], b"x"].concat();
            let upper = [&scope[..], b"s", &generation[..], b"y"].concat();
            let mut records = snapshot.iter(
                std::ops::Bound::Included(&prefix[..]),
                std::ops::Bound::Excluded(&upper[..]),
                false,
            );
            records.seek(&prefix);
            let mut batch = nabedra_kv::WriteBatch::new();
            let mut lost = 0;
            while records.valid() {
                batch.delete(records.key());
                lost += 1;
                records.next();
            }
            store
                .submit(batch, nabedra_kv::Durability::Sync, Box::new(()))
                .unwrap()
                .wait()
                .unwrap();
            lost
        })
        .await
        .unwrap()
    }
    /// Stops a voter whose replica may already have failed (a quarantined
    /// group refuses its own log writes).
    pub(super) async fn halt(&mut self, voter: usize) {
        let v = &mut self.voters[voter];
        if !v.running {
            return;
        }
        v.running = false;
        let _ = v.consensus.shutdown().await;
        if let Some(stop) = v.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = v.task.take() {
            let _ = task.await;
        }
    }
}

/// VS01, VS02, VS05: a reader on a follower's real feed survives duplicated,
/// reordered, lost and pipelined pages (gaps), a log purge that sends it to
/// the range image (`SnapshotRequired`), a leader change and a lagging voter
/// (`Behind`), and after each barrier holds exactly the acknowledged rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs01_vs02_a_reader_on_the_real_feed_holds_every_acknowledged_write_at_a_barrier() {
    let mut rng = test_rng(0x1a7e_0001);
    let mut cluster = Cluster::new().await;
    let mut model = Model::default();
    let leader = cluster.leader().await;
    let mut reader = Reader::new((leader + 1) % 3);
    // Pages under every network script, with barriers in between.
    for round in 0..40 {
        cluster.burst(&mut model, &mut rng).await;
        let script = SCRIPTS[round % SCRIPTS.len()];
        cluster.script(&mut reader, &mut model, &mut rng, script).await;
        if round % 10 == 9 {
            cluster.caught_up(&mut reader, &mut model, &mut rng).await;
        }
    }
    // The reader falls behind; its voter snapshots and purges its log, so the
    // feed sends it to the image.
    let voter = reader.voter;
    cluster.writes(&mut model, &mut rng, 12).await;
    let through = model.acks.last().unwrap().0;
    cluster.purge(voter, through).await;
    // Records after the purged ones: the chain has a hole, not just an end
    // (mutant `purge_serves_shorter_page` would serve past the hole).
    for key in 0..3 {
        let vector = [3.0f32, key as f32].iter().flat_map(|v| v.to_le_bytes()).collect();
        let value = serde_json::json!({ "id": key, "after_purge": true });
        cluster.commit(&mut model, key, Some((value, vector))).await;
    }
    let last = model.acks.last().unwrap().0;
    watchdog(|| async {
        let applied = cluster.voters[voter].consensus.applied_index().unwrap_or(0);
        (applied >= last).then_some(())
    })
    .await;
    let sent = cluster.tail(&reader, voter, reader.pos, 8).await;
    assert!(
        matches!(sent.reply, TailReply::SnapshotRequired { .. }),
        "{:?}",
        sent.reply
    );
    let installs = reader.seen.snapshot;
    cluster.deliver(&mut reader, &model, &sent).await;
    assert_eq!(reader.seen.snapshot, installs + 1);
    assert!(reader.pos >= through, "the image is at the purge or later");
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    // Leader change: the old leader stops and lags behind the reader.
    let old = cluster.leader().await;
    cluster.stop(old).await;
    cluster.writes(&mut model, &mut rng, 4).await;
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    reader.voter = old;
    let sent = cluster.tail(&reader, old, reader.pos, 8).await;
    assert!(matches!(sent.reply, TailReply::Behind { .. }), "{:?}", sent.reply);
    cluster.deliver(&mut reader, &model, &sent).await;
    assert_ne!(reader.voter, old);
    for round in 0..10 {
        cluster.burst(&mut model, &mut rng).await;
        let script = SCRIPTS[round % SCRIPTS.len()];
        cluster.script(&mut reader, &mut model, &mut rng, script).await;
    }
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    eprintln!("{:?}", reader.seen);
    let seen = &reader.seen;
    assert!(seen.dup > 0 && seen.reorder > 0 && seen.lost > 0 && seen.gap > 0);
    assert!(seen.behind > 0 && seen.snapshot > 0, "{seen:?}");
    cluster.shutdown().await;
}

/// VS02: a voter that stops hosting the range answers `NotHosted`, and one
/// whose vector record is missing quarantines the range and answers
/// `Quarantined` from then on; the reader leaves both and still reaches every
/// barrier with exactly the acknowledged rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs02_a_reader_leaves_an_unhosted_or_quarantined_voter() {
    let mut rng = test_rng(0x1a7e_0002);
    let mut cluster = Cluster::new().await;
    let mut model = Model::default();
    let leader = cluster.leader().await;
    let a = (leader + 1) % 3;
    let mut reader = Reader::new(a);
    for round in 0..10 {
        cluster.burst(&mut model, &mut rng).await;
        cluster
            .script(&mut reader, &mut model, &mut rng, SCRIPTS[round % 5])
            .await;
    }
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    // `a` no longer hosts the range.
    cluster.voters[a].local.hosted.store(false, Ordering::SeqCst);
    cluster.writes(&mut model, &mut rng, 2).await;
    let sent = cluster.tail(&reader, a, reader.pos, 8).await;
    assert!(matches!(sent.reply, TailReply::NotHosted), "{:?}", sent.reply);
    cluster.deliver(&mut reader, &model, &sent).await;
    assert_ne!(reader.voter, a);
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    // New rows reach a follower `c`, then its vector records go missing: its
    // next page finds the damage and quarantines the range.
    let leader = cluster.leader().await;
    let c = (0..3).find(|v| *v != leader && *v != a).unwrap();
    for key in 0..4 {
        let vector = [1.0f32 + key as f32, 2.0]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        let value = serde_json::json!({ "id": key, "late": true });
        cluster.commit(&mut model, key, Some((value, vector))).await;
    }
    let through = model.acks.last().unwrap().0;
    watchdog(|| async {
        let applied = cluster.voters[c].consensus.applied_index().unwrap_or(0);
        (applied >= through).then_some(())
    })
    .await;
    assert!(cluster.lose_vectors(c).await >= 4);
    reader.voter = c;
    let sent = cluster.tail(&reader, c, reader.pos, 1024).await;
    assert!(matches!(sent.reply, TailReply::Quarantined), "{:?}", sent.reply);
    assert!(cluster.voters[c].pool.is_group_quarantined(cluster.group.group_id));
    cluster.deliver(&mut reader, &model, &sent).await;
    assert_ne!(reader.voter, c);
    // Sticky: from any position.
    for after in [0, reader.pos] {
        let sent = cluster.tail(&reader, c, after, 8).await;
        assert!(matches!(sent.reply, TailReply::Quarantined), "{:?}", sent.reply);
    }
    // The leader and `a` still commit; the reader is on the leader now.
    cluster.halt(c).await;
    for round in 0..10 {
        cluster.burst(&mut model, &mut rng).await;
        cluster
            .script(&mut reader, &mut model, &mut rng, SCRIPTS[round % 5])
            .await;
    }
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    eprintln!("{:?}", reader.seen);
    assert!(reader.seen.not_hosted > 0 && reader.seen.quarantined > 0);
    cluster.shutdown().await;
}

async fn purge_replica(consensus: &RaftConsensus<DataConfig, ParticipantMachine>, through: u64) {
    let raft = &consensus.raft;
    watchdog(|| async {
        let applied = consensus.applied_index().unwrap_or(0);
        (applied >= through).then_some(())
    })
    .await;
    raft.trigger().snapshot().await.unwrap();
    let snapshot = raft
        .wait(Some(Duration::from_secs(30)))
        .metrics(
            |metrics| metrics.snapshot.is_some_and(|entry| entry.index >= through),
            "snapshot covers the writes",
        )
        .await
        .unwrap()
        .snapshot
        .unwrap();
    raft.trigger().purge_log(snapshot.index).await.unwrap();
    raft.wait(Some(Duration::from_secs(30)))
        .metrics(|metrics| metrics.purged == Some(snapshot), "log purged")
        .await
        .unwrap();
}

async fn collection_dump(voter: &Voter, group: Uuid) -> Vec<(Vec<u8>, Vec<u8>)> {
    let pool = voter.pool.clone();
    nabedra_rt::task::spawn_blocking(move || {
        let store = pool.kv_store();
        let snapshot = store.snapshot();
        let scope = [&[0x40][..], group.as_bytes()].concat();
        let generation = snapshot
            .get(&[scope.as_slice(), b"a"].concat())
            .unwrap()
            .unwrap();
        let start = [scope.as_slice(), b"s", &generation].concat();
        let end = [scope.as_slice(), b"t"].concat();
        let mut cursor = snapshot.iter(
            std::ops::Bound::Included(&start[..]),
            std::ops::Bound::Excluded(&end[..]),
            false,
        );
        let mut records = Vec::new();
        cursor.seek(&start);
        while cursor.valid() {
            let key = &cursor.key()[start.len()..];
            records.push((key.to_vec(), cursor.value().unwrap().to_vec()));
            cursor.next();
        }
        cursor.status().unwrap();
        records
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs16_collection_applies_identical_pages_and_the_feed_recovers_at_barriers() {
    use crate::oltp_runtime::search::collector::{
        Collected, Sweep, TICK_PAGES, collect_range, visit,
    };

    let mut rng = test_rng(0x6114);
    let cluster = Cluster::new().await;
    let mut model = Model::default();
    let leader = cluster.leader().await;
    let follower = (leader + 1) % cluster.voters.len();
    let mut reader = Reader::new(follower);
    let start = cluster.barrier_index().await;
    reader.pos = start;

    for vector in [1.0f32, 2.0] {
        for key in 1..=3 {
            let value = serde_json::json!({ "id": key });
            let bytes = [vector, key as f32]
                .into_iter()
                .flat_map(f32::to_le_bytes)
                .collect();
            cluster.commit(&mut model, key, Some((value, bytes))).await;
        }
    }

    let safe = ts(model.acks.last().unwrap().1);
    let collect = async |voter: usize, safe_ts| {
        collect_range(
            &cluster.voters[voter].handle,
            CollectVersions {
                authority: cluster.authority,
                table_id: cluster.table,
                safe_ts,
                through: u64::MAX,
                after: None,
                vector_after: None,
                max_rows: 1,
            },
            &mut Sweep::default(),
            &mut { TICK_PAGES },
        )
        .await
    };
    assert_eq!(collect(follower, safe).await.unwrap(), Collected::default());
    assert_eq!(
        collect(leader, safe).await.unwrap(),
        Collected {
            proposals: 3,
            skipped: false,
            pages: 3,
            rows: 3,
            versions: 3,
            vectors: 3,
            refused: None,
        }
    );
    let barrier = cluster.barrier_index().await;
    watchdog(|| async {
        cluster
            .voters
            .iter()
            .all(|v| v.consensus.applied_index().is_some_and(|at| at >= barrier))
            .then_some(())
    })
    .await;

    let expected = collection_dump(&cluster.voters[leader], cluster.group.group_id).await;
    assert_eq!(expected.iter().filter(|(key, _)| key[0] == b'v').count(), 3);
    assert_eq!(expected.iter().filter(|(key, _)| key[0] == b'x').count(), 3);
    for voter in &cluster.voters {
        assert_eq!(
            collection_dump(voter, cluster.group.group_id).await,
            expected
        );
    }
    let sent = cluster.tail(&reader, follower, start, 8).await;
    assert!(
        matches!(sent.reply, TailReply::SnapshotRequired { .. }),
        "{:?}",
        sent.reply
    );
    assert!(matches!(
        cluster.deliver(&mut reader, &model, &sent).await,
        Took::Snapshot
    ));
    assert_eq!(reader.seen.snapshot, 1);
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    cluster.commit(&mut model, 3, None).await;
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    // Wide native keys cannot fit in the fixed Raft apply reply. The same
    // sweep has to recover its compact bookmark and still reach that row.
    let key = Key::Utf8("wide".repeat(18 << 10));
    for expected in [None, Some(ts(cluster.stamps.next.load(Ordering::SeqCst)))] {
        let at = ts(cluster.stamps.next.fetch_add(1, Ordering::SeqCst));
        let shared = &cluster.voters[leader].shared;
        let json = || {
            CanonicalJson::from_serializable(
                shared,
                &serde_json::json!({"id": 4}),
                crate::protocol::MAX_BODY_BYTES,
            )
            .unwrap()
        };
        let commit = DirectCommit {
            authority: cluster.authority,
            table_id: cluster.table,
            schema_epoch: cluster.direct_epoch,
            routing_epoch: 1,
            request_id: nabedra_rt::ids::uuid_v4(),
            digest: digest(4),
            commit_ts: at,
            writes: vec![DirectWrite {
                key: MvccKey::Row {
                    table_id: cluster.table,
                    primary_key: key.clone(),
                },
                expected_version: expected,
                value: Some(json()),
                index: Vec::new(),
                search: Some(Box::new(RowSearch {
                    vectors: Vec::new(),
                    backfill: Vec::new(),
                })),
            }],
            result: json(),
            applied_unix_ms: at.get(),
        };
        let (_, reply) = cluster.until(ParticipantCommand::Direct(commit)).await;
        assert_eq!(
            reply,
            ParticipantReply::Direct(DirectReply::Applied { commit_ts: at })
        );
    }
    let wide_safe = ts(cluster.stamps.next.load(Ordering::SeqCst) - 1);
    let leader = cluster.leader().await;
    let stats = collect(leader, wide_safe).await.unwrap();
    assert_eq!(
        (
            stats.proposals,
            stats.pages,
            stats.rows,
            stats.versions,
            stats.vectors
        ),
        (2, 2, 2, 3, 1)
    );
    let mut cut = None;
    let safe_before = cluster.stamps.next.load(Ordering::SeqCst);
    visit(
        &cluster.voters[leader].handle,
        &*cluster.stamps,
        |authority| {
            assert_eq!(authority, cluster.authority);
            Box::pin(async { Ok(u64::MAX) })
        },
        &mut cut,
        &mut Sweep::default(),
        &mut { TICK_PAGES },
    )
    .await
    .unwrap();
    assert_eq!(cut, Some((cluster.authority, ts(safe_before))));
    cluster.commit(&mut model, 2, None).await;
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs16_collection_preserves_a_worker_one_update_behind_a_sweep() {
    use crate::oltp_runtime::search::collector::{Sweep, TICK_PAGES, visit};

    let cluster = Cluster::new().await;
    let mut model = Model::default();
    let leader = cluster.leader().await;
    let follower = (leader + 1) % cluster.voters.len();
    let mut reader = Reader::new(follower);
    reader.pos = cluster.barrier_index().await;
    let mut rng = test_rng(0x6129);
    for value in 1..=3 {
        let bytes = [value as f32, 1.0]
            .into_iter()
            .flat_map(f32::to_le_bytes)
            .collect();
        cluster
            .commit(
                &mut model,
                1,
                Some((serde_json::json!({"id": 1, "value": value}), bytes)),
            )
            .await;
        if value == 1 {
            cluster.caught_up(&mut reader, &mut model, &mut rng).await;
        }
    }
    let through = cluster.barrier_index().await;
    cluster.purge(leader, through).await;
    for voter in &cluster.voters {
        watchdog(|| async { voter.consensus.applied_index().filter(|at| *at >= through) }).await;
    }
    let sweep = || async {
        let mut cut = None;
        visit(
            &cluster.voters[leader].handle,
            &*cluster.stamps,
            |_| Box::pin(async { Ok(u64::MAX) }),
            &mut cut,
            &mut Sweep::default(),
            &mut { TICK_PAGES },
        )
        .await
        .unwrap();
    };
    sweep().await;
    let sent = cluster.tail(&reader, follower, reader.pos, 8).await;
    assert!(
        matches!(sent.reply, TailReply::Changes { .. }),
        "{:?}",
        sent.reply
    );
    cluster.caught_up(&mut reader, &mut model, &mut rng).await;
    assert_eq!(reader.seen.snapshot, 0);

    // Only once the other replicas have purged can the superseded versions go.
    for voter in 0..cluster.voters.len() {
        if voter != leader {
            cluster.purge(voter, through).await;
        }
    }
    sweep().await;
    let dump = collection_dump(&cluster.voters[leader], cluster.group.group_id).await;
    assert_eq!(dump.iter().filter(|(key, _)| key[0] == b'v').count(), 1);
    cluster.commit(&mut model, 2, None).await;
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs16_collection_bounds_vector_bytes_during_concurrent_writes_on_all_voters() {
    use crate::oltp_runtime::search::collector::{Sweep, TICK_PAGES, visit};

    let cluster = Cluster::new().await;
    let mut model = Model::default();
    let leader = cluster.leader().await;
    let handle = &cluster.voters[leader].handle;
    let mut sweep = Sweep::default();
    let row = |at| {
        let bytes = (at as f32).to_le_bytes().repeat(2);
        Some((serde_json::json!({"id": 1, "value": at}), bytes))
    };

    for round in 0..4 {
        let oldest_pending = cluster.stamps.next.load(Ordering::SeqCst);
        for key in 0..16 {
            cluster.commit(&mut model, 1, row(key + 16 * round)).await;
        }
        let through = cluster.barrier_index().await;
        for voter in 0..cluster.voters.len() {
            cluster.purge(voter, through).await;
        }

        let raced = cluster.stamps.next.fetch_add(1, Ordering::SeqCst);
        let (sampled, snapshot_read) = oneshot::channel();
        let (written, wait_for_write) = oneshot::channel();
        let gate = Mutex::new(Some((sampled, wait_for_write)));
        let reader = handle.clone();
        let gated = (**handle).clone().with_collection_log(move || {
            let (sampled, wait_for_write) = gate.lock().unwrap().take().unwrap();
            let reader = reader.clone();
            Box::pin(async move {
                let bound = reader.collection_log().await?;
                sampled.send(()).unwrap();
                wait_for_write.await.unwrap();
                Ok(bound)
            })
        });
        let mut remaining = TICK_PAGES;
        let mut cut = None;
        let (result, ()) = tokio::join!(
            visit(
                &gated,
                &*cluster.stamps,
                |_| Box::pin(async { Ok(u64::MAX) }),
                &mut cut,
                &mut sweep,
                &mut remaining,
            ),
            async {
                snapshot_read.await.unwrap();
                cluster.commit_at(&mut model, 1, row(raced), raced).await;
                written.send(()).unwrap();
            }
        );
        result.unwrap();
        assert_eq!(remaining, TICK_PAGES - 1);
        let barrier = cluster.barrier_index().await;
        for voter in &cluster.voters {
            watchdog(|| async { voter.consensus.applied_index().filter(|at| *at >= barrier) })
                .await;
        }
        let expected = collection_dump(&cluster.voters[leader], cluster.group.group_id).await;
        for voter in &cluster.voters {
            let dump = collection_dump(voter, cluster.group.group_id).await;
            assert_eq!(dump, expected);
            let vector_bytes: usize = dump
                .iter()
                .filter(|(key, _)| key[0] == b'x')
                .map(|(_, value)| value.len())
                .sum();
            // One batch and the raced write are retained; preceding batches are reclaimed.
            assert_eq!(vector_bytes, 17 * 13);
            let config = dump
                .iter()
                .find(|(key, _)| key == b"mvcc/config/v1")
                .unwrap();
            let config: serde_json::Value = serde_json::from_slice(&config.1).unwrap();
            assert_eq!(config["gc_floor"], oldest_pending);
        }
    }
    cluster.shutdown().await;
}

/// A second Data range on the lead voter's pool, using the same worker budget.
async fn sibling_collection_range(
    cluster: &Cluster,
    leader: usize,
) -> (
    Arc<ParticipantHandle>,
    Arc<RaftConsensus<DataConfig, ParticipantMachine>>,
    ResidentGroup,
) {
    use crate::oltp::mvcc::store::direct::{DirectSchemaChange, DirectSchemaFence};

    let voter = &cluster.voters[leader];
    let member = voter
        .consensus
        .raft
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .nodes()
        .find(|&(&node, _)| node == voter.node)
        .unwrap()
        .1
        .clone();
    let group = GroupIdentity {
        group_id: nabedra_rt::ids::uuid_v4(),
        kind: GroupKind::Data {
            table_id: cluster.table,
            shard_id: nabedra_rt::ids::uuid_v4(),
        },
        ..cluster.group.clone()
    };
    let store = voter.pool.group(group.clone()).await.unwrap();
    let registry = EndpointRegistry::new(voter.shared.clone());
    let (resident, lease) = registry.reserve_replica(group, voter.node).unwrap();
    let log = TypedLogStore::<DataConfig>::new(store.clone(), voter.node)
        .await
        .unwrap()
        .with_resident(lease.clone())
        .unwrap();
    let machine = ParticipantMachine::new(store).unwrap();
    let state = HostedState::new(machine.clone(), lease.clone()).unwrap();
    let network = TypedNetworkFactory::<DataConfig>::new(
        voter.client.clone(),
        member.clone(),
        lease,
        voter.shared.clone(),
    )
    .unwrap();
    let config = batched_config(openraft::Config::default()).unwrap();
    let consensus = RaftConsensus::start(config, network, log, state)
        .await
        .unwrap();
    direct_leadership::watch(&consensus);
    consensus
        .raft
        .initialize(BTreeMap::from([(voter.node, member)]))
        .await
        .unwrap();
    let handle = Arc::new(
        ParticipantHandle::new(machine, consensus.clone()).with_collection_log(
            collection_log_reader(consensus.clone(), voter.client.clone()),
        ),
    );
    watchdog(|| async { handle.direct_clock().unwrap().leader_token() }).await;
    handle
        .fence_initial(
            nabedra_rt::ids::uuid_v4(),
            cluster.authority,
            cluster.catalog_group_id,
            1,
            1,
            full(),
        )
        .await
        .unwrap();
    let apply = |command| {
        handle.propose(
            OwnedCommand::new_owned(command, handle.resources(), ByteClass::Progress).unwrap(),
        )
    };
    let activate = ParticipantCommand::DirectSchema(DirectSchemaFence {
        authority: cluster.authority,
        table_id: cluster.table,
        change: DirectSchemaChange::Activate {
            lifecycle: cluster.table,
        },
    });
    assert!(matches!(
        apply(activate).await.unwrap().reply,
        ParticipantReply::DirectSchema(_)
    ));
    let fence = apply(cluster.search_fence()).await.unwrap();
    assert!(matches!(
        fence.reply,
        ParticipantReply::Search(SearchReply::Fenced { .. })
    ));
    let row = (serde_json::json!({"id": 1}), vec![0; 8]);
    let mut expected = None;
    for _ in 0..2 {
        let at = cluster.stamps.next.fetch_add(1, Ordering::SeqCst);
        let reply = apply(cluster.row_command(1, at, expected, Some(&row)))
            .await
            .unwrap()
            .reply;
        assert_eq!(
            reply,
            ParticipantReply::Direct(DirectReply::Applied { commit_ts: ts(at) })
        );
        expected = Some(ts(at));
    }
    purge_replica(&consensus, consensus.applied_index().unwrap()).await;
    assert!(Arc::ptr_eq(handle.resources(), &voter.shared));
    register_replica(&handle);
    (handle, consensus, resident)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs16_collection_one_voter_down_defers_only_its_range_until_purge() {
    use crate::oltp_runtime::search::collector::{Sweep, TICK_PAGES, tick, visit};

    let mut cluster = Cluster::new().await;
    let leader = cluster.leader().await;
    let follower = (leader + 1) % cluster.voters.len();
    let down = (leader + 2) % cluster.voters.len();
    let (healthy, healthy_raft, _resident) = sibling_collection_range(&cluster, leader).await;
    let handle = cluster.voters[leader].handle.clone();
    cluster.halt(down).await;
    let mut model = Model::default();
    for _ in 0..2 {
        cluster
            .commit(
                &mut model,
                1,
                Some((serde_json::json!({"id": 1}), vec![0; 8])),
            )
            .await;
    }

    // Model an unreachable peer whose request stays in flight until cancelled.
    // Force its range to be visited before the healthy one on this worker.
    let stalled = Arc::new(
        (*handle)
            .clone()
            .with_collection_log(|| Box::pin(std::future::pending())),
    );
    let mut last = Some(healthy.identity().group_id);
    nabedra_rt::time::timeout(
        Duration::from_secs(3),
        tick(
            vec![stalled, healthy.clone()],
            &*cluster.stamps,
            |_| Box::pin(async { Ok(u64::MAX) }),
            &mut HashMap::new(),
            &mut last,
        ),
    )
    .await
    .expect("an unreachable member consumed the worker tick");
    let versions = async |group| {
        collection_dump(&cluster.voters[leader], group)
            .await
            .iter()
            .filter(|(key, _)| key[0] == b'x')
            .count()
    };
    assert_eq!(versions(healthy.identity().group_id).await, 1);
    assert_eq!(versions(cluster.group.group_id).await, 2);

    // Once the missing replica falls below the purge point, the real log
    // query can use the two online voters. The missing one needs a snapshot.
    let through = cluster.barrier_index().await;
    cluster.purge(leader, through).await;
    cluster.purge(follower, through).await;
    visit(
        &handle,
        &*cluster.stamps,
        |_| Box::pin(async { Ok(u64::MAX) }),
        &mut None,
        &mut Sweep::default(),
        &mut { TICK_PAGES },
    )
    .await
    .unwrap();
    assert_eq!(versions(cluster.group.group_id).await, 1);
    healthy_raft.shutdown().await.unwrap();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vs16_collection_prescans_clean_ranges_and_caps_proposals_per_tick() {
    use crate::oltp_runtime::search::collector::{Sweep, TICK_PAGES, collect_range};

    let cluster = Cluster::new().await;
    let mut model = Model::default();
    let leader = cluster.leader().await;
    let handle = &cluster.voters[leader].handle;
    let collect = |safe_ts| CollectVersions {
        authority: cluster.authority,
        table_id: cluster.table,
        safe_ts,
        through: u64::MAX,
        after: None,
        vector_after: None,
        max_rows: 1,
    };
    let mut sweep = Sweep::default();
    let mut remaining = TICK_PAGES;
    for key in 1..=i64::from(TICK_PAGES) + 2 {
        cluster
            .commit(
                &mut model,
                key,
                Some((serde_json::json!({"id": key}), vec![0; 8])),
            )
            .await;
    }
    let safe = ts(cluster.stamps.next.load(Ordering::SeqCst) - 1);
    let before = cluster.barrier_index().await;
    let idle = collect_range(handle, collect(safe), &mut sweep, &mut remaining)
        .await
        .unwrap();
    assert_eq!(idle.proposals, 0);
    assert!(idle.skipped);
    assert_eq!(remaining, TICK_PAGES);
    assert_eq!(cluster.barrier_index().await, before);

    for key in 1..=i64::from(TICK_PAGES) + 2 {
        cluster
            .commit(
                &mut model,
                key,
                Some((serde_json::json!({"id": key}), vec![0; 8])),
            )
            .await;
    }
    let safe = ts(cluster.stamps.next.load(Ordering::SeqCst) - 1);
    let before = cluster.barrier_index().await;
    let first = collect_range(handle, collect(safe), &mut sweep, &mut remaining)
        .await
        .unwrap();
    assert_eq!(first.proposals, u64::from(TICK_PAGES));
    assert_eq!(first.versions, u64::from(TICK_PAGES));
    assert_eq!(
        cluster.barrier_index().await,
        before + u64::from(TICK_PAGES)
    );
    assert_eq!(remaining, 0);
    let deferred = collect_range(handle, collect(safe), &mut sweep, &mut remaining)
        .await
        .unwrap();
    assert_eq!(deferred.proposals, 0);

    remaining = TICK_PAGES;
    let resumed = collect_range(handle, collect(safe), &mut sweep, &mut remaining)
        .await
        .unwrap();
    assert_eq!(
        (resumed.proposals, resumed.versions, resumed.vectors),
        (2, 2, 2)
    );
    cluster.shutdown().await;
}
