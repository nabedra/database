//! The retry rule of the direct path (`nabedra_check::checker::direct::results`, always on) and the
//! opt-in rule about refusals (`direct::request_rules`) on captured, existing and written
//! histories.
//!
//! `tests/fixtures/unreviewed_dr1_dr2/` holds histories captured by PR #118 at `9b810d96`: one
//! seed, one local run, a simulated fault model. They are **unreviewed findings**. DR-1 and DR-2
//! are open, and whether they break a guarantee is for a later review. These tests say
//! what the rules report on them. They do not say that a guarantee passes or fails, and this
//! file is not part of the `check-history` evidence.
//!
//! The 14th captured history, `dr2_admission_full_control_not_sent`, is left out. It was written
//! as a control, but its own first retry went on the wire and became the delayed attempt, so it
//! is neither a valid control nor a planned reproduction (`dr-repro` report).

use nabedra_check::checker::direct::results::OTHER_BODY_UNKNOWN;
use nabedra_check::checker::direct::{
    self, InsertConflict, Options, ROW_CONFLICT, insert_conflict,
};
use nabedra_check::checker::linearizable::DEFAULT_MAX_CONFIGS;
use nabedra_check::checker::{Anomaly, Verdict};
use nabedra_check::history::{Event, EventType, Outcome, pair, read_jsonl, reindex};
use nabedra_check::rng::SplitMix64;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

const UNSTABLE: &str = "unstable-result";
const EFFECT: &str = "not-applied-took-effect";

const NOT_APPLIED: Options = Options {
    request_not_applied: true,
    max_configs: DEFAULT_MAX_CONFIGS,
};

fn tests_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests")
}

fn read(path: &Path) -> Vec<Event> {
    let file = std::fs::File::open(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    read_jsonl(std::io::BufReader::new(file)).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
}

/// The JSONL files of a directory by name, sorted.
fn jsonl_files(dir: &Path) -> Vec<(String, PathBuf)> {
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|x| x == "jsonl"))
        .map(|path| {
            let name = path.file_stem().unwrap().to_str().unwrap().to_string();
            (name, path)
        })
        .collect();
    files.sort();
    files
}

/// What the opt-in rule adds to the default verdict, which must stay a prefix of the new one.
fn added(events: &[Event], rules: &Options) -> Vec<Anomaly> {
    let default = direct::check(events);
    let with = direct::check_with(events, rules);
    let (kept, new) = with.anomalies.split_at(default.anomalies.len());
    assert_eq!(
        kept, default.anomalies,
        "the rule changed a default anomaly"
    );
    new.to_vec()
}

fn kinds(anomalies: &[Anomaly]) -> Vec<&str> {
    anomalies.iter().map(|a| a.kind.as_str()).collect()
}

/// What a captured history is, with the kinds that it must raise.
enum Captured {
    /// The finding was reproduced: the default's kinds, and whether the opt-in rule hits.
    Reproduced(&'static [&'static str], bool),
    /// A valid control, or a case whose answers stayed unknown.
    Clean,
}

use Captured::{Clean, Reproduced};

const DR1: &[&str] = &[UNSTABLE];
/// The default does not read `not_applied` as a statement about the request.
const DR2: &[&str] = &[];

const FINDINGS: &[(&str, Captured)] = &[
    ("dr1_insert_refused-seed-1", Reproduced(DR1, true)),
    ("dr1_insert_refused_control_lost-seed-1", Clean),
    ("dr1_insert_refused_control_not_sent-seed-1", Clean),
    ("dr1_sequential_retry-seed-1", Reproduced(DR1, false)),
    ("dr1_update-seed-1", Reproduced(DR1, false)),
    ("dr1_update_control_lost-seed-1", Clean),
    ("dr1_update_control_not_sent-seed-1", Clean),
    ("dr2_admission_full-seed-1", Reproduced(DR2, true)),
    ("dr2_admission_full_control_lost-seed-1", Clean),
    // DR-2 was not reproduced here: every retry was answered unknown, and the row applied.
    ("dr2_all_links-seed-1", Clean),
    ("dr2_leader_and_first_link-seed-1", Reproduced(DR2, true)),
    ("dr2_leader_and_second_link-seed-1", Reproduced(DR2, true)),
    ("dr2_leader_link-seed-1", Reproduced(DR2, true)),
];

#[test]
fn unreviewed_findings_are_flagged_and_controls_are_not() {
    let files = jsonl_files(&tests_dir().join("fixtures/unreviewed_dr1_dr2"));
    assert_eq!(
        files.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        FINDINGS.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        "every captured history has an expectation"
    );
    for ((name, path), (_, captured)) in files.iter().zip(FINDINGS) {
        let events = read(path);
        let (by_default, opt_in) = match captured {
            Reproduced(kinds, opt_in) => (*kinds, *opt_in),
            Clean => (DR2, false),
        };
        let default = direct::check(&events);
        println!("{name}: {:?}, opt-in {opt_in}", default.kinds());
        assert_eq!(default.kinds(), by_default, "{name}: {default:#?}");
        assert_eq!(default.anomalies.len(), by_default.len(), "{name}");
        assert_eq!(default.unclassified_conflicts, 0, "{name}");
        let hits = added(&events, &NOT_APPLIED);
        assert_eq!(kinds(&hits), [EFFECT][..usize::from(opt_in)], "{name}");
    }
}

/// Each DR-1 history shows the finding without its last answer too: the effect of a request that had
/// answered a no-op or a row conflict.
#[test]
fn dr1_is_flagged_without_a_second_answer() {
    let dir = tests_dir().join("fixtures/unreviewed_dr1_dr2");
    for name in ["dr1_insert_refused", "dr1_update"] {
        let events = read(&dir.join(format!("{name}-seed-1.jsonl")));
        let verdict = direct::check(&events);
        let last = *verdict.anomalies[0].events.last().unwrap();
        let lone: Vec<Event> = events.into_iter().filter(|e| e.index != last).collect();
        let verdict = direct::check(&lone);
        assert_eq!(
            verdict.kinds(),
            ["non-linearizable"],
            "{name}: {verdict:#?}"
        );
    }
}

/// The report of each rule names the events that the finding is about.
#[test]
fn findings_name_the_answers_that_disagree() {
    let load = |name: &str| {
        let dir = tests_dir().join("fixtures/unreviewed_dr1_dr2");
        read(&dir.join(format!("{name}-seed-1.jsonl")))
    };
    let update = direct::check(&load("dr1_update")).anomalies;
    assert_eq!(update[0].events, [9, 10, 18, 19]);
    assert!(update[0].detail.contains("NoOp") && update[0].detail.contains("Commit"));
    let insert = direct::check(&load("dr1_insert_refused")).anomalies;
    assert_eq!(insert[0].events, [11, 12, 20, 21]);
    assert!(insert[0].detail.contains("RowConflict"));
    let refused = added(&load("dr1_insert_refused"), &NOT_APPLIED);
    for (events, about) in [
        (refused[0].events.clone(), vec![11, 12, 9, 10, 18, 19]),
        (
            added(&load("dr2_leader_link"), &NOT_APPLIED)[0]
                .events
                .clone(),
            vec![12, 13, 7, 8, 9, 10, 17, 18],
        ),
    ] {
        for index in about {
            assert!(events.contains(&index), "{index} not in {events:?}");
        }
    }
}

/// The hits of the opt-in rule on the corpus and the older fixtures, whose default verdicts are in
/// `history_corpus`.
#[test]
fn opt_in_hits_on_the_corpus_and_fixtures() {
    let mut hits = Vec::new();
    for dir in ["corpus", "fixtures"] {
        for (name, path) in jsonl_files(&tests_dir().join(dir)) {
            for anomaly in added(&read(&path), &NOT_APPLIED) {
                hits.push((name.clone(), anomaly.kind));
            }
        }
    }
    let hits: Vec<(&str, &str)> = hits.iter().map(|(n, k)| (n.as_str(), k.as_str())).collect();
    // The row conflict says `not_applied`. The default flags the same history.
    assert_eq!(hits, [("direct_row_conflict_took_effect", EFFECT)]);
}

/// With the message of a row conflict in place of every other `conflict`, the history must be
/// flagged: it is the message that decides.
fn over_a_row(events: &[Event]) -> Vec<Event> {
    let mut row = events.to_vec();
    for event in row.iter_mut().filter(|e| e.kind == EventType::Fail) {
        if event.value["code"] == "conflict" {
            event.value["message"] = json!(ROW_CONFLICT);
        }
    }
    row
}

/// Legal histories in which nothing took effect. Another client's insert gets a `conflict` that is
/// not about a row: a reason of the queued path, or no recorded reason. The rule of `e4f44961`
/// flagged every one.
#[test]
fn legal_conflicts_that_are_not_about_a_row_are_not_flagged() {
    let files = jsonl_files(&tests_dir().join("fixtures/legal_conflicts"));
    assert_eq!(files.len(), 12);
    for (name, path) in files {
        let events = read(&path);
        let default = direct::check(&events);
        assert!(default.valid, "{name}: {:#?}", default.anomalies);
        assert!(added(&events, &NOT_APPLIED).is_empty(), "{name}");
        assert_eq!(
            default.unclassified_conflicts,
            usize::from(name.ends_with("no_message")),
            "{name}"
        );
        let row = added(&over_a_row(&events), &NOT_APPLIED);
        assert_eq!(kinds(&row), [EFFECT], "{name}");
    }
}

/// Not legal, or not certainly: an effect of an earlier attempt appears after a refusal that says
/// `not_applied`. The refusal is not a row conflict, so the opt-in rule leaves these out (its module
/// doc says why). A stricter rule may flag them, and then they move out of here.
#[test]
fn accepted_misses() {
    let files = jsonl_files(&tests_dir().join("fixtures/accepted_misses"));
    assert_eq!(files.len(), 10);
    for (name, path) in files {
        let events = read(&path);
        assert!(direct::check(&events).valid, "{name}");
        assert!(added(&events, &NOT_APPLIED).is_empty(), "{name}");
        let row = added(&over_a_row(&events), &NOT_APPLIED);
        assert_eq!(kinds(&row), [EFFECT], "{name}");
    }
}

/// The message is read wherever the code is. For each spelling: an "abandoned" refusal is no
/// result and no row, and a row conflict is both a result and a refusal.
#[test]
fn every_spelling_of_a_conflict_is_classified() {
    let files = jsonl_files(&tests_dir().join("fixtures/conflict_spellings"));
    assert_eq!(files.len(), 15);
    for (name, path) in files {
        let events = read(&path);
        let row = name.starts_with("row_");
        let verdict = direct::check(&events);
        assert_eq!(verdict.kinds(), [UNSTABLE][..usize::from(row)], "{name}");
        assert_eq!(verdict.unclassified_conflicts, 0, "{name}");
        let hits = added(&events, &NOT_APPLIED);
        assert_eq!(kinds(&hits), [EFFECT][..usize::from(row)], "{name}");
    }
}

/// If the product rewords the row conflict, or a writer drops it, the rules go quiet on it. The
/// verdict must say how many answers they left out, once, by default and with the opt-in rule.
#[test]
fn a_reworded_row_conflict_is_counted() {
    let dir = tests_dir().join("fixtures/unreviewed_dr1_dr2");
    let captured = read(&dir.join("dr1_insert_refused-seed-1.jsonl"));
    let verdict = direct::check(&captured);
    assert!(verdict.has(UNSTABLE));
    let json = serde_json::to_value(&verdict).unwrap();
    assert_eq!(json.get("unclassified_conflicts"), None, "zero is absent");
    for message in [json!("a row with this key already exists"), Value::Null] {
        let mut reworded = captured.clone();
        let refused = reworded
            .iter_mut()
            .find(|e| e.value["message"] == ROW_CONFLICT)
            .unwrap();
        refused.value["message"] = message;
        for rules in [&NOT_APPLIED, &Options::default()] {
            let verdict = direct::check_with(&reworded, rules);
            assert!(verdict.valid, "{:#?}", verdict.anomalies);
            assert_eq!(verdict.unclassified_conflicts, 1);
            let json = serde_json::to_value(&verdict).unwrap();
            assert_eq!(json["unclassified_conflicts"], 1);
        }
        assert_eq!(direct::check(&reworded).unclassified_conflicts, 1);
        // Also when the history is flagged for something else.
        reworded.extend(
            read(&dir.join("dr1_update-seed-1.jsonl"))
                .into_iter()
                .map(|mut e| {
                    if !e.is_nemesis() {
                        e.process += 1000;
                    }
                    e.key = e.key.map(|k| format!("other-{k}"));
                    e
                }),
        );
        reindex(&mut reworded);
        let verdict = direct::check(&reworded);
        assert_eq!(
            (verdict.kinds(), verdict.unclassified_conflicts),
            (vec![UNSTABLE.into()], 1)
        );
        let merged = Verdict::merge([Verdict::new(0, Vec::new()), verdict]);
        assert_eq!(merged.unclassified_conflicts, 1);
    }
}

/// The rule about refusals is off unless asked for.
#[test]
fn the_rule_about_refusals_is_off_by_default() {
    assert_eq!(
        Options::default(),
        Options {
            request_not_applied: false,
            max_configs: DEFAULT_MAX_CONFIGS,
        }
    );
    for (_, path) in jsonl_files(&tests_dir().join("fixtures/unreviewed_dr1_dr2")) {
        let events = read(&path);
        let default = direct::check(&events);
        assert_eq!(default, direct::check_with(&events, &Options::default()));
        assert!(!default.has(EFFECT));
    }
}

/// What the generated store does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reading {
    /// It records every result under its identity, as the plan's dedup key and D03 say: the same
    /// body gets it again, and another body is refused. A refusal before execution stops the
    /// attempts of its request that are still on their way.
    Holds,
    /// The same, except where the checker accepts more: a no-op or a row conflict does not hold the
    /// identity against another body, and `insert_many` over a present row is not recorded.
    Promised,
    /// The shipped executor, and `plans/oltp-direct-path.md` before 2026-11-24: only commits are
    /// recorded, and a refusal speaks for its attempt alone.
    Shipped,
}

#[derive(Clone, Debug)]
struct Request {
    f: &'static str,
    anchor: String,
    value: Value,
    id: String,
}

impl Request {
    fn body(&self) -> String {
        format!("{} {}", self.f, self.value)
    }

    fn same(&self, other: &Request) -> bool {
        self.id == other.id && self.anchor == other.anchor && self.body() == other.body()
    }

    fn rows(&self) -> Vec<(String, Value)> {
        let Some(rows) = self.value.as_array() else {
            return vec![(self.anchor.clone(), self.value.clone())];
        };
        let key = |row: &Value| row["id"].as_str().unwrap().to_string();
        rows.iter()
            .map(|row| (key(row), row["value"].clone()))
            .collect()
    }

    fn event(&self, kind: EventType, process: u64, value: Value) -> Event {
        let mut event = Event::new(kind, process, self.f)
            .with_key(&self.anchor)
            .with_value(value);
        event.request_id = (self.f != "get").then(|| self.id.clone());
        event
    }
}

type Reply = (EventType, Value);

fn refusal(code: &str, message: &str) -> Reply {
    let value = json!({"not_applied": true, "code": code, "message": message});
    (EventType::Fail, value)
}

#[derive(Default)]
struct Store {
    rows: BTreeMap<String, Value>,
    /// By anchor and request ID, the body that holds the identity and its result.
    commits: BTreeMap<(String, String), (String, Reply)>,
    /// By anchor, request ID and body, the results without a commit.
    unchanged: BTreeMap<(String, String, String), Reply>,
}

impl Store {
    /// The recorded answer to a request.
    fn record(&self, request: &Request) -> Option<Reply> {
        let id = (request.anchor.clone(), request.id.clone());
        if let Some((body, reply)) = self.commits.get(&id) {
            let own = (id.0.clone(), id.1.clone(), request.body());
            return Some(if *body == request.body() {
                reply.clone()
            } else if self.unchanged.contains_key(&own) {
                // It has a result, so it is not refused as reuse of the body that committed since.
                refusal("overloaded", "direct in-flight budget is full")
            } else {
                refusal(
                    "conflict",
                    "request_id was already used with a different request body",
                )
            });
        }
        self.unchanged.get(&(id.0, id.1, request.body())).cloned()
    }

    fn run(&mut self, request: &Request, reading: Reading) -> Reply {
        if request.f == "get" {
            let row = self.rows.get(&request.anchor).cloned();
            return (EventType::Ok, row.unwrap_or(Value::Null));
        }
        if let Some(reply) = self.record(request) {
            return reply;
        }
        let rows = request.rows();
        let exists = rows.iter().any(|(key, _)| self.rows.contains_key(key));
        let (reply, commits) = match request.f {
            "insert" | "insert_many" if exists => {
                (refusal("conflict", "primary key already exists"), false)
            }
            "update" | "delete" => ((EventType::Ok, json!(exists)), exists),
            "insert_many" => ((EventType::Ok, json!(rows.len())), true),
            _ => ((EventType::Ok, Value::Null), true),
        };
        for (key, value) in rows.into_iter().filter(|_| commits) {
            if request.f == "delete" {
                self.rows.remove(&key);
            } else {
                self.rows.insert(key, value);
            }
        }
        let (anchor, id, body) = (request.anchor.clone(), request.id.clone(), request.body());
        if commits || reading == Reading::Holds {
            self.commits.insert((anchor, id), (body, reply.clone()));
        } else if reading == Reading::Promised && request.f != "insert_many" {
            self.unchanged.insert((anchor, id, body), reply.clone());
        }
        reply
    }
}

struct Attempt {
    request: Request,
    process: u64,
    reply: Option<Reply>,
    /// Stopped by a refusal of the same request.
    stopped: bool,
}

/// Concurrent clients over few keys. Replies get lost, attempts arrive late, requests are retried
/// after every kind of answer (also by another client at the same time) and refused before they
/// run, and some IDs are used again with another body.
/// With `queued`, some inserts are refused with a `conflict` of the queued path, which is recorded
/// nowhere and stops nothing.
fn generated(seed: u64, operations: usize, reading: Reading, queued: bool) -> Vec<Event> {
    let mut rng = SplitMix64::new(seed);
    let mut below = move |n: u64| rng.next_u64() % n;
    let mut store = Store::default();
    let mut events = Vec::new();
    let mut open: Vec<Option<Attempt>> = (0..5).map(|_| None).collect();
    let mut late: Vec<Request> = Vec::new();
    let mut sent: Vec<Request> = Vec::new();
    // Requests that were answered with a commit. A refusal does not take that back.
    let mut answered = BTreeSet::new();
    let (mut invoked, mut processes, mut values) = (0, 0, 0);
    while invoked < operations || open.iter().any(Option::is_some) {
        let client = below(5) as usize;
        match open[client].take() {
            None if invoked < operations => {
                invoked += 1;
                let request = if !sent.is_empty() && below(2) == 0 {
                    // Send one of the last requests again, whatever its answers so far.
                    let recent = below(sent.len().min(6) as u64) as usize;
                    let mut request = sent[sent.len() - 1 - recent].clone();
                    let single = ["insert", "update", "upsert"].contains(&request.f);
                    if below(12) == 0 && single && store.record(&request).is_some() {
                        values += 2;
                        request.value = json!(values);
                    }
                    request
                } else {
                    values += 2;
                    let key = below(3);
                    let anchor = format!("k{key}");
                    let (f, value) = match below(9) {
                        0 | 1 => ("get", Value::Null),
                        2 | 3 => ("insert", json!(values)),
                        4 => ("update", json!(values)),
                        5 | 6 => ("delete", Value::Null),
                        7 => ("upsert", json!(values)),
                        _ => {
                            let next = format!("k{}", key + 1);
                            let rows = json!([
                                {"id": anchor, "value": values},
                                {"id": next, "value": values + 1},
                            ]);
                            ("insert_many", rows)
                        }
                    };
                    let id = format!("r{values}");
                    Request {
                        f,
                        anchor,
                        value,
                        id,
                    }
                };
                let invoke = request.event(EventType::Invoke, processes, request.value.clone());
                events.push(invoke);
                if request.f != "get" {
                    sent.push(request.clone());
                }
                open[client] = Some(Attempt {
                    request,
                    process: processes,
                    reply: None,
                    stopped: false,
                });
                processes += 1;
            }
            None => {}
            Some(attempt) if attempt.reply.is_some() => {
                let (kind, value) = attempt.reply.unwrap();
                let request = attempt.request;
                if request.f != "get" && below(4) == 0 {
                    events.push(request.event(EventType::Info, attempt.process, Value::Null));
                    continue;
                }
                if request.f != "get" && kind == EventType::Ok && value != json!(false) {
                    answered.insert((request.id.clone(), request.body()));
                }
                events.push(request.event(kind, attempt.process, value));
            }
            Some(attempt) if attempt.request.f != "get" && below(5) == 0 => {
                // The client stops waiting. The attempt may still arrive.
                let request = attempt.request;
                events.push(request.event(EventType::Info, attempt.process, Value::Null));
                if !attempt.stopped && below(4) != 0 {
                    late.push(request);
                }
            }
            Some(mut attempt) => {
                let request = &attempt.request;
                let may_refuse = reading == Reading::Shipped
                    || store.record(request).is_none()
                    || answered.contains(&(request.id.clone(), request.body()));
                // A stopped attempt stops no others: a later attempt may have committed by now.
                let refuse = request.f != "get" && !attempt.stopped && may_refuse && below(3) == 0;
                let reply = if attempt.stopped || refuse {
                    refusal("overloaded", "direct in-flight budget is full")
                } else if queued
                    && request.f.starts_with("insert")
                    && store.record(request).is_none()
                    && below(5) == 0
                {
                    refusal("conflict", "original request run was abandoned")
                } else {
                    store.run(request, reading)
                };
                // No record of the batch stops its earlier attempts, so its refusal does.
                let refused_batch =
                    request.f == "insert_many" && reply.1["message"] == ROW_CONFLICT;
                if reading != Reading::Shipped && (refuse || refused_batch) {
                    late.retain(|other| !other.same(request));
                    for other in open.iter_mut().flatten() {
                        other.stopped |= other.reply.is_none() && other.request.same(request);
                    }
                }
                attempt.reply = Some(reply);
                open[client] = Some(attempt);
            }
        }
        if !late.is_empty() && below(12) == 0 {
            let request = late.swap_remove(below(late.len() as u64) as usize);
            store.run(&request, reading);
        }
    }
    for key in 0..4 {
        let request = Request {
            f: "get",
            anchor: format!("k{key}"),
            value: Value::Null,
            id: String::new(),
        };
        events.push(request.event(EventType::Invoke, processes, Value::Null));
        let (kind, value) = store.run(&request, reading);
        events.push(request.event(kind, processes, value));
    }
    reindex(&mut events);
    events
}

/// A store that keeps the retry rule is never flagged by default, and one that also keeps the reading
/// of the opt-in rule never by that. The same clients on a store that recomputes are, often, which
/// shows that the first half is not empty. `NABEDRA_CASES` sets the number of seeds.
#[test]
fn a_store_that_keeps_its_promises_is_never_flagged() {
    let seeds = std::env::var("NABEDRA_CASES").map_or(200, |n| n.parse().unwrap());
    let (mut replays, mut unstable, mut by_default, mut effects) = (0, 0, 0, 0);
    let (mut refusals, mut not_judged) = (0, 0);
    for seed in 0..seeds {
        for reading in [Reading::Holds, Reading::Promised] {
            let events = generated(seed, 60, reading, false);
            let verdict = direct::check(&events);
            assert!(verdict.valid, "seed {seed}, {reading:?}: {verdict:#?}");
            assert_eq!(verdict.unclassified_conflicts, 0, "seed {seed}");
            if reading == Reading::Holds {
                // A store that decides everything leaves nothing open, but a refusal may be lost.
                let mut counts = verdict.not_judged.iter();
                let unknown = |(n, c): (&String, &usize)| *c == 0 || n == OTHER_BODY_UNKNOWN;
                assert!(counts.all(unknown), "seed {seed}");
                refusals += usize::from(refused_after_a_result(&events));
            } else {
                not_judged += usize::from(verdict.not_judged.values().any(|c| *c > 0));
                replays += usize::from(has_replay(&events));
            }
            // The default does not accept every conflict of the queued path, so only the opt-in
            // rule is judged with them.
            for queued in [false, true] {
                let events = generated(seed, 60, reading, queued);
                let hits = added(&events, &NOT_APPLIED);
                assert!(hits.is_empty(), "seed {seed}, queued {queued}: {hits:#?}");
            }
        }
        let events = generated(seed, 60, Reading::Shipped, false);
        let verdict = direct::check(&events);
        unstable += usize::from(verdict.has(UNSTABLE));
        by_default += usize::from(!verdict.valid);
        effects += usize::from(!added(&events, &NOT_APPLIED).is_empty());
    }
    println!(
        "{seeds} seeds. Two stores that keep the rule: 0 flagged, {replays} with a replay that the row contradicts, {refusals} with a refusal that only a result without a commit explains, {not_judged} with something not judged. The store that recomputes: {by_default} flagged by default, {unstable} with {UNSTABLE}, {effects} {EFFECT}"
    );
    assert!(replays * 10 >= seeds as usize && refusals * 20 >= seeds as usize);
    assert!(unstable * 5 >= seeds as usize && effects * 20 >= seeds as usize);
}

/// Another body was refused under an identity in which no attempt was answered with a commit.
fn refused_after_a_result(events: &[Event]) -> bool {
    let ops = pair(events).unwrap().ops;
    let reused = "request_id was already used with a different request body";
    let mut refused = ops
        .iter()
        .filter(|op| op.complete_value["message"] == reused);
    refused.any(|refused| {
        let mut same = ops
            .iter()
            .filter(|op| op.key == refused.key && op.request_id == refused.request_id);
        !same.any(|op| op.outcome == Outcome::Ok && op.complete_value != json!(false))
    })
}

/// A no-op or a row conflict was answered again although the row had changed in between: the history
/// is not linearizable if each attempt is judged alone.
fn has_replay(events: &[Event]) -> bool {
    let mut alone = events.to_vec();
    let ops = pair(events).unwrap().ops;
    // Give every attempt without a commit an identity of its own.
    for (i, op) in ops.iter().enumerate() {
        let no_op = op.outcome == Outcome::Ok && op.complete_value == json!(false);
        let refused = op.outcome == Outcome::Fail && op.complete_value["message"] == ROW_CONFLICT;
        if no_op || refused {
            for position in std::iter::once(op.call).chain(op.done) {
                alone[position].request_id = Some(format!("alone{i}"));
            }
        }
    }
    direct::check(&alone).has("non-linearizable")
}
