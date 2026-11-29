#!/usr/bin/env python3
"""Plant named GC guard reverts and require their focused Rust tests to fail."""

import argparse
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
STORE = ROOT / "server/oltp-storage/src/oltp/mvcc/store"
COLLECTOR = ROOT / "server/src/oltp_runtime/search/collector.rs"
GUARD = """

fn collection_mutant(name: &str) -> bool {
    cfg!(test) && std::env::var("NABEDRA_GC_MUTANT").as_deref() == Ok(name)
}
"""

STORAGE_TESTS = {
    "authority": "rejects_wrong_binding",
    "table": "rejects_wrong_binding",
    "max_rows": "rejects_wrong_binding",
    "search_columns": "rejects_wrong_binding",
    "direct_pause": "refuses_a_split_barrier",
    "frozen_source": "refuses_a_split_barrier",
    "copying_child": "refuses_a_split_barrier",
    "floor": "blocks_below_floor",
    "metadata": "refuses_a_floor_that_would_overflow",
    "lower_floor": "blocks_below_floor",
    "intent": "skips_open_intents",
    "row_budget": "keeps_the_row_cursor",
    "byte_budget": "parts_a_long_row",
    "gc_ignores_reference": "keeps_vectors_named",
    "vector_cut": "keeps_vectors_named",
    "read_budget": "caps_reads_even_when",
    "wide_digest": "recovers_a_wide_continuation",
    "delete_anchor": "keeps_vectors_named",
    "skip_anchor_refs": "keeps_vectors_named",
    "feed_raced": "lowers_a_cut_when_the_feed_changed",
    "keep_tombstone": "removes_a_deleted_row_only",
    "stale_tombstone_cas": "conflicts_with_an_expected_version",
    "forget_reinserted_row": "keeps_a_head_and_vector_reinserted",
    "stop_wide_mismatch": "resumes_a_shifted_wide_bookmark",
}
SERVER_TESTS = {
    "issued_cap": "preserves_a_worker_one_update",
    "feed_cut": "keeps_a_live_worker_serving",
    "skip_prescan": "prescans_clean_ranges",
    "tick_page_budget": "prescans_clean_ranges",
}


def replace(source, old, new):
    if source.count(old) != 1:
        raise ValueError(f"expected exactly one guard matching {old!r}")
    return source.replace(old, new)


def storage_sources():
    search = (STORE / "search.rs").read_text()
    search = replace(search, "if command.authority != config.authority {",
                     'if command.authority != config.authority && !collection_mutant("authority") {')
    search = replace(search, "!matches!(group.kind, GroupKind::Data { table_id, .. } if table_id == command.table_id)",
                     '(!matches!(group.kind, GroupKind::Data { table_id, .. } if table_id == command.table_id) && !collection_mutant("table"))')
    search = replace(search, "|| !(1..=COLLECT_ROWS).contains(&command.max_rows)",
                     '|| (!(1..=COLLECT_ROWS).contains(&command.max_rows) && !collection_mutant("max_rows"))')
    search = replace(search, "    config.direct_pause.is_some()\n",
                     '    (config.direct_pause.is_some() && !collection_mutant("direct_pause"))\n')
    search = replace(search, "source.published_at.is_none())\n",
                     'source.published_at.is_none() && !collection_mutant("frozen_source"))\n')
    search = replace(search, "        || config.split_child.is_some_and(|child| !child.complete)",
                     '        || config.split_child.is_some_and(|child| !child.complete && !collection_mutant("copying_child"))')
    search = replace(search, "if !has_search_columns(&config) {",
                     'if !has_search_columns(&config) && !collection_mutant("search_columns") {')
    search = replace(search, "if command.safe_ts.get() > config.gc_floor {",
                     'if (command.safe_ts.get() > config.gc_floor && !collection_mutant("floor")) || collection_mutant("lower_floor") {')
    search = replace(search, "if encoded_length(&config, METADATA_BYTES).is_err() {\n            return reject(tx, Fault::ResourceLimit);",
                     'if encoded_length(&config, METADATA_BYTES).is_err() && !collection_mutant("metadata") {\n            return reject(tx, Fault::ResourceLimit);')

    feed = (STORE / "feed.rs").read_text()
    feed = replace(feed, "cut = cut.min(oldest);",
                   'if !collection_mutant("feed_raced") { cut = cut.min(oldest); }')

    row = (STORE / "row.rs").read_text()
    row = replace(row, "let cost = view.delete_cost(key.len());\n        if self.bytes != 0 && self.bytes + cost > COLLECT_BYTES {",
                  'let cost = view.delete_cost(key.len());\n        if self.bytes != 0 && self.bytes + cost > COLLECT_BYTES && !collection_mutant("byte_budget") {')
    row = replace(row, "let matched = cursor_digest(&key)? == digest;",
                  '''let matched = cursor_digest(&key)? == digest || collection_mutant("wide_digest");
    if !matched && collection_mutant("stop_wide_mismatch") {
        return Ok(None);
    }''')
    row = replace(row, "page.rows < command.max_rows && page.reads + 1 < COLLECT_READS",
                  '(page.rows < command.max_rows || collection_mutant("row_budget")) && page.reads + 1 < collection_read_limit()')
    row = replace(row, "if state.intent.is_none()\n            && !collect_row(",
                  'if (state.intent.is_none() || collection_mutant("intent"))\n            && !collect_row(')
    row = replace(row, "cursor = [anchor.key(), &[0]].concat();",
                  '''cursor = anchor.key().to_vec();
        if !collection_mutant("delete_anchor") {
            cursor.push(0);
        }''')
    row = replace(row, "if stamp > at && !forget {",
                  'if stamp > at && !forget && !collection_mutant("vector_cut") && !collection_mutant("gc_ignores_reference") {')
    row = replace(row, "if version.blobs.get(column) != Some(stamp) {",
                  'if version.blobs.get(column) != Some(stamp) || collection_mutant("skip_anchor_refs") || collection_mutant("gc_ignores_reference") {')
    row = replace(row, "&& newest == Some(at)",
                  '&& (newest == Some(at) || collection_mutant("forget_reinserted_row"))')
    row = replace(row, "if forget && !page.forget_row(view, head, anchor.key()) {",
                  'if forget && !collection_mutant("keep_tombstone") && !collection_mutant("stale_tombstone_cas") && !page.forget_row(view, head, anchor.key()) {')
    row = replace(row, "if self.reads == COLLECT_READS {", "if self.reads == collection_read_limit() {")
    row = replace(row, "self.reads + 1 < COLLECT_READS && self.record_read()",
                  "self.reads + 1 < collection_read_limit() && self.record_read()")
    return {
        STORE / "search.rs": search + GUARD,
        STORE / "feed.rs": feed + GUARD,
        STORE / "row.rs": row + GUARD + """
fn collection_read_limit() -> usize {
    if collection_mutant("read_budget") { 16_384 } else { COLLECT_READS }
}
""",
    }


def server_sources():
    source = COLLECTOR.read_text()
    source = replace(source, "ReadTs::new(durable.min(issued.get()))",
                     'ReadTs::new(if collection_mutant("issued_cap") { durable } else { durable.min(issued.get()) })')
    source = replace(source, "let safe_ts = log.oldest.map_or(safe_ts, |at| safe_ts.min(at));",
                     'let safe_ts = if collection_mutant("feed_cut") { safe_ts } else { log.oldest.map_or(safe_ts, |at| safe_ts.min(at)) };')
    source = replace(source, "if !probe.eligible {",
                     'if !probe.eligible && !collection_mutant("skip_prescan") {')
    source = replace(source, "*remaining -= 1;",
                     'if !collection_mutant("tick_page_budget") { *remaining -= 1; }')
    return {COLLECTOR: source + GUARD}


def executable(command, log, target):
    with log.open("w") as stream:
        result = subprocess.run(command, cwd=ROOT / "server", stdout=stream, stderr=subprocess.STDOUT)
    result.check_returncode()
    with log.open() as stream:
        for line in stream:
            if line.startswith("{"):
                artifact = json.loads(line)
                if artifact.get("target", {}).get("name") == target and artifact.get("executable"):
                    return artifact["executable"]
    raise RuntimeError(f"{target} executable missing from {log}")


def run_suite(args, suite, sources, tests, target, features):
    originals = {path: path.read_bytes() for path in sources}
    cargo = ["bash", str(args.build_wrapper), "test"] if args.build_wrapper else ["cargo", "test", "-j", "4", "--locked"]
    command = cargo + features + ["--lib", "--no-run", "--message-format=json"]
    # Keep the planted sources scoped to compilation. The tests run the
    # resulting executable and the working tree is restored first.
    try:
        for path, source in sources.items():
            path.write_text(source)
        binary = executable(command, args.logs / f"mutants-compile-{suite}.log", target)
    finally:
        for path, original in originals.items():
            path.write_bytes(original)
    survivors = []
    for mutant, test in tests.items():
        with (args.logs / f"mutant-{mutant}.log").open("w+") as stream:
            status = subprocess.run(
                [binary, f"vs16_collection_{test}", "--test-threads=4"],
                cwd=ROOT / "server",
                env=os.environ | {"NABEDRA_GC_MUTANT": mutant},
                stdout=stream, stderr=subprocess.STDOUT,
            )
            stream.seek(0)
            killed = status.returncode == 101 and "test result: FAILED" in stream.read()
        print(f"{mutant}: {'killed' if killed else f'survived ({status.returncode})'}", flush=True)
        if not killed:
            survivors.append(mutant)
    return survivors


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--logs", required=True, type=Path)
    parser.add_argument("--build-wrapper", type=Path)
    parser.add_argument("--suite", choices=("all", "storage", "server"), default="all")
    args = parser.parse_args()
    args.logs = args.logs.resolve()
    args.logs.mkdir(parents=True, exist_ok=True)
    survivors = []
    if args.suite in ("all", "storage"):
        survivors += run_suite(args, "storage", storage_sources(), STORAGE_TESTS,
                               "nabedra_oltp_storage", ["-p", "nabedra-oltp-storage"])
    if args.suite in ("all", "server"):
        survivors += run_suite(args, "server", server_sources(), SERVER_TESTS,
                               "nabedra_database_server", ["--no-default-features", "--features", "oltp"])
    return int(bool(survivors))


if __name__ == "__main__":
    raise SystemExit(main())
