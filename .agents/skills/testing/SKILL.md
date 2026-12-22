---
name: testing
description: Use for rubrics, evidence, a code review, a performance review, or a bug to find or fix.
---

# Testing

A rubric is a CSV of what the product guarantees. Each row, a record, is one guarantee. A check is the
script that shows whether it holds, and the evidence is what the check observed.

[AGENTS.md](../../../AGENTS.md) says who does what, how many attempts a record gets and what a PASS is.

## Files

```text
docs/testing/<version>/
  README.md              # what this version does to earlier records
  RUBRIC-FREEZE.sha256
  <component>/           # server (all engines), oltp, olap, cache, events, orm (both languages)
    STATUS.md            # one row for each record: | ID | Name | Kind | Status | Note |
    rubrics/<category>.csv
    evidence/<category>/<ID>.md
    evidence/<category>/assets/<ID>/
    helpers/<ID>/        # the check
```

[1.0.0](../../../docs/testing/1.0.0/README.md) is the first version with records and defines the words they use.
Start a later version from the files of the newest one. A record starts from a use case in
[docs/product](../../../docs/product/USE_CASES.md). When a verdict changes, change the mark of its use case too.

Older guarantees are in the [registers](../../../docs/testing/guarantees/README.md), such as `OLTP-G04`.
Their checks are in `docs/testing/checks/` and their results in `docs/testing/coverage-matrix.md`.
[The testing system](../../../docs/testing/README.md) explains the tools. They stay valid: use them, and
write a guarantee in one place only.

## Records

A CSV has exactly these six columns:

| Column | Holds |
| --- | --- |
| `id` | A unique ID, as `OLAP-001` |
| `type` | `use-case`: what must work. `invariant`: what must never happen. `liveness`: what must happen in the end |
| `functionality` | The part of the system, whatever its implementation |
| `name` | The guarantee in a few words |
| `specification` | The expected behaviour with its conditions, edge cases and exceptions |
| `pass_criteria` | A finite list of what must be observed: scenarios, counts, limits and a negative control |

- One record holds one guarantee that a power user would want before running this in production.
- Describe behaviour, not implementation. Put a number where you would write "quickly" or "correctly".

## The work

1. Find the records and register rows the change touches. For the registers,
   `python3 scripts/testing/matrix.py select --base <sha> --head <sha>` lists them with their checks.
   Check only those. Run everything only when the owner asks.
2. Write the records that are missing, freeze them, show them to the owner and carry on without waiting.
3. Implement, then have another agent write and run the checks. A simple bug can be fixed where it is,
   without a plan or a team.
4. A fixed bug leaves a check that fails on the old code and a [bug record](../../../docs/testing/bugs/README.md).
5. Write the evidence, then update `STATUS.md`.

| Status | When |
| --- | --- |
| `PASS` | Every sentence of the pass criteria was observed |
| `FAIL` | A sentence was observed to be false |
| `PARTIAL_PASS` | Some sentences were observed, none was false, and the rest is still to be checked |
| `BLOCKED` | Something outside the product prevents a verdict, such as a broken fixture |
| `PENDING` | No check has run |

For anything but a PASS, say what is missing and what the next check is.

## Where a check runs

- **On a GitHub runner** for full suites, images, crash campaigns and many seeds.
  [GitHub Actions for checks](../../../docs/testing/github-actions.md) explains how to dispatch and read
  a run.
- **On the laptop** for one scenario on a built binary, a few [seeds](../../../docs/testing/simulation.md),
  timed checks, and several machines as Docker containers.
- Workflows start by hand, never on a commit or a PR. S3 is the only cloud service a check may call.

`specs/` holds [TLA+ models](../../../specs/README.md) of some protocols, with their own checks. Write a
new one only when the owner asks.

## Evidence

One short note for each record, so that somebody else can repeat the check: the commit and the binary's
hash, the machines, how each sentence was observed with the measured values, how the negative control
failed, what was not observed, and the command to run it again. Raw output goes in `assets/`, up to about
200 KB, and the note links it. Use a seed, a simulator or a sandbox where a real run cannot be repeated.

## Performance

A performance record times something a user waits for, such as a point read or a 100,000-row insert, and
sets a limit. Keep it small enough for the laptop.

- Against an older commit, use [the paired runner](../../../docs/testing/perf/README.md).
- Against another system, give both the same data, durability, CPU and memory:

| Engine | Compare with |
| --- | --- |
| OLTP | ScyllaDB, Cassandra or MongoDB for point operations. PostgreSQL, MySQL or CockroachDB for transactions. SQLite embedded |
| OLAP | Spark SQL, ClickHouse or Trino on several machines. DuckDB or ClickHouse on one |
| Cache | Valkey, Redis, Memcached |
| Events | Kafka, Redpanda, Pulsar, NATS JetStream |
| Vector search | pgvector, Qdrant, Milvus, Pinecone |
