# What 1.0 must guarantee

| Metadata | Value |
| --- | --- |
| Baseline | 0.5.1 |
| Use cases | [docs/product/USE_CASES.md](../../product/USE_CASES.md) |
| Rubric frozen | 2026-12-22, before any work on 1.0. The six records of [the plan to replace PySpark](../../../plans/olap-replaces-pyspark.md) joined the same day, in files of their own: OLAP-040 to 042, ORM-014, ORM-015 and SRV-030. Check it with `sha256sum -c RUBRIC-FREEZE.sha256` in this folder |
| Checked | Nothing yet |

1.0 is the version a bank, a large product or a startup can trust with its only copy of the data. These 176 records say what that means. Until each one passes, or the owner drops it, the version isn't 1.0.

| Component | Records | About |
| --- | --- | --- |
| [server](server/STATUS.md) | 30 | Setup, security, operations, size and updates, for every engine |
| [oltp](oltp/STATUS.md) | 53 | Transactions, durability, availability, queries, schema, backup, scale and speed |
| [olap](olap/STATUS.md) | 42 | Commits, queries, files, failures, scale, streams and speed |
| [cache](cache/STATUS.md) | 16 | Commands, memory, cluster and speed |
| [events](events/STATUS.md) | 20 | The log, delivery, cluster, tables and speed |
| [orm](orm/STATUS.md) | 15 | Python and TypeScript, always both |

The use cases name about two thirds of the records. The others are what has to hold underneath, such as
[one primary at a time](cache/STATUS.md).

## Words the records use

- **Kill**: SIGKILL of every Nabedra process on a machine.
- **Power cut**: a kill in which everything the disk hadn't confirmed may be lost, in part or in full.
- **Three machines**: three containers, each with its own disk, network and limits, so that one can be killed, frozen or cut off.
- **Seed**: a number that makes a simulated run repeatable. The evidence names it.
- **The money workload**: 1,000 accounts with 100,000 cents each, on at least 3 shards. 32 clients move a random amount between two random accounts and add a row to a ledger. Each client writes down its requests and answers outside the database.
- **The books balance**: the total is unchanged. Every acknowledged transfer is in the ledger once. No refused one is there. An unknown one is there whole or not at all.
- **History checker**: the program in [server/check](../../../server/check/README.md) that reads everything the clients saw and says whether some order of the operations explains it.
- **Pair**: one run of Nabedra and one of the other system, one after the other, with the same data, durability, CPU and memory. The other system is its newest stable version, and the evidence names it.
- **Product time**: a day of product time can pass faster, with a clock the check controls.
- **Negative control**: a version broken on purpose. The check must fail on it, or it proves nothing.

## Older guarantees

The [registers](../guarantees/README.md) keep their rows, such as `OLTP-G04`, and their seeded checks. A record is the same promise as a user sees it on a running server. The notes name the rows each record covers. The record decides whether 1.0 is ready.

## What to do first

This is a recommendation, not a decision.

1. Merge or redo the fixes that wait in pull requests [#175](https://github.com/nabedra/database/pull/175), [#176](https://github.com/nabedra/database/pull/176), [#178](https://github.com/nabedra/database/pull/178), [#180](https://github.com/nabedra/database/pull/180), [#181](https://github.com/nabedra/database/pull/181), [#184](https://github.com/nabedra/database/pull/184) and [#185](https://github.com/nabedra/database/pull/185), open since November. Several are about losing acknowledged writes: OLTP-004, 005, 010, 011, 014, 015, 020, CACHE-008, EVT-009 and EVT-011.
2. Transactions (OLTP-001, 002, 006, 007, 008) and exact decimals and dates (OLTP-026, OLAP-013). Most of the bank's use cases wait for them.
3. Permissions, audit and encryption on disk (SRV-007, 008, 011, 012), and restoring to a moment (OLTP-038).
4. Joins, expressions and files in OLAP (OLAP-008, 009, 016, 017).

## Chosen while writing

The owner hasn't confirmed these one by one.

- The version is called 1.0.0. Nothing here changes the rule that formats may break before it. SRV-027, SRV-028 and the updates of EVT-013 start the day 1.0 is published.
- There is no SQL. The ORMs are the interface, so records compare results with SQL databases but never ask for SQL text.
- Strict order is the only isolation level (OLTP-002). It is the safest, and leaves nobody a level to choose.
- Transactions cover "change it only if", so there is no separate call for that. A change by condition (OLTP-030) covers the simple cases.
- Plain traffic beyond the machine itself is refused unless a setting allows it (SRV-006). Today it is allowed.
- Speed is measured against another system on the same laptop, not in fixed times, wherever a fair pair exists. 1.5 times PostgreSQL is a limit to pass, not the goal.
- Three candidates to leave out if 1.0 should come sooner: references and checks (OLTP-034), time travel (OLAP-005) and following the changes of a table (EVT-015).

## Not covered

- A second region that takes over. A backup in another region is covered by OLTP-038.
- Vector search. The work on it is stopped, on a branch.
- Running inside my app's process, as SQLite does. OLTP-053 asks for one small program next to it.
- My own functions in Python inside a query, as PySpark has.
- Certificates such as SOC 2 or PCI DSS. They audit a company and not only a program.
- The hosted service, its prices and its website.
