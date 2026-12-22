# OLTP records for 1.0

The engine for many small reads and writes. The references are PostgreSQL and SQLite for behaviour, PostgreSQL for speed on one machine and ScyllaDB for speed on three.

53 records: [transactions](rubrics/transactions.csv), [durability](rubrics/durability.csv), [availability](rubrics/availability.csv), [queries](rubrics/queries.csv), [schema](rubrics/schema.csv), [backup](rubrics/backup.csv), [scale](rubrics/scale.csv), [performance](rubrics/performance.csv). No check has run on any of them. The note says what is known today and which older guarantee the record covers.

| ID | Name | Kind | Status | Note |
| --- | --- | --- | --- | --- |
| OLTP-001 | A transaction across tables happens whole or not at all | invariant | PENDING | Not built. Today a call can change many rows of one table at once, but there is no transaction over several calls. |
| OLTP-002 | Transactions behave as if they ran one at a time | invariant | PENDING | Single calls are checked by seeded runs today. Transactions are not built. Covers OLTP-G02. |
| OLTP-003 | A batch is applied whole or refused whole | invariant | PENDING | Covers OLTP-G05. |
| OLTP-004 | Each write happens once, and a retry gets the first answer | invariant | PENDING | Open bug: a repeated no-op or refused insert is computed again (`2026-11-24-oltp-sim-retry-recomputes-no-op`). Covers OLTP-G03. |
| OLTP-005 | "Not applied" is always true, and "unknown" can be resolved | invariant | PENDING | Open bug: a repeated write that had been committed can be answered `not_applied` (`2026-11-24-oltp-sim-retry-not-applied-after-commit`). Covers OLTP-G04. |
| OLTP-006 | Conflicts and deadlocks sort themselves out | liveness | PENDING | Not built. |
| OLTP-007 | An abandoned transaction lets go | liveness | PENDING | Not built. |
| OLTP-008 | A long read sees one moment and blocks nobody | invariant | PENDING | Not seen over several tables. One query sees one moment today. |
| OLTP-009 | An acknowledged write survives a crash | invariant | PENDING | Seen only on the storage engine before `nabedra-kv` and in simulation. Covers part of OLTP-G01 and LSM-G01. |
| OLTP-010 | An acknowledged write survives a power cut | invariant | PENDING | Open bug: the group commit of the storage engine can lose acknowledged writes on a power cut (`2026-11-26-design-lsm-plan-sync-order`). The fixes wait in open pull requests. Covers OLTP-G01, LSM-G01 and LSM-G02. |
| OLTP-011 | Nothing I store can confuse a recovery | invariant | PENDING | Open bug (`2026-11-26-design-lsm-forged-evidence`). The fix waits in an open pull request. |
| OLTP-012 | Damaged data is never returned as good | invariant | PENDING | No check has run on the whole server. Covers part of LSM-G03. |
| OLTP-013 | A damaged or missing copy is made good again | liveness | PENDING | No check has run on the whole server. |
| OLTP-014 | A failed disk write is never reported as done | invariant | PENDING | Open bug: a worker that reopened after a failed sync is refused after the next power loss (`2026-11-25-oltp-sim-journal-damaged-after-eio`). |
| OLTP-015 | All machines go off at once and everything comes back | liveness | PENDING | Open bug: a table stays unreadable after a full stop that interrupted a split (`2026-11-25-oltp-sim-split-full-stop-unreadable`). Covers part of OLTP-G01 and OLTP-G07. |
| OLTP-016 | Losing one of three machines stops writes for seconds | liveness | PENDING | Seen once in local containers on 0.1: a zone was stopped for 22 s, the first new write took 5.5 s and no acknowledged write was lost. Covers OLTP-G10. |
| OLTP-017 | The side that is cut off never accepts or misleads | invariant | PENDING | Not checked on this version. Covers part of OLTP-G02 and OLTP-G06. |
| OLTP-018 | One slow or frozen machine doesn't slow the rest | liveness | PENDING | Not checked on this version. Open bug: `2026-11-24-oltp-sim-paused-owner-cold-route`. Covers part of OLTP-G10. |
| OLTP-019 | I replace a dead machine with a new one | use-case | PENDING | Open bugs: `2026-11-25-oltp-sim-prepared-restart-blocks-replacement` and `2026-11-25-oltp-sim-replacement-restart-refused`. Covers OLTP-G08. |
| OLTP-020 | A machine that lost its disk is not trusted as before | invariant | PENDING | Open bug (`2026-11-25-oltp-sim-emptied-volume-votes`). |
| OLTP-021 | Restarting the machines one by one goes unnoticed | liveness | PENDING | Open bug: 57 to 80 s without a completed request (`2026-11-25-oltp-sim-rolling-restart-no-progress`). |
| OLTP-022 | A crash during maintenance never leaves it stuck | liveness | PENDING | Open bugs on index builds, splits and membership, such as `2026-11-25-oltp-sim-index-build-stuck` and `2026-11-25-oltp-sim-removal-owner-lost`. Covers part of OLTP-G07 and OLTP-G09. |
| OLTP-023 | One machine becomes three without reloading the data | use-case | PENDING | Not built. One machine and three are different deployments today. |
| OLTP-024 | The same query gives the same answer as PostgreSQL and SQLite | invariant | PENDING | No run against PostgreSQL or SQLite. |
| OLTP-025 | A value comes back exactly as I stored it | invariant | PENDING | OLTP has no columns that allow null today. Four types: text, integer, float and boolean. |
| OLTP-026 | I can store money, dates and files as what they are | use-case | PENDING | Not built. |
| OLTP-027 | I can read a result of any size, page by page | use-case | PENDING | Not built. A result is limited to 10,000 rows and 8 MiB. |
| OLTP-028 | I can count, sum and join without copying data elsewhere | use-case | PENDING | Not built on OLTP. |
| OLTP-029 | A query uses the right index, and I can see it | use-case | PENDING | Partly built: indexes exist inside the engine, and the ORM can't create them. |
| OLTP-030 | I can change or delete rows by a condition | use-case | PENDING | Not built. Rows are changed by key. |
| OLTP-031 | I add and remove columns while people use the table | use-case | PENDING | Not built on OLTP. |
| OLTP-032 | I add and remove an index while people write | use-case | PENDING | Not built for users. Open bugs on interrupted builds: `2026-11-25-oltp-sim-index-build-stuck` and `2026-11-25-oltp-sim-interrupted-index-declaration`. |
| OLTP-033 | A value declared unique is never there twice | invariant | PENDING | Not built. Only the primary key is unique. |
| OLTP-034 | Rows that break my rules never get in | invariant | PENDING | Not built. A candidate the owner may leave out. |
| OLTP-035 | The database can number and date my rows | use-case | PENDING | Not built. The app makes its keys. |
| OLTP-036 | A dropped table is gone, and its name starts clean | invariant | PENDING | Covers part of OLTP-G06. |
| OLTP-037 | A backup taken while it runs restores exactly | use-case | PENDING | Partly built: with one machine the server must be stopped, and only transport to S3 was checked for real. Covers OLTP-G11. |
| OLTP-038 | I can go back to just before the mistake | use-case | PENDING | Partly built: the code exists and refuses once the fast write path is in use, so only full backups remain. |
| OLTP-039 | A bad backup is refused before it harms | invariant | PENDING | No check has run on the whole server. |
| OLTP-040 | A restored copy can't be taken for the original | invariant | PENDING | No check has run on the whole server. |
| OLTP-041 | I can bring my data in and take it out | use-case | PENDING | Partly built: an archive from OLAP can be imported. No open format. |
| OLTP-042 | A table can outgrow memory and one machine's share | use-case | PENDING | No check has run at this size. |
| OLTP-043 | I add a machine and the load spreads | liveness | PENDING | Partly built. Not checked on this version. Covers part of OLTP-G08. |
| OLTP-044 | A burst on one key or one day's data keeps moving | liveness | PENDING | Open bug: `2026-11-24-oltp-sim-split-after-direct-commit`. |
| OLTP-045 | Thousands of app processes can connect | use-case | PENDING | No check has run. |
| OLTP-046 | Thousands of tables are as quick as ten | use-case | PENDING | No check has run. |
| OLTP-047 | Reading one row takes about as long as in PostgreSQL | use-case | PENDING | Last seen on 2026-11-22 with three machines and one client: 5.6 ms against 5.9 ms for ScyllaDB. No run against PostgreSQL. Covers part of OLTP-G13. |
| OLTP-048 | Writing one row safely takes about as long as in PostgreSQL | use-case | PENDING | Last seen on 2026-11-22 with three machines and one client: 17 ms against 6 to 9 ms for ScyllaDB. No run against PostgreSQL. Covers part of OLTP-G13. |
| OLTP-049 | A normal app's load stays quick at its peak | use-case | PENDING | Waits for transactions. Covers part of OLTP-G13. |
| OLTP-050 | Loading a million rows takes about a minute | use-case | PENDING | No check has run. |
| OLTP-051 | Its own housekeeping doesn't show | invariant | PENDING | No check has run. Covers part of OLTP-G13. |
| OLTP-052 | A big database restarts as fast as a small one | invariant | PENDING | No check has run at these sizes. |
| OLTP-053 | It fits on a small machine | use-case | PENDING | No check has run. |
