# Use cases

What I want from Nabedra Database. One sentence each.

🟢 seen working · 🟡 partly, or only on an older version, and the note says what is missing · ⚪ not built · no mark: built, not checked yet

The IDs link to the records that prove it. You don't need to open them. None of the [1.0 records](../testing/1.0.0/README.md) has been checked yet, so nothing is green.

## Solo developer or small startup

I want something as easy as SQLite that I won't have to replace when we grow.

- 🟡 I have a database running and my first row back in five minutes. *I have to compile the server first, and the TypeScript ORM isn't on npm.* [SRV-001], [ORM-009]
- It runs on one small machine next to my app, with no other service. [OLTP-053]
- 🟡 After a crash or a reboot it comes back by itself with everything I saved. *After a full stop I have to add `--cold-start` by hand.* [SRV-004], [OLTP-009]
- I use Python or TypeScript and nothing else. Both do the same. [ORM-001], [ORM-011]
- ⚪ I use it from async Python. [ORM-007]
- 🟡 My editor knows my tables and tells me about a wrong column before I run anything. *In Python the rows I read are plain dictionaries.* [ORM-008]
- ⚪ The database numbers and dates my rows. [OLTP-035]
- ⚪ I store money, dates, files and JSON as what they are. *There is text, integer, float and boolean.* [OLTP-026]
- ⚪ I add an index with one line in my model, and the query gets faster. *The ORM can't create indexes.* [OLTP-029]
- ⚪ I go from one machine to three without reloading my data. [OLTP-023]
- 🟡 I can take all my data out in a format other tools read. *There is one offline export, and only our own OLTP reads it.* [OLTP-041], [OLAP-018]

## Team with an app in production

I would use PostgreSQL today.

- 🟡 If one of three machines dies, my app keeps working and nothing I saved is lost. *Seen once on 0.1, with [a zone stopped](../testing/evidence/oltp/local-k8s/README.md).* [OLTP-016]
- 🟡 An acknowledged write survives a power cut. *The review of November found cases where it doesn't. The fixes wait in open pull requests.* [OLTP-010], [OLTP-011]
- ⚪ I change several rows of several tables in one transaction. [OLTP-001], [OLTP-002]
- ⚪ I declare a column unique, a reference between tables or a condition, and rows that break it never get in. [OLTP-033], [OLTP-034]
- ⚪ I add a column or an index to a large table while people use it. [OLTP-031], [OLTP-032]
- ⚪ I count, sum and join in one query. [OLTP-028]
- ⚪ I change every row that matches a condition in one call. [OLTP-030]
- ⚪ I go through millions of rows page by page. [OLTP-027]
- 🟡 I restart or update the machines one at a time and nobody notices. *Today that stops requests for about a minute.* [OLTP-021], [SRV-029]
- 🟡 It is about as quick as PostgreSQL on the same machine. *Never compared with PostgreSQL. With three machines [reads took as long as in ScyllaDB and writes about twice as long](../testing/evidence/oltp/direct-latency/hardening/README.md).* [OLTP-047], [OLTP-048], [OLTP-049]
- My tables can outgrow one machine and I never choose shards. [OLTP-042], [OLTP-043]

## Bank, or anyone who moves money

A wrong answer is worse than no answer.

- ⚪ Money moves between accounts in one step. The books balance at any moment, whatever fails. [OLTP-001], [OLTP-008]
- 🟡 If I lose the reply to a payment and send it again, it happens once and I get the first answer. *Two known cases give another answer.* [OLTP-004]
- 🟡 "Not applied" is always true, and I can find out what happened to an unknown one. *One known case is wrong.* [OLTP-005]
- 🟡 Many people work on the same accounts and the result is as if they had taken turns. *For single calls. There are no transactions.* [OLTP-002]
- A damaged disk gives an error or the right answer from another copy. Never a wrong number. [OLTP-012], [OLTP-013]
- 🟡 I can go back to any second of the last week, and lose at most a minute if everything burns down. *Only full backups work today.* [OLTP-037], [OLTP-038]
- ⚪ Each person and app has its own permissions, and I can take them away at once. [SRV-007], [SRV-008]
- ⚪ I can show who did what, and nobody can change that list. [SRV-011]
- 🟡 Everything is encrypted on the network and on the disk, with my key. *The network can be. The disk and the bucket aren't, only backups.* [SRV-006], [SRV-012]
- A restored copy never gets mixed up with the original, and a bad backup is refused. [OLTP-039], [OLTP-040]
- ⚪ I can prove that the program I installed is the one that was released. [SRV-015]

## Data and machine learning team

I would use PySpark, DuckDB or ClickHouse today.

- 🟡 I filter, group and total large tables and the answer is right. *Totals were exact in 1,000 data sets. Of 50,000 random questions, [337 showed a defect](../testing/1.0.0/olap/evidence/queries/OLAP-006.md).* [OLAP-006], [OLAP-007], [OLAP-026]
- I read a result of any size as a stream, complete or with an error. [OLAP-019]
- 🟡 A question over 100 million rows is as quick as in PySpark, and quicker with more machines. *Seen for [one join](../benchmarks/olap-050-profile/README.md) of a million rows.* [OLAP-035], [OLAP-037]
- 🟡 I can ask all 22 questions of TPC-H, the usual test. *[All right in both languages](../testing/1.0.0/olap/evidence/queries/OLAP-012.md), and quicker than PySpark on a GitHub runner. The laptop is still to do.* [OLAP-012]
- I join tables. [OLAP-009]
- I compute columns, rank rows inside groups, and count distinct values. [OLAP-008], [OLAP-010], [OLAP-011]
- I load and query the Parquet, CSV and JSON files in my bucket. [OLAP-017]
- 🟡 I write the result of a query to a table, as a job that can be repeated. *With 10 million rows, [jobs that group or merge don't finish](../testing/1.0.0/olap/evidence/data/OLAP-016.md).* [OLAP-016]
- 🟡 A chart answers in under 50 ms, with 32 people looking. *[About 130 ms on 0.3.0 with one person](../releases/v0.3.0.md), and [90 answers per second on 0.3.1](../benchmarks/olap-warm-reads.md) with 32.* [OLAP-034], [OLAP-036]
- 🟡 A query larger than memory finishes. *[Most do](../testing/1.0.0/olap/evidence/queries/OLAP-015.md), but some get the server killed.* [OLAP-015]
- 🟡 If a worker dies, my query is slower and still right. *Seen once on 0.4.* [OLAP-020]
- 🟡 I train a model straight from a table. Each process gets its own share and goes on after a crash. *[Seen with two processes](../testing/evidence/olap-streaming/README.md) before 0.3.* [OLAP-030], [OLAP-031], [OLAP-032]
- 🟡 I add a machine with one command, and take it out with another. *Not released. With [25 machines of 16 processors and 4 GiB](../testing/1.0.0/olap/evidence/cluster/OLAP-040.md) queries fail.* [OLAP-040]
- ⚪ I bring a PySpark job over in an hour, and it gets shorter. [ORM-015]
- 🟡 It asks for machines when it is busy and gives them back. *Never seen with a real provider.* [OLAP-028]
- 🟡 Storage costs follow my data. *Old files are never deleted.* [OLAP-025], [OLAP-039]
- ⚪ I query a table as it was last Tuesday. [OLAP-005]

## Backend developer who needs a cache

I would use Redis or Valkey today.

- 🟡 My Redis client works without changes. *[Seen](../testing/evidence/cache/README.md) with one client for each language, on an older build.* [CACHE-001], [CACHE-004]
- 🟡 It is as quick as Valkey. *[Close to it](../testing/evidence/cache/README.md) on an older build. The slowest requests vary a lot.* [CACHE-015]
- It never uses more memory than I gave it. [CACHE-005]
- 🟡 If a zone dies, a replica takes over in seconds and I lose at most the last second. *[Seen once](../testing/evidence/cache/local-k8s/README.md): 5.7 s. Retiring a primary that still runs can lose its last writes.* [CACHE-008], [CACHE-012]
- 🟡 I add and remove machines under load. *[Seen](../testing/evidence/cache/local-k8s/README.md) with a few keys, on the second try.* [CACHE-011]
- After a full stop it starts empty and never gives me old values. [CACHE-013]

## Developer who connects services with events

I would use Kafka or Redpanda today.

- An event I published is never lost, and the events of one key stay in order. [EVT-001], [EVT-002]
- Publishing again after a lost reply doesn't make a second event. [EVT-003]
- Several copies of my program share the work. If one dies, another goes on. [EVT-005], [EVT-006]
- 🟡 Events stay as long as I said. *A clock that jumps forward deletes them early.* [EVT-009]
- 🟡 I can read old events again from any moment. *Only from the oldest one.* [EVT-008]
- Each event becomes exactly one row of an OLAP table. [EVT-014]
- Publishing and receiving take milliseconds. [EVT-019], [EVT-020]
- ⚪ Every change of an OLTP table becomes an event. [EVT-015]

## Person on call

I keep it running, and I don't know its code.

- It tells me what is wrong, in words, and what to do. [SRV-002], [SRV-016]
- ⚪ I see requests, errors, times, memory, disk and backups in my usual dashboard. [SRV-017]
- One heavy user or a query without end doesn't stop the others. [SRV-020], [SRV-021]
- A wrong clock, a stolen password in a log or hostile input doesn't become my problem at night. [SRV-010], [SRV-013], [SRV-024]
- ⚪ I see what is running now and can stop it. [SRV-018]
- Too much work is refused, and it recovers by itself. [SRV-019]
- A full disk stops writes for a while and loses nothing. [SRV-022]
- I replace a dead machine with one command. [OLTP-019]
- 🟡 I change certificates and passwords while it runs. *Nothing says it works without a restart.* [SRV-009]
- ⚪ I update to any newer 1.x and can go back. *Starts with 1.0. Until then a release may ask for a new, empty database.* [SRV-027], [SRV-028]

[CACHE-001]: ../testing/1.0.0/cache/STATUS.md
[CACHE-004]: ../testing/1.0.0/cache/STATUS.md
[CACHE-005]: ../testing/1.0.0/cache/STATUS.md
[CACHE-008]: ../testing/1.0.0/cache/STATUS.md
[CACHE-011]: ../testing/1.0.0/cache/STATUS.md
[CACHE-012]: ../testing/1.0.0/cache/STATUS.md
[CACHE-013]: ../testing/1.0.0/cache/STATUS.md
[CACHE-015]: ../testing/1.0.0/cache/STATUS.md
[EVT-001]: ../testing/1.0.0/events/STATUS.md
[EVT-002]: ../testing/1.0.0/events/STATUS.md
[EVT-003]: ../testing/1.0.0/events/STATUS.md
[EVT-005]: ../testing/1.0.0/events/STATUS.md
[EVT-006]: ../testing/1.0.0/events/STATUS.md
[EVT-008]: ../testing/1.0.0/events/STATUS.md
[EVT-009]: ../testing/1.0.0/events/STATUS.md
[EVT-014]: ../testing/1.0.0/events/STATUS.md
[EVT-015]: ../testing/1.0.0/events/STATUS.md
[EVT-019]: ../testing/1.0.0/events/STATUS.md
[EVT-020]: ../testing/1.0.0/events/STATUS.md
[OLAP-005]: ../testing/1.0.0/olap/STATUS.md
[OLAP-006]: ../testing/1.0.0/olap/STATUS.md
[OLAP-007]: ../testing/1.0.0/olap/STATUS.md
[OLAP-008]: ../testing/1.0.0/olap/STATUS.md
[OLAP-009]: ../testing/1.0.0/olap/STATUS.md
[OLAP-010]: ../testing/1.0.0/olap/STATUS.md
[OLAP-011]: ../testing/1.0.0/olap/STATUS.md
[OLAP-012]: ../testing/1.0.0/olap/STATUS.md
[OLAP-015]: ../testing/1.0.0/olap/STATUS.md
[OLAP-016]: ../testing/1.0.0/olap/STATUS.md
[OLAP-017]: ../testing/1.0.0/olap/STATUS.md
[OLAP-018]: ../testing/1.0.0/olap/STATUS.md
[OLAP-019]: ../testing/1.0.0/olap/STATUS.md
[OLAP-020]: ../testing/1.0.0/olap/STATUS.md
[OLAP-025]: ../testing/1.0.0/olap/STATUS.md
[OLAP-026]: ../testing/1.0.0/olap/STATUS.md
[OLAP-028]: ../testing/1.0.0/olap/STATUS.md
[OLAP-030]: ../testing/1.0.0/olap/STATUS.md
[OLAP-031]: ../testing/1.0.0/olap/STATUS.md
[OLAP-032]: ../testing/1.0.0/olap/STATUS.md
[OLAP-034]: ../testing/1.0.0/olap/STATUS.md
[OLAP-035]: ../testing/1.0.0/olap/STATUS.md
[OLAP-036]: ../testing/1.0.0/olap/STATUS.md
[OLAP-037]: ../testing/1.0.0/olap/STATUS.md
[OLAP-039]: ../testing/1.0.0/olap/STATUS.md
[OLAP-040]: ../testing/1.0.0/olap/STATUS.md
[OLTP-001]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-002]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-004]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-005]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-008]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-009]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-010]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-011]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-012]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-013]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-016]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-019]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-021]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-023]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-026]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-027]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-028]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-029]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-030]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-031]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-032]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-033]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-034]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-035]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-037]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-038]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-039]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-040]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-041]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-042]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-043]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-047]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-048]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-049]: ../testing/1.0.0/oltp/STATUS.md
[OLTP-053]: ../testing/1.0.0/oltp/STATUS.md
[ORM-001]: ../testing/1.0.0/orm/STATUS.md
[ORM-007]: ../testing/1.0.0/orm/STATUS.md
[ORM-008]: ../testing/1.0.0/orm/STATUS.md
[ORM-009]: ../testing/1.0.0/orm/STATUS.md
[ORM-011]: ../testing/1.0.0/orm/STATUS.md
[ORM-015]: ../testing/1.0.0/orm/STATUS.md
[SRV-001]: ../testing/1.0.0/server/STATUS.md
[SRV-002]: ../testing/1.0.0/server/STATUS.md
[SRV-004]: ../testing/1.0.0/server/STATUS.md
[SRV-006]: ../testing/1.0.0/server/STATUS.md
[SRV-007]: ../testing/1.0.0/server/STATUS.md
[SRV-008]: ../testing/1.0.0/server/STATUS.md
[SRV-009]: ../testing/1.0.0/server/STATUS.md
[SRV-010]: ../testing/1.0.0/server/STATUS.md
[SRV-011]: ../testing/1.0.0/server/STATUS.md
[SRV-012]: ../testing/1.0.0/server/STATUS.md
[SRV-013]: ../testing/1.0.0/server/STATUS.md
[SRV-015]: ../testing/1.0.0/server/STATUS.md
[SRV-016]: ../testing/1.0.0/server/STATUS.md
[SRV-017]: ../testing/1.0.0/server/STATUS.md
[SRV-018]: ../testing/1.0.0/server/STATUS.md
[SRV-019]: ../testing/1.0.0/server/STATUS.md
[SRV-020]: ../testing/1.0.0/server/STATUS.md
[SRV-021]: ../testing/1.0.0/server/STATUS.md
[SRV-022]: ../testing/1.0.0/server/STATUS.md
[SRV-024]: ../testing/1.0.0/server/STATUS.md
[SRV-027]: ../testing/1.0.0/server/STATUS.md
[SRV-028]: ../testing/1.0.0/server/STATUS.md
[SRV-029]: ../testing/1.0.0/server/STATUS.md
