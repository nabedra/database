# OLAP replaces PySpark

Status: the owner asked for it on 2026-12-22 and made the decisions listed below. The rest are choices made
while writing, which the owner can change.

I want to write my data jobs with the ORM instead of PySpark, enjoy it, and add a machine with one command
when they get slow.

**Finished when** the 22 TPC-H questions run through both ORMs on three machines (OLAP-012), somebody who
knows PySpark moves a job in an hour (ORM-015), and a machine joins with one command (OLAP-040).

## What the owner decided

- The ORM must be a pleasure to use. That comes before being familiar.
- As few dependencies as possible, ideally none new. So no DataFusion: we write the engine on the Arrow and
  Parquet crates the server already has. The ORMs have no dependency (SRV-030, ORM-009).
- Joining is as simple as in Nabedra Container Apps: a token, one command, SWIM.
- Accepted work is copied to three workers, not to all.
- Python functions inside a query come after 1.0. There is no SQL.

## 1. The ORM

This is a whole program:

```python
class Order(Model, table="orders", key="id"):
    id: Column[str]
    customer_id: Column[str]
    country: Column[str]
    price: Column[Decimal]
    quantity: Column[int]
    at: Column[date]


class Sales(Model):                                  # what one row of my answer has
    country = Order.country
    month = Order.at.trunc("month")
    revenue = (Order.price * Order.quantity).sum()
    buyers = Order.customer_id.count_distinct()


best = (db.table(Order)
    .where(Order.at >= date(2026, 1, 1))
    .select(Sales)
    .order_by(Sales.revenue.desc())
    .limit(10, per=Sales.month))                     # the ten best countries of each month

for sale in best:
    print(sale.country, sale.revenue)                # the editor knows that revenue is a Decimal

best.save("best_countries", mode="replace", job="2026-12-22")
```

```ts
const best = db.table(Order)
  .where(Order.at.ge("2026-01-01"))
  .select({ country: Order.country, month: Order.at.trunc("month"),
            revenue: Order.price.mul(Order.quantity).sum() })
  .orderBy(s => s.revenue.desc())
  .limit(10, { per: s => s.month })

for await (const sale of best) console.log(sale.country, sale.revenue)
```

What makes it pleasant, and why:

| Rule | Instead of |
| --- | --- |
| A model is a class with columns. The class of an answer is written the same way, and its columns are the calculation | A schema, a query and a result type that have to agree |
| One `select` for columns, calculations and totals. What isn't a total is a group | `groupBy`, `agg`, `withColumn`, `selectExpr` and repeating the groups |
| `Order.id` and `Customer.id` are different columns | "Reference 'id' is ambiguous" after a join |
| `limit(3, per=...)` | A window, a rank, a filter and dropping the rank |
| `.over()` for a total next to each row. Empty means the whole result | Subqueries, or joining a table with its own totals |
| A result that can be empty where my type says it can't is refused. `.optional()` or `.fill_null(0)` settles it | A null found in production after a left join |
| Mistakes are found while the query is built, on my line, with the correction | A Java stack trace after the cluster has started |
| `where(a, b)` means both | `(a) & (b)` with forgotten brackets |
| Typing `groupBy` or `withColumn` says what it is called here | Reading the documentation |
| `for row in query` works for any size | `collect()` and running out of memory |

**The interface is not on paper only.** [The sketch](assets/olap-orm/sketch.py) runs on DuckDB. With it,
[the 22 TPC-H questions](assets/olap-orm/tpch.py), one query each, gave the same rows as DuckDB's own SQL on
600,572 order lines. mypy in strict mode and pyright, without a plugin, accept them and report all 24
[wrong lines](assets/olap-orm/typing_cases.py). tsc finds the exact type of every result and rejects all 20
wrong lines of [the TypeScript version](assets/olap-orm/typing_cases.ts). The sketch fixes the names and
the types. It is not product code and doesn't check speed.

### The names

| | Python | TypeScript |
| --- | --- | --- |
| Tables | `Model`, `Column`, `column()` | `model()`, `shape()`, and `text() int() float() decimal() bool() date() timestamp() bytes() list() record()` |
| Start | `db.table(Order)`, `db.create_table(Order)`, `db.read("s3://raw/*.parquet", Order)` | the same |
| Steps | `where select with_columns join order_by limit distinct union explode` | `orderBy`, `withColumns` |
| Ask | `collect first count show explain to_arrow to_pandas to_polars`, `for row in query` | `for await`; no pandas or Polars |
| Keep | `save(name, mode, job)`, and `orders.load(path)` for new files only | the same |
| Functions | `count when rank dense_rank row_number buckets concat greatest least`; the others are methods of a column | the same |
| A column of this step without a model | `col.revenue` | the argument: `s => s.revenue` |

- `Model` replaces dataclass schemas, `Table.columns`, `agg` and the mypy plugin. `select` replaces
  `group_by` and `aggregate`. Nobody runs this in production, so the old names go.
- OLTP uses the same `Model`, and the same query steps as far as it can. Its indexes and unique columns will
  be options of `column()`.
- In TypeScript, what JavaScript can't hold exactly comes as text: decimals, dates and timestamps. Integers
  are `bigint`, as today.
- `AsyncDatabase` has the same names in Python (ORM-007).

## 2. The engine

Today a query turns each row into a map of names and values. The new engine keeps columns together, works on
8,192 rows at a time and never builds a row until the result leaves.

```text
ORM ──plan──► server: checks it, picks the files ──► workers: read, filter, join, total ──► result
              server/protocol                         server/columnar
```

- **[The plan](../orm/contract/olap/PLAN.md)** is what both ORMs send. It also holds the rules for empty
  values, overflow and rounding. [The functions](../orm/contract/olap/functions.json) are 119, each with its
  PySpark name.
- **`server/columnar`** is a new crate of our own, with the functions, totals, sorts, joins and ranks. It
  does no network or bucket access and starts no threads, so it can be checked alone against DuckDB. It uses
  `arrow-array`, `arrow-buffer`, `arrow-select`, `arrow-ipc` and `hashbrown`, all in `Cargo.lock` already.
- **Memory:** every operator asks before it grows. When the answer is no, it writes sorted or divided parts
  to temporary disk and goes on (OLAP-015).
- **Exact floats:** sums keep the exact value until the end, so one or ten workers give the same bytes
  (OLAP-007).
- **Reading less:** only the columns the plan needs, and only files and row groups whose minimum and maximum
  can match.
- The old path of rows, the join preview and its feature go when the new one answers everything they did.

### Workers exchange rows

One worker can't hold a large join or a million groups. So a query runs in stages:

1. Each worker reads its files, filters, and makes partial totals.
2. It divides the rows by key into as many parts as there are tasks in the next stage, and writes them to its
   own disk.
3. The workers of the next stage fetch their part from each of the others, and join or total it.

- A small table, up to 32 MB, goes whole to every worker instead.
- A key with far more rows than the others is split over several workers. Their totals meet once more.
- If a worker dies, only the tasks whose parts it held run again. A part has the number of its attempt, so
  the late one of a frozen worker is thrown away (OLAP-020).
- Parts are deleted when the query ends, and at the next start after a crash.

## 3. Machines

```sh
nabedra database init --storage s3://company/olap     # once
nabedra database serve                                # the first machine

nabedra database invite                               # prints the two lines for the new machine
nabedra database join 10.0.1.10:8000 --token-stdin    # on the new machine
nabedra database machines                             # who is here, and what they do
nabedra database leave                                # finishes its work, then goes
```

Every machine runs the same program and can take queries, work on them and invite others. No machine is
special.

**The bucket decides, SWIM advises.** SWIM means that machines ping each other and pass on who is alive. It
says who gets work. Which write wins, which files may go and who may join is decided by files in the bucket
that change only if nobody changed them before. So a wrong guess costs time, never an answer (OLAP-041).

| Part | How |
| --- | --- |
| Token | A random secret, the fingerprint of the inviting machine's key, and addresses. The bucket keeps only its hash. Once and 15 minutes, or `--reusable` until a date. `invite --revoke` ends it |
| Identity | Each machine makes its own Ed25519 key. `rustls` can use such keys without certificates, so there is no certificate authority and nothing new to install. The bucket holds the list of members with their public keys |
| Bucket access | The machine's own, such as a role. The token never carries it. Joining checks it and says what is missing |
| Settings | From the machine that invited. CPU and memory are measured |
| SWIM | The core of [Nabedra Container Apps](https://github.com/nabedra/container-apps/blob/main/daemon/src/swim/mod.rs), copied into `server/swim`: no input or output inside, 2,000 simulated machines, about 12.6 messages per machine and second whatever the size |
| Load | Not in SWIM. A worker says if it has room when it is offered work |
| Leading | No standing leader. The machine that gets a query runs it. Cleaning and asking for machines need a lease in the bucket, taken when there is work and not renewed when idle |

What reads the heartbeats as proof today has to change with them: removing a dead worker's pins, and the
proof that a worker has finished before its machine is stopped. A pin gets an end time that its query
extends while it runs. Cleaning waits for that time plus the clock margin, whatever SWIM says.

**Files have a home.** Each file belongs to the worker with the highest hash of file and worker, so all agree
without asking, and a new worker takes only its share. The home keeps the file on its local disk, up to a
limit. Files never change, so a copy is never old. A busy home passes the work to the second highest.

**Accepted work has three copies**: the machine that took it and two others. Reads have none, because the ORM
can ask again (OLAP-021, OLAP-042).

## 4. The work

Each package is one worktree, one branch and one PR. An implementer writes the code and a first journey that
shows it working. A tester who didn't write it checks the records.

| | Package | Owns | Needs | Records |
| --- | --- | --- | --- | --- |
| 1a | Columnar functions | `server/columnar/src/functions/` | – | 008, checked alone against PySpark |
| 1a | Columnar operators: total, join, sort, rank, distinct, spill | `server/columnar/src/operators/` | – | 006, 007, 009 to 011, 015, checked alone against DuckDB |
| 1b | Plan and types | `server/protocol/`, `server/src/storage/`, writing and reading Parquet with the new types | – | 013 |
| 1c | Python ORM | `orm/python/` | – | ORM-008, ORM-014 |
| 1d | TypeScript ORM | `orm/typescript/` | – | ORM-008, ORM-014 |
| 1e | Join and SWIM | `server/swim/`, `server/src/cluster/`, the CLI of both ORMs | – | 040 |
| 1f | The end of heartbeats and of the standing leader | `server/src/cluster/`, `server/src/node/runtime.rs` | 1e | 041 |
| 2a | Run a plan on one machine | `server/src/engine/`, `server/src/node/coordinator.rs`, `server/src/node/job.rs` | 1a, 1b | 006 to 012, 014, 015, 019 |
| 2b | Files in, results kept | `server/src/engine/files/`, `save` | 2a | 016, 017, 018 |
| 2c | Three copies, homes and disk cache | `server/src/request_queue/`, `server/src/node/queue_*`, `server/src/engine/partition_cache/` | 1f | 039, 042 |
| 3a | Exchange between workers | `server/src/node/exchange/`, stages in the planner | 2a, 2c | 009, 020, 035, 037 |
| 3b | Async Python, guides, coming from PySpark | `orm/python/`, `docs/` | 2a | ORM-007, ORM-010, ORM-015 |

- 1a, 1b, 1c and 1d don't wait for each other. They meet at [the plan](../orm/contract/olap/PLAN.md), the
  function list and `plan-vectors.json`, which 1c starts and 1d and 1b must pass.
- `main` always works. The two ORMs are one PR, as every change callers can see, and it is merged with 2a, the
  server that answers it. 1b adds the new plan next to the old one, and 2a removes the old one.
- The laptop builds at most three Rust packages at a time: about 15 GB of memory and 50 GB of disk are free.
- The release build and its size are checked after 2a, not at the end.

### Risks

| Risk | What we do |
| --- | --- |
| Our own operators are slower than PySpark | 1a times a filter, a group with 1,000,000 groups, a join and a sort against DuckDB before 2a starts. Slower than 3 times DuckDB is a defect of 1a |
| 119 functions in three places drift apart | One list, one file of vectors, and the server's answers compared with PySpark for each |
| Removing heartbeats breaks the clean-up that keeps files in use | OLAP-041 (3) in the simulator before 1f is merged |
| A long job outlives the lease of its pins | The end time moves while the query runs, and a query that lost it fails instead of reading |

## Not in this plan

Python functions inside a query, changing the plan while it runs from what the first stages saw, tables of
other formats such as Iceberg, and machine learning functions.
