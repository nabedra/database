# Nabedra Database Python ORM

Nabedra Database's synchronous Python client creates tables, reads and writes rows, and
builds queries for a separately running Nabedra Database server. It requires Python
3.11+ and has no runtime dependencies beyond the standard library. The client
does not start the server or need AWS credentials; the server owns S3 access.

For shared compute, point this client at your application's endpoint. The
[framework-independent gateway](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md#host-an-application-endpoint)
lets that endpoint authorize and forward the existing operation with storage
credentials supplied by server middleware.

## Install and connect

Install from PyPI with Python 3.11+:

```sh
python3.11 -m pip install 'nabedra[database]==0.5.1'
export NABEDRA_TOKEN='<same-token-configured-on-your-server>'
```

The distribution is named `nabedra`; Python imports also use `nabedra`.
The `database` extra adds no dependencies because the ORM uses the standard
library. `pip install nabedra` includes the same ORM and CLI. Optional
`nabedra[gateway]` and `nabedra[aws]` installs add HTTPX and Boto3 respectively;
use `nabedra[database,gateway,aws]` when you need both integrations.

The Python package does not bundle the Rust server. To run a server locally,
install the published crate separately with Cargo:

```sh
cargo install nabedra-database --version 0.5.1 --locked
nabedra-db --version
```

The CLI requires a `nabedra-db` binary with the same major and minor version.
Use the [fixed database setup](#command-line) to start the installed server,
or connect the ORM to a running server.

For development, run `python3.11 -m pip install -e ./orm/python` from the repository
root instead of installing from PyPI.

Replace the token placeholder in your environment. The example below assumes
the server is already listening at `http://127.0.0.1:8000`. Use its actual base
URL if different. Start with an unused table name; creating an existing name
raises `ConflictError`.

```python
from nabedra import Database, col

db = Database(url="http://127.0.0.1:8000", mode="olap")
users = db.create_table(
    "guide_users", {"id": str, "age": int, "active": bool}, key="id"
)
users.insert({"id": "alice", "age": 24, "active": True})
inserted = users.insert_many(
    {"id": name, "age": age, "active": True}
    for name, age in [("bob", 17), ("carol", 30)]
)  # 2
alice = users.get("alice")  # complete row, or None if missing
updated = users.update("alice", {"age": 25})  # True
users.upsert({"id": "carol", "age": 31, "active": False})

adults = users.where(
    (col("age") >= 18) & ((col("active") == True) | ~(col("id") == "carol"))
)
query = adults.select("id", "age").order_by("age", desc=True).limit(100)
rows = query.collect()  # [{"id": "alice", "age": 25}]
count = query.count()  # 1, including the limit
plan = query.explain()  # textual plan from metadata, without a row scan

same_table = db.table("guide_users")  # discover by name, retaining its ID
tables = db.tables()  # handles sorted by name
deleted = users.delete("bob")  # True; a second delete returns False
```

`Database(url, token=None, *, mode="oltp", timeout=30.0, ca_file=None, database=None, read_retries=0)` validates configuration
without sending a request. Supply an absolute HTTP or HTTPS base URL without
embedded credentials, query or fragment. The client appends `/v1/operations` to
its base path. If omitted, `token` comes from `NABEDRA_TOKEN`. Construction is
allowed without a token, but an operation raises `AuthenticationError` locally
until credentials are supplied through a new client. An explicit token must be
a nonempty string of letters, digits and `._~+/-`, with optional `=` padding
at the end. A supervised data token must have 43 to 4,096 characters.

`mode` accepts `"olap"` and `"oltp"` and defaults to `"oltp"`. The read-only
`db.mode` property records this workload preference. The endpoint and its
server build determine the engine. `DB` remains a convenience alias for
`Database` within `nabedra`.
An optional `database` selector accompanies operations and receipt polling.
The application gateway treats it as untrusted input and authorizes access;
the selector itself grants no storage permissions.

`read_retries` (0 to 10, default 0) lets the client send a failed read again.
It covers table discovery, including each membership page, `get`, and a
query's `collect`, `count` and `explain`. It
retries them only after `TransportError`, `OverloadedError` or `StorageError`.
Each retry is a new request with a new request ID, after a random backoff that
doubles up to 2 seconds. The client starts each attempt within the shared
`timeout` budget and gives it the remaining time as a socket timeout.
A response that keeps arriving can finish after the budget. The client
sends each write once. `submit()`, `receipt()`, `poll()` and `wait()` make their
own exchanges without these retries, and streams keep their own retries,
which resend the same stream request. With the default of 0, every failure
reaches your code.

HTTPS verifies certificates and hostnames using the system trust roots. For a
private CA, supply an additional PEM CA file:

```python
import os
from nabedra import Database

db = Database(
    url="https://nabedra.example.com",
    token=os.environ["NABEDRA_TOKEN"],
    mode="olap",
    timeout=10.0,
    ca_file="/path/to/nabedra-ca.pem",
)
```

`ca_file` adds trust roots and does not disable verification. It defaults to
`None`. `timeout` accepts a positive finite `int` or `float`, excluding `bool`,
and defaults to 30 seconds. It bounds each blocking socket wait. A slowly
arriving response can exceed that time and accepted work can continue after
the caller stops waiting. The client follows no redirects.

## Command line

The installed console command groups database administration under `database`:

```sh
nabedra database init --help
nabedra database serve --config nabedra-database.json
nabedra database doctor --config nabedra-database.json
nabedra database cluster --help
nabedra --version
```

`python -m nabedra database <command>` uses the same command parser.

For a new fixed database, run `init` once with an empty S3 prefix.

```sh
nabedra database init --mode fixed --storage s3://your-bucket/nabedra/ \
  --region eu-west-1 --output nabedra-database.json --non-interactive
nabedra database serve --config nabedra-database.json
```

Keep `nabedra-database.json` and the protected `nabedra-database.auth.json`.
`init` gives each worker four threads, a 3 GiB memory budget and a 1 GiB task
ceiling; use a host with at least 4 GiB of RAM.
Set `NABEDRA_TOKEN` to the auth file's `data_token` for client requests.
After every process from the previous run has stopped, restart with
`nabedra database serve --config nabedra-database.json --cold-start`.
See the [CLI guide](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md)
for S3 setup and supervised restarts.

The CLI uses `Nabedra` as the persisted cluster identifier for new clusters.
To attach to a cluster created by the earlier CLI, preserve its existing name
with `nabedra database serve --config nabedra-database.json --cluster-name MeshDB`.
Use `--cluster-name` for any other existing identifier too. Names must match
`[A-Za-z_][A-Za-z0-9_]{0,63}`. This flag selects the expected durable identity;
it does not rename or migrate stored cluster records. Keep the existing cluster
ID, credentials, storage and compatible configuration when attaching.

Kubernetes provider upgrades retain infrastructure ownership. New launches use
`nabedra.io/*` labels and `nabedra-<launch>` resource names. The provider also
reads existing `meshdb.io/*` labels, lifecycle annotations and
`meshdb-<launch>` resource names so running workers remain in inventory.
Retries reconcile the original launch, and deletion still requires its recorded
Pod UID. Mixed identity namespaces and duplicate launch identities fail rather
than report an empty inventory. Keep retained Secrets until the original workers
have completed their lifecycle.

## Tables and rows

Table and column names must match `[A-Za-z_][A-Za-z0-9_]{0,63}`. A schema has
1 to 128 columns and accepts exactly these Python types:

| Python type | Stored type | Accepted values |
| --- | --- | --- |
| `str` | UTF-8 string | Exact `str` values |
| `int` | Signed int64 | Integers from `-(2**63)` through `2**63 - 1` |
| `float` | Float64 | Finite floats; no NaN or infinity |
| `bool` | Boolean | Exact `True` or `False` |

Values must have the exact declared type. A boolean is not an integer here,
an integer does not fill a float column, and subclasses are not accepted.
Columns are required by default. On OLAP tables, pass `nullable_columns` at
creation to declare nullable non-key columns. Inserts and upserts may omit those
fields or supply `None`. In an update, omitting a field leaves it alone, and
passing `None` clears a nullable field. The primary key must name a unique,
nonnullable `str` or `int` column. Only `format="parquet"` is supported.

Obtain `Table` handles through `Database`, rather than constructing them directly.
Each handle has immutable `id`, `name`, `key` and `format` metadata and retains
its original schema. Input mappings are copied, and each access to
`table.schema` returns a fresh dictionary. `table.nullable_columns` is an
immutable set. `table.column_ids` returns a copy of the server's stable
column IDs, or an empty dictionary for a legacy descriptor. Row and query
operations use the table ID.

A dataclass schema derives its columns and nullability from field annotations.
A table bound to a model accepts model instances and dictionary rows in
`insert`, `insert_many`, and `upsert`. Reads return dictionaries. The
`table.columns` namespace supplies bound columns for filters, projections,
grouping, ordering, and aggregates. For a full example and optional mypy setup,
see [Dataclass rows and table columns](../README.md#dataclass-rows-and-table-columns).

| Method | Result and behavior |
| --- | --- |
| `db.create_table(name, schema, key, *, format="parquet", nullable_columns=())` | Create a `Table` from a mapping or a dataclass type. An existing name raises `ConflictError`. |
| `db.table(name, *, model=None)` | Discover a `Table` by name and optionally bind a matching dataclass type. A missing name raises `NotFoundError`. |
| `db.table_memberships(*, page_size=100)` | Incremental OLAP iterator of `TableMembership` values with `name` and `table_id`. |
| `db.table_by_id(table_id, *, model=None)` | Discover the exact OLAP table generation and optionally bind a matching dataclass type. A dropped generation raises `NotFoundError`. |
| `db.tables()` | `list[Table]` sorted by name; `[]` if none exist. |
| `table.insert(row)` | `None`; an existing key raises `ConflictError`. |
| `table.insert_many(rows)` | Inserted `int` count from one atomic request. |
| `table.get(key)` | Complete row dictionary, or `None` for a missing row. |
| `table.update(key, values)` | `bool` indicating whether the row exists; accepts partial values, including `{}`, but forbids the key field even if unchanged. |
| `table.upsert(row)` | `None`; inserts a new row or replaces the entire existing row. |
| `table.delete(key)` | `True` if deleted, `False` for a missing row. |
| `table.query()` | New unfiltered `Query`, without network I/O. |
| `table.where(expr=None, **filters)` | New filtered `Query`, without network I/O. |
| `table.add_column(column, column_type)` | Add a nullable OLAP column and return a new `Table`. |
| `table.drop_column(column)` | Drop a non-key OLAP column and return a new `Table`. |
| `table.drop()` | `None`; removes the table from the server catalog. |

```python
sales = db.create_table("sales", {"id": str, "region": str}, "id", nullable_columns=["region"])
sales.insert({"id": "s1"})
sales = sales.add_column("amount", float)
sales.update("s1", {"amount": 12.5})
sales.update("s1", {"amount": None})
missing_amount = sales.where(col("amount").is_null()).select("id").collect()
sales = sales.drop_column("amount")
```

`insert_many` accepts an iterable, including a generator. It consumes and
validates one bounded batch before sending anything, stopping if it exceeds
10,000 rows or an 8 MiB encoded request. It never splits a batch or sends a
validated prefix. The server applies the whole batch atomically; duplicate keys
within the batch or against existing rows reject the batch. An empty iterable
still sends one request to validate table existence, then returns `0`.

Missing tables raise `NotFoundError`, including through old handles after a
drop. Recreating the same name gives a new ID; existing handles and their queries
remain stale. Obtain a new handle with `db.table(name)`. Dropping a table does
not delete retained S3 snapshots.

On OLAP, `table_memberships()` reads names in ascending order from a snapshot
captured when iteration starts. Set `page_size` from 1 to 1,000 to bound the
number of entries per request. A cursor expires after 15 minutes of inactivity.
An expired cursor raises `NotFoundError` and ends the iterator. A new iterator
captures a fresh snapshot.

Membership stays fixed while you iterate. A name dropped and recreated during
the scan keeps its captured ID in the iterator. Use `table_by_id()` to resolve
that generation's current schema.

```python
from nabedra import NotFoundError

for member in db.table_memberships(page_size=200):
    try:
        table = db.table_by_id(member.table_id)
    except NotFoundError:
        continue  # This generation was dropped.
    print(member.name, table.schema)
```

`tables()` collects current descriptors by captured ID and skips dropped
generations. On servers that do not support membership pages, including OLTP,
it uses the existing descriptor-list endpoint.

## Queries and expressions

Build scalar comparisons with `col(name)` and `==`, `!=`, `>`, `>=`, `<` or
`<=`. Boolean columns support only `==` and `!=`. Comparisons must use a scalar
of the column's exact type; column-to-column comparisons and callbacks are
unsupported. Combine complete comparisons with `&`, `|` and `~`, and put
parentheses around each comparison. Python `and`, `or`, `not` and chained
comparisons raise `TypeError` when they attempt to convert an expression to a
boolean. Predicate nesting is limited to 32 levels, including levels introduced
by repeated `where` calls.

On OLAP tables, use `col(name).is_null()` and `col(name).is_not_null()` to
filter on missing or present values. These predicates compose with the same
logical operators. Reads and JSON row streams materialize missing nullable
fields as `None`. Arrow streams retain Arrow validity bitmaps.

Queries and expressions are immutable. Builders make no network requests and
return new queries, so a base query can be reused:

```python
base = users.where(active=True)
adults = base.where(col("age") >= 18)
youngest = adults.order_by("age").limit(5)
oldest = adults.order_by("age", desc=True).limit(5)
```

Repeated `where(expr=None, **filters)` calls combine the existing predicate,
the expression and keyword equalities with AND. `where()` with no arguments
returns an equivalent query. Repeated `select`, `group_by`, `aggregate`,
`order_by` and `limit` calls replace their respective settings.

| Query method | Result and behavior |
| --- | --- |
| `select(*columns)` | New query projecting nonempty, unique, existing columns. The key need not be selected. |
| `where(expr=None, **filters)` | New query with additional AND conditions. |
| `order_by(column, desc=False)` | New query ordering by one column; `desc` must be an exact `bool`. An unknown column raises `ValidationError` at the terminal call. |
| `limit(n)` | New query with a nonnegative exact `int` limit. `bool` is invalid. The server treats values above `2**64 - 1` as that maximum. |
| `collect()` | `list[Row]` containing exactly the selected columns, or all columns by default; `[]` for no matches. |
| `count()` | Exact Python `int` count of matching rows after the explicit limit. |
| `explain()` | Textual plan using metadata only; no data scan or timing measurements. |

`group_by` and `aggregate` are described in [Aggregates](#aggregates).

Each terminal call sends a fresh request. `collect` and `count` observe a fresh
committed snapshot each time; a query does not pin data across calls. The server
filters, orders, limits, then projects. Default ordering is primary-key ascending.
Explicit ordering always uses primary-key ascending to break ties, even for
descending order. `limit(0).collect()` returns `[]` and `limit(0).count()` returns
`0`. Projection does not change the count.

`collect()` may return at most 10,000 rows within an 8 MiB response. There is no
implicit limit or automatic truncation. An oversized result returns HTTP 413
`limit_exceeded`, which raises `LimitExceededError`. Use a smaller limit or
projection to reduce the result and a selective filter to reduce working
memory. The server still reads whole touched partitions. `count()` returns a
scalar and can count more than 10,000 matches. `collect()` has no cursor.
Use [OLAP query streaming](https://github.com/nabedra/database/blob/main/orm/python/docs/streaming.md)
on a direct server connection to read larger results in primary-key order.

## Errors and uncertain writes

All client errors below derive from `NabedraError`, exported by `nabedra`.

| Exception | Meaning |
| --- | --- |
| `ValidationError` | Invalid local input or server validation failure (code `validation_error`). |
| `AuthenticationError` | Credentials are missing locally or the server rejected authentication. |
| `NotFoundError` | Table does not exist, including a stale table ID. |
| `ConflictError` | Duplicate table/key or a server commit conflict. |
| `LimitExceededError` | Local input or a valid server error exceeds a limit. |
| `OverloadedError` | HTTP 429 `overloaded`. A submission rejected this way was not applied and can be retried with backoff. |
| `StorageError` | Server storage failed with outcome `not_applied`. Reads that repeatedly fail to fetch a partition settle with a storage error. |
| `TransportError` | A read did not complete: its response was lost, the server could not finish it (HTTP 503 with code `outcome_unknown`), or a receipt wait timed out. A read changes nothing, so retry it. |
| `ProtocolError` | Malformed or invalid read response, including an oversized response. |
| `UnknownOutcomeError` | A mutation may have committed despite an unknown server outcome or a lost/invalid response. Raised only for mutations. |
| `NabedraError` | Other valid server error, including HTTP 500 `internal_error`. |

Errors expose `code`, `request_id`, `status_code` and `outcome`. Local errors may
have no request ID or HTTP status. Server errors preserve their diagnostics.
`outcome` can be `"not_applied"` or `"unknown"`, while some local/read failures
have `None`. Only a mutation reports `"unknown"`: a read, a receipt poll or a
stream that the server could not finish raises `TransportError` with code
`outcome_unknown` and outcome `"not_applied"`, because reading changes nothing. A request UUID identifies one logical queued operation. While its record is
retained, repeat the same UUID and exact body to attach to it. A different body
conflicts. A read may run on a fresh snapshot after its record is retired.
Use `read_retries` to retry eligible reads with fresh request IDs.

After an uncertain write, keep the original UUID and exact body. A request can
still commit after its response disappears. A synchronous error may carry the
request ID alone. Use `submit()` for writes whose receipts you need and save
both IDs when it returns. Reconcile the original write before issuing a new
logical write.

## Queue receipts

Table and query methods wait for a result through the same worker queue as
the receipt interface. The wait can fail after acceptance. An acceptance
confirms the queue identity. A successful terminal receipt confirms commit
for a mutation. This example uses the `guide_users`
table from the first example and reads the bearer token from `NABEDRA_TOKEN`.

```python
from nabedra import Database

client = Database(url="http://127.0.0.1:8000", mode="olap")
table = client.table("guide_users")
receipt = client.submit("query.count", {
    "table_id": table.id,
    "query": {"select": None, "filter": None, "group_by": None, "aggregates": None,
              "order_by": None, "limit": None},
})
print(receipt.run_id, receipt.request_id, receipt.state)
terminal = receipt.wait(timeout=30)
assert terminal.state == "succeeded", terminal.error
print(terminal.result)

# Reconnect through another API using the same database credentials.
receipt = client.receipt(receipt.run_id, receipt.request_id)
```

`RequestReceipt` has `request_id`, `run_id`, `state`, `result`, `error`, and the
`terminal` property. `poll()` returns a fresh receipt. `wait()` starts polls
within its timeout budget and returns a terminal receipt when observed. A poll
uses the remaining time as a socket timeout. A response that keeps arriving
can finish later. Storage, overload and transport errors can end the wait
early. Accepted work continues independently. A `not_applied`
outcome on a polling error describes that observation only; it says nothing
about the original operation. To learn what happened to a mutation, poll or
wait again with the same run and request ID. A terminal receipt's `error` is
returned as the server reported it. To retry an uncertain submission, preserve the
original UUID and operation payload and pass `request_id=` to `submit()`.

Receipt states are `queued`, `running`, `committing`, `reconciling`, `succeeded`,
`failed`, and `abandoned`. Query results expire after the configured retention window. A later observation may return
`NotFoundError`. Durable mutation decisions remain reconcilable after result
expiration or a run change with the original identity and valid storage access.

Every ready worker holds complete request records in RAM. An API restart or an
individual worker failure can recover accepted work from another holder. A
joining worker copies the queue before readiness. Shutdown attempts to drain
accepted work. After every process stops, `--cold-start` fences the previous
run and starts an empty queue. An old mutation receipt can still reconcile
a durable success or failure, or report abandonment once the server can prove
there was no publication. A storage outage can make that check fail temporarily.
Losing the only worker loses its in-memory queue.

## Aggregates

Aggregates compute dashboard numbers on the server, such as revenue by country,
orders per status or the average basket, without collecting the rows. They run
on the OLAP engine only. An OLTP server rejects an aggregate query with
`ValidationError`.

This example uses an existing `orders` table with string columns `country`
and `status`, and a float column `amount`.

```python
from nabedra import Database, agg, col

db = Database(url="http://127.0.0.1:8000", mode="olap")
orders = db.table("orders")

top_markets = (
    orders.where(col("amount") > 0.0)
    .group_by("country", "status")
    .aggregate(
        revenue=agg.sum("amount"),
        orders=agg.count(),
        avg_amount=agg.avg("amount"),
    )
    .order_by("revenue", desc=True)
    .limit(20)
    .collect()
)
# [{"country": "ES", "status": "paid", "revenue": 1234.5, "orders": 10, "avg_amount": 123.45}, ...]

totals = orders.aggregate(orders=agg.count(), revenue=agg.sum("amount")).collect()[0]
```

Import `agg` from `nabedra`. Each keyword of `aggregate()` names one output
column. The functions build immutable `agg.Aggregate` values and make no
requests:

| Function | Column types | Result type | No matching rows, without `group_by` |
| --- | --- | --- | --- |
| `agg.count()` | none | `int` | `0` |
| `agg.count(column)` | any | `int` | `0` |
| `agg.sum(column)` | `int`, `float` | the column's type | `None` |
| `agg.avg(column)` | `int`, `float` | `float` | `None` |
| `agg.min(column)` | `int`, `float`, `str` | the column's type | `None` |
| `agg.max(column)` | `int`, `float`, `str` | the column's type | `None` |

An `int` sum is exact. If a group's sum leaves the signed 64-bit range, the
query fails with `LimitExceededError` ("sum exceeds int64"). An `int` average
divides the exact sum by the count of non-null values and rounds once. A
`float` sum or average that overflows to infinity fails with
`LimitExceededError`. `bool` columns can be grouped or passed to
`agg.count(column)`.

| Query method | Result and behavior |
| --- | --- |
| `group_by(*columns)` | New query grouping by 1 to 16 unique, existing columns of any type. It needs `aggregate()`. |
| `aggregate(**aggregates)` | New query with 1 to 64 named aggregates: per group with `group_by`, otherwise over all matching rows. |

`Table.group_by()` and `Table.aggregate()` start a query the same way
`Table.where()` does. Like the other builders, the two calls can come in any
order, and a repeated call replaces the previous setting.

- `where` filters rows before grouping. `limit` and `order_by` apply to groups.
- Each result row is a `dict` with the group columns first, then the
  aggregates, in the order you passed them.
- Without `group_by`, the result is one row before applying `limit`, even when
  no row matches. A nullable group key may be `None`. `agg.count()` counts
  rows and `agg.count(column)` counts non-null values. The other aggregates
  return `None` when they have no non-null inputs. The SDK also accepts zero sums
  returned by older OLAP servers.
- Without `order_by`, groups come in ascending order of the group columns, in
  `group_by` order. With `order_by`, ties break by that same ascending order,
  also when `desc=True`. Strings compare by Unicode code point, so `"Z"` sorts
  before `"a"` and `"é"` after `"z"`; `False` sorts before `True`.
- Rows with equal group values form one group. `-0.0` and `0.0` are one group,
  returned as `0.0`.
- A float sum or average is reproducible for the same data and partition
  layout. Another summation order can differ in the last bits.
- `count()` returns the number of groups after `limit`. `explain()` shows the
  aggregate step. `stream()` and `stream_snapshot()` raise `ValidationError` for
  an aggregate query; use `collect()`.

The collect limits apply to the aggregated result: at most 10,000 groups within
an 8 MiB response. A query with more groups fails with `LimitExceededError`;
add a smaller `limit` or group by fewer columns. The group table counts towards
the request's memory budget on the server.

The client checks the query before sending it. Misuse raises
`ValidationError` with code `validation_error` and a message that names the problem.

| Mistake | When it is raised |
| --- | --- |
| Unknown column, duplicate group column, more than 16 group columns | `group_by()` |
| No aggregate, more than 64, a value that isn't from `agg`, an invalid name | `aggregate()` |
| `sum` or `avg` of a `str` or `bool` column, `min` or `max` of a `bool` column | `aggregate()` |
| `group_by` without `aggregate`, `select` together with `aggregate` | `collect()`, `count()` or `explain()` |
| An aggregate name that is also a group column | `collect()`, `count()` or `explain()` |
| `order_by` naming a column that is neither a group column nor an aggregate name | `collect()`, `count()` or `explain()` |

Checks that involve two builders wait for the terminal call, because builders
can come in any order. The server repeats every check. It reports its own
validation failures with the code `validation_error`, which the client
raises as `ValidationError`.

Joins, `HAVING`, expressions inside aggregates, distinct counts and time
bucketing are not available. For a per-day chart, store the day in its own
column, such as `"2026-12-01"`, and group by it.

## Limits and scope

Requests and responses are capped at 8 MiB of encoded JSON, including envelopes.
Batches and collected results are capped at 10,000 rows and schemas at 128 columns. OLAP tables grow across shards, each with a 64 MiB decoded memory budget. A result must fit the receipt envelope on
both routes. Byte and memory limits can be reached before row limits. The server remains authoritative for
stored data and commit validation. OLAP sends `count()` and `agg.count()` results
as decimal strings. The query API decodes them to Python `int` values, including
counts above `2**64 - 1`. The receipt result for a low-level `submit()` call
keeps the decimal string.

The table/query methods remain synchronous; receipt submission and polling let
clients release their connections while work runs. Keyed operations route to one
primary-key-range partition, and changed mutations rewrite only affected files.
Queries scan partitions on persistent local OS worker threads and combine
results with global ordering, ascending-primary-key ties, limit, projection and
count semantics. Worker count is independent of partition count and can change
on restart. A fenced worker scheduler shares compute and memory across requests.
Mutation preparation writes immutable shard and index objects. A conditional update to the table head publishes the operation and its durable decision.

Each Parquet shard has a decoded memory budget of 64 MiB. The writer splits rows by primary-key range to fit the budget. A single row that exceeds it fails the mutation. Dropping a table retires its UUID. Cleanup reclaims that generation's data after its readers finish.

The API provides atomic batches, basic aggregates and direct OLAP row
and Arrow snapshot streaming. General transactions across calls, joins,
model decorators, relationships and indexes are unavailable.

See the [server guide](https://github.com/nabedra/database/blob/main/server/docs/reference.md#configuration)
for size syntax and worker configuration, and the
[execution and recovery plan](https://github.com/nabedra/database/blob/main/plans/resource-aware-scheduling.md)
for storage and worker requirements.
