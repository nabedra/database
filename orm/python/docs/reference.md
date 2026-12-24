# Nabedra Database Python ORM

Nabedra Database's Python client creates tables, reads and writes rows, and
builds queries for a separately running Nabedra Database server. Start with the
[README](../README.md), which shows it step by step. It requires Python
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
from nabedra import Column, Database, Model, column

class User(Model, table="guide_users", key="id"):
    id: Column[str]
    age: Column[int]
    active: Column[bool]
    note: Column[str | None] = column(default=None)

db = Database("http://127.0.0.1:8000", mode="olap")
users = db.create_table(User)
users.insert(User(id="alice", age=24, active=True))
users.insert_many(User(id=name, age=age, active=True) for name, age in [("bob", 17), ("carol", 30)])  # 2

alice = users.get("alice")  # a User, or None if missing
users.update("alice", {"age": 25})  # True
users.upsert(User(id="carol", age=31, active=False))

adults = users.where(User.age >= 18, User.active | (User.id == "carol")).order_by(User.age.desc())
rows = adults.collect()  # [User(id='carol', ...), User(id='alice', ...)]
count = adults.count()  # 2
plan = adults.explain()  # what the server will do, without reading rows

same_table = db.table(User)  # sends nothing until it is used
tables = db.tables()  # all of them, sorted by name
users.delete("bob")  # True; a second delete returns False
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
It covers table discovery, including each membership page, `get`, and what a
query asks for: rows, `count` and `explain`. It
retries them only after `TransportError`, `OverloadedError` or `StorageError`.
Each retry is a new request with a new request ID, after a random backoff that
doubles up to 2 seconds. The client starts them within `timeout` after the
first failure, and each may take as long as the server works on it. `submit()`, `receipt()`, `poll()` and `wait()` make their
own exchanges without these retries, and streams keep their own retries,
which resend the same stream request. With the default of 0, every failure
reaches your code.

A write is sent once, with two exceptions that are always done by the client:

- `save()` and `load()` are sent again with the same identity when the connection or a machine is lost. The
  server does them once, and a repeat waits for the work that still runs. The client goes on for
  `timeout` or 60 seconds, whichever is more, and then raises `UnknownOutcomeError`.
- A write is sent again when the server says that its machine stopped before anything was changed.
  If that lasts as long, it raises `StorageError` with the code `interrupted`.

### AsyncDatabase

`AsyncDatabase` takes the same arguments and has the same methods as `Database`. What waits for the
server is awaited, and `for` becomes `async for`:

| `Database` | `AsyncDatabase` |
| --- | --- |
| `orders = db.table(Order)` | The same, without `await`. `await db.table("orders")` asks the server |
| `orders.where(...)`, `select`, `join` and every other step | The same, without `await` |
| `orders.get("a")`, `insert`, `query.collect()`, `save`, `count` | `await orders.get("a")` and so on |
| `for row in query` | `async for row in query` |
| `for member in db.table_memberships()` | `async for member in db.table_memberships()` |
| `with query.stream(batch_rows=64) as batches` | `async with query.stream(batch_rows=64) as batches` |
| `receipt.wait()` | `await receipt.wait()` |

- Its requests share up to 24 connections in each event loop, and the others wait for their turn. One that
  waits longer than `timeout` raises `TransportError` with the outcome `"not_applied"`, because nothing was sent.
- Cancelling a task ends its request at once and closes its connection. When a write was already sent, the
  `__cause__` of the `CancelledError` is an `UnknownOutcomeError` with the `request_id`. Without it, nothing was
  sent. `asyncio.gather(return_exceptions=True)` makes a new error without the cause, so catch it in the task.
- It works with asyncio and with uvloop, and one object can be used in several event loops.
- `Cache` and the clients of Events don't have an asynchronous version yet.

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
and defaults to 30 seconds. It is how long the server may be silent. While it works on a
long query, `save()`, `load()` or `export()`, it says so every 5 seconds, so these take as long as they
need. Accepted work can continue after the caller stops waiting. The client follows no redirects.

## Command line

The installed console command groups database administration under `database`:

```sh
nabedra database init --help
nabedra database serve
nabedra database invite
nabedra database join 10.0.0.1:8000 --token-stdin
nabedra database machines
nabedra database leave
nabedra database doctor
nabedra database cluster --help
nabedra --version
```

`python -m nabedra database <command>` uses the same command parser.

For a new database, run `init` once with an empty S3 prefix.

```sh
nabedra database init --storage s3://your-bucket/nabedra
nabedra database serve
```

Keep `nabedra-database.json`, the protected `nabedra-database.auth.json` and
`nabedra-database.key`. Use a host with at least 4 GiB of RAM.
Set `NABEDRA_TOKEN` to the auth file's `data_token` for client requests.
After a stop, start it again with the same command. To add a machine, run
`nabedra database invite` and then the two lines that it prints on the new one.
See the [CLI guide](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md)
for S3 setup, more machines and restarts.

The CLI uses `Nabedra` as the persisted cluster identifier for new clusters.
To attach to a cluster created by the earlier CLI, preserve its existing name
with `nabedra database serve --cluster-name MeshDB`.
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

## Models and tables

A model is a class with one annotation for each column. `table=` is the name of
the table and `key=` its key, a `str` or `int` column. A model without them is the
shape of an answer. Table and column names are letters, digits and `_`, up to 64.

```python
from datetime import date, datetime
from decimal import Decimal
from nabedra import Column, Model, column

class Address(Model):
    city: Column[str]
    zip: Column[str | None]

class Order(Model, table="orders", key="id"):
    id: Column[str]
    country: Column[str]
    price: Column[Decimal] = column(digits=12, scale=2)
    quantity: Column[int]
    day: Column[date]
    paid_at: Column[datetime | None] = column(default=None)
    tags: Column[list[str]] = column(default=[])
    address: Column[Address | None] = column(default=None)

orders = db.table(Order)
```

| Annotation | Holds |
| --- | --- |
| `Column[str]` | Text |
| `Column[int]` | A whole number of 64 bits. `column(bits=32)`, `16` or `8` takes less room |
| `Column[float]` | A number of 64 bits, `nan` and `inf` included, or `column(bits=32)` |
| `Column[Decimal]` | An exact number. `column(digits=12, scale=2)` has 12 digits, 2 after the point. Without it, 18 and 4 |
| `Column[bool]` | `True` or `False` |
| `Column[date]`, `Column[datetime]` | A day, or a moment with its time zone, to the microsecond |
| `Column[bytes]` | Bytes |
| `Column[list[str]]` | A list of any of these |
| `Column[Address]` | A record: another model without `table=` |

`Column[str | None]` can be empty. `column(default=...)` is the value of a row
that doesn't give one. An OLTP table takes `str`, `int`, `float` and `bool`.

A value must have the type of its column. A `float` isn't accepted for a
`Decimal`, and a `datetime` needs `tzinfo`. The error names the column and the row.

A value in a query takes the type and the size of the column next to it:

- With a `column(bits=32)` float, `0.1` is a number of 32 bits too, so `where(Order.weight == 0.1)` finds the rows
  that were written as `0.1`. For the 64-bit `0.1` of PySpark, write `Order.weight.to_float() == 0.1`.
- With an int of 8, 16 or 32 bits, a result that doesn't fit in them is an error and never another number. When
  `Order.small * 100` has to be larger, write `Order.small.to_int() * 100`.

To compare a table with itself, `Other = Order.alias()` gives a second name:
`db.table(Order).join(db.table(Other), on=...)`.

| Method | Result |
| --- | --- |
| `db.create_table(Order)` | The new table. An existing name raises `ConflictError` |
| `db.table(Order)` | The table of a model. The first request compares the model with the table |
| `db.table("orders")` | The table by name, asking the server for its columns. Its rows are `Row`: `row.price` or `row["price"]` |
| `db.table_by_id(table_id)` | Exactly this table, also when its name is used again |
| `db.tables()` | All tables, sorted by name |
| `db.table_memberships(page_size=100)` | Names and ids of an OLAP database, a page at a time |
| `db.read(path, Order)` | A query over files in a bucket. See [Files](#files) |
| `table.insert(row, ...)` | Adds rows, all or none. An existing key raises `ConflictError` |
| `table.insert_many(rows)` | The same for up to 10,000 rows, and returns how many |
| `table.get(key)` | The row, or `None` |
| `table.update(key, {"price": ...})` | Changes these columns. `False` when there is no such row |
| `table.upsert(row)` | Adds the row, or replaces the one with its key |
| `table.delete(key)` | `False` when there is no such row |
| `table.load(path)` | Adds the rows of files. See [Files](#files) |
| `table.add_column(Order.note)` | Adds a column that the model already has. It must accept empty values, because the old rows have none |
| `table.drop_column("note")` | Deletes a column with its values |
| `table.drop()` | Deletes the table |
| `table.name` | Its name |
| `table.describe()` | What the server says about it: `id`, `name`, `key` and `columns`, a dict such as `{"price": "decimal(12,2)"}` |

`insert_many` takes any iterable, also a generator. It checks one batch before it
sends anything, and refuses more than 10,000 rows or 8 MiB. The server saves the
whole batch or nothing.

A model may name fewer columns than the table has, in any order. Others can add
columns while your program runs, and nothing changes for it. When they drop one
that the model has, or add it again with another type, the next question raises a
`ValidationError` that names the column and the model. When a table is
deleted and created again, a model finds the new one. A table from `db.table("name")` or
`table_by_id` stays with the old one and raises `NotFoundError`.

`table_memberships()` reads names in order from one moment, taken when iteration
starts. A cursor expires after 15 minutes without use and raises `NotFoundError`.
A name dropped and created again during the scan keeps the id it had, and
`table_by_id()` finds that exact one:

```python
from nabedra import NotFoundError

for member in db.table_memberships(page_size=200):
    try:
        found = db.table_by_id(member.table_id)
    except NotFoundError:
        continue  # It was dropped meanwhile.
    print(member.name, found.describe().columns)
```

## Queries

Each step returns a new query and sends nothing, so one query can start several
others. A step sees the columns that the step before it left: a `where` after a
`select` with totals looks at the totals.

| Step | Leaves |
| --- | --- |
| `where(condition, ...)` | The rows for which all are true |
| `select(Sales)` or `select(Order.country, total=...)` | These columns. With a total, the others are the groups |
| `with_columns(total=...)` | All columns and these. One with the name of another takes its place |
| `join(other, on=..., how="inner")` | The columns of both. `"semi"` and `"anti"` keep only this side |
| `order_by(Order.price.desc(), Order.id)` | Sorted. Empty values are last, or first with `desc(nulls_first=True)` |
| `limit(10, per=Order.country, skip=0)` | The first rows, or the first of each value of `per` |
| `distinct()` | Each different row once |
| `union(other)` | The rows of both, repeated ones too. Columns go by position |
| `explode(Order.tags)` | One row for each item of a list |

Combine conditions with `&`, `|` and `~`, with each comparison in parentheses:
`(Order.price > 10) | (Order.country == "ES")`. Python's `and`, `or`, `not`, `if` and `in`
raise an error that says what to write.

After a join, the columns of the side that can be missing can be empty.
`fill_null(0)` gives them a value.

### Rows

`collect()`, `for row in query` and `first()` give objects of the model of the last
`select`, or of the table. After `select(name=...)`, `with_columns`, a join or
`explode` they are `Row`, with `row.price` and `row["price"]`. `vars(row)` is a dict of
either.

A result comes in parts, all from the moment the query started. `collect()` puts
them in one list. `for` reads one part at a time, so memory doesn't grow. For batches
of one size, and for training, see
[streaming](https://github.com/nabedra/database/blob/main/orm/python/docs/streaming.md).

`to_pandas()`, `to_polars()` and `to_arrow()` import pandas, Polars or pyarrow when
you call them, and say what to install when it is missing.

### Save an answer

```python
report = orders.select(Order.country, revenue=Order.price.sum())
report.save("report")                                      # a new table
report.save("report", mode="replace")                      # its new content
report.save("report", mode="append", job="2026-12-22")     # add, once for this job
```

`mode="merge"` replaces the rows with the same key and adds the others. All of it
is one commit. A `job` that already finished changes nothing when it is repeated.

### Files

```python
raw = db.read("s3://raw/orders/*.csv", Order, bad_rows="skip")
orders.load("s3://raw/orders/*.csv")
rows = orders.export("s3://shared/orders-2026-12-22")
```

The name says if it is Parquet, CSV or JSON, or write `format="csv"`. Without a model
the server looks at the files for their columns. `bad_rows="stop"` is the default and
names the file and the line, `"skip"` leaves bad rows out, and `"keep"` gives them in the
column `bad_row`, as `s3://raw/orders/a.csv:12: 7,ten,ES`, with the others empty. `load`
remembers the files it loaded and leaves them out the next time. A file that changed counts
as a new one. It returns how many files, rows and bad rows there were.

A path can be a file, a folder or a pattern with `*`, `?`, `[a-c]`, `{a,b}` and `**`. CSV and
JSON files can be compressed with gzip or zstd.

`export` writes the table, as it is at that moment, to an empty folder as ordinary Parquet
files. pandas, DuckDB and Spark read the folder without anything else. The folder also has
the list of its files in the form of Delta Lake, in `_delta_log`. It is written last, so an
export without it was cut off: call `export` again and it is completed.

The server uses only the places that `NABEDRA_FILES` allows, for example
`NABEDRA_FILES=s3://raw,s3://shared/exports`, and with its own permissions in the bucket.

## Functions

Most are methods of a column. The names of PySpark and pandas give the name here.

| For | Write |
| --- | --- |
| Numbers | `+ - * / % // **`, `abs` `round` `floor` `ceil` `sign` `sqrt` `pow` `exp` `ln` `log10` `log2` `sin` `cos` `tan` `atan2` |
| Comparisons | `== != < <= > >=`, `between` `is_in` `is_null` `same_as` |
| Several columns | `when(condition, a).otherwise(b)`, `greatest(a, b)`, `least(a, b)`, `concat(a, "-", b)` |
| Empty values | `fill_null(0)`, `null_if(0)`, `optional()` |
| Text | `lower` `upper` `title` `trim` `trim_start` `trim_end` `length` `slice` `replace` `split` `contains` `starts_with` `ends_with` `find` `matches` `extract` `replace_matches` `pad_start` `pad_end` `repeat` `reverse` `sha256` |
| Dates | `trunc("month")` `trunc_time("hour")` `year` `quarter` `month` `week` `day` `weekday` `day_of_year` `hour` `minute` `second` `last_day` `add_days` `add_months` `add_seconds` `days_until` `months_until` `seconds_until` `in_zone` `format`, and `+ timedelta(days=7)` |
| Other types | `to_text` `to_int` `to_float` `to_decimal(12, 2)` `to_bool` `to_date` `to_timestamp`. `errors="null"` gives an empty value for one that can't be converted. `1d` isn't a number, and `12:30` without a day isn't a timestamp |
| Lists and records | `list_length` `list_contains` `list_get(0)` `field(Address.city)` |
| Totals | `count()`, and `sum` `avg` `min` `max` `count` `count_distinct` `percentile(0.5)` `stddev` `variance` `correlation` `any` `all` `min_by` `max_by` `to_list` |
| Other rows, with `over` | `rank()` `dense_rank()` `row_number()` `buckets(4)` `previous` `next` `first` `last`, and any total |

```python
from datetime import timedelta

with_history = orders.with_columns(
    before=Order.price.previous().over(Order.country, order_by=Order.day),
    week=Order.price.sum().over(Order.country, order_by=Order.day, last=timedelta(days=7)),
    share=Order.price / Order.price.sum().over(Order.country),
)
```

`over(per, order_by=..., last=...)` says which rows count: those with the same `per`,
up to this one when there is an order, and only the last days or rows with `last`.

- Sums of decimals and ints are exact. One that doesn't fit is an error.
- `/` of ints gives a float. `//` gives a whole number.
- `round(2)` of a decimal has 2 digits after the point, also in the totals and comparisons that come after it.
- Decimals are compared exactly, with every digit. PySpark first rounds them when both together need more than 38.
- A row that `where` takes away gives no error, such as a division by zero in a column of `with_columns` before it.
- `list_contains(x)` is empty when no item is `x` and one item is empty, because nobody knows.
- `to_text()` of bytes reads them as UTF-8, with `\ufffd` for what isn't text.
- A division by zero is an error. `a / b.null_if(0)` gives an empty value.
- `sum`, `avg`, `min` and `max` of no rows are empty, and counts are 0. Without a group, an
  answer in a model needs `.fill_null(0)` or `.optional()` on them.
- `count_distinct(error=0.01)` and `percentile(0.5, error=0.01)` are quicker and within 1%.
- Text sorts by its UTF-8 bytes, so `"Z"` is before `"a"`.

## Errors and uncertain writes

All client errors below derive from `NabedraError`, exported by `nabedra`.

| Exception | Meaning |
| --- | --- |
| `QueryError` | A mistake in a query or a model, found before anything is sent. A `ValidationError` with `filename` and `lineno`, the line that has it. |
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
still commit after its response disappears. The error of a call that waited may carry the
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

client = Database("http://127.0.0.1:8000", mode="olap")
table = client.table("guide_users").describe()
receipt = client.submit("query.count", {
    "plan": {"version": 2, "from": {"table": table.id, "columns": list(table.columns)}, "steps": []},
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

## Limits and scope

Requests and each part of a result are capped at 8 MiB of encoded JSON. A batch
of `insert_many` has up to 10,000 rows, and a table up to 128 columns. An answer
can have any number of rows, because it comes in parts. The server remains
authoritative for stored data and commit validation, and checks each query again.

The table and query methods of `Database` wait for their answer. Receipt submission and polling let
clients release their connections while work runs. Keyed operations route to one
primary-key-range partition, and mutations rewrite only affected files.
Queries scan partitions on persistent local OS worker threads. Worker count is
independent of partition count and can change on restart. A fenced worker
scheduler shares compute and memory across requests. Mutation preparation writes
immutable shard and index objects. A conditional update to the table head
publishes the operation and its durable decision.

Each Parquet shard has a decoded memory budget of 64 MiB. The writer splits rows by primary-key range to fit the budget. A single row that exceeds it fails the mutation. Dropping a table retires its UUID. Cleanup reclaims that generation's data after its readers finish.

General transactions across calls, relationships between models and secondary
indexes are unavailable.

See the [server guide](https://github.com/nabedra/database/blob/main/server/docs/reference.md#configuration)
for size syntax and worker configuration, and the
[execution and recovery plan](https://github.com/nabedra/database/blob/main/plans/resource-aware-scheduling.md)
for storage and worker requirements.
