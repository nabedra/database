# Build a task tracker with Nabedra OLAP

Build a small task tracker with the current implementation. You will start the
server, create a table through Python, write and query rows, and verify that the
data survives a server restart. Run shell commands from the repository root.

This tutorial uses the native standalone OLAP server and the synchronous
Python client. The server reads and writes immutable Parquet files in S3.
Keep AWS credentials on the server. Give your Python application the server
URL and a shared bearer token. For setup with saved cluster configuration, use
the [getting-started guide](README.md#get-started).

## 1 Install the client and build the server

You need Python 3.11 or newer, Rust 1.94.1 or newer with Cargo, and access to an
existing S3 general purpose bucket. The OLAP server uses object storage.

```sh
python3.11 -m venv orm/python/.venv
orm/python/.venv/bin/python -m pip install -e ./orm/python

export CARGO_BUILD_JOBS=2
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0
cargo build --locked --manifest-path server/Cargo.toml
```

The client uses only the Python standard library at runtime. Installing it does
not start a server.

## 2 Configure and start the server

Use two terminals. In terminal 1, configure an AWS profile or use environment
credentials or a role. Grant bucket-level `s3:ListBucket` and object-level
`s3:GetObject` and `s3:PutObject`, including conditional writes. See
[S3 permissions](docs/reference.md#s3-permissions).

Choose your bucket and region. The command generates a fresh prefix.

```sh
export AWS_PROFILE='<your-configured-profile>'
export AWS_REGION='us-east-1'
export NABEDRA_S3_BUCKET='<existing-bucket>'
export NABEDRA_S3_PREFIX="test-001-tutorial-$(orm/python/.venv/bin/python -c 'import uuid; print(uuid.uuid4().hex)')/"
```

Supply `NABEDRA_TOKEN` privately in both terminals. Use letters, digits and
`._~+/-`, with optional `=` padding at the end. Then start the
server in terminal 1:

```sh
: "${NABEDRA_TOKEN:?Set the shared bearer token in this terminal}"
server/target/debug/nabedra-db serve --workers 4 --partition_size '64 KB'
```

Keep this terminal open. The bucket and prefix identify the database. The
generated prefix gives this tutorial its own namespace; retain its value for
the restart step. Run one server process per bucket/prefix. This command starts
four persistent local OS worker threads and sets a 64,000-byte partition target.
`--partition-size` is an equivalent spelling. Units are mandatory and
case-insensitive: `B`, `KB`, `MB`, `KiB`, `MiB`. Whitespace is optional, and the
quantity must be a positive integer. `64kb`, `'64 Kb'` and `64KiB` are valid.
SI units use 1000 and IEC units use 1024. The default and hard maximum are
64 MiB, or 67,108,864 bytes; `64MiB` and `67108864B` are accepted. See the
[server guide](docs/reference.md#configuration) for worker dispatch details.

The server does not load the repository `.env` automatically. That file uses
`BUCKET_NAME`, while the server requires `NABEDRA_S3_BUCKET`. Do not source or
print the supplied credential file. See the [server configuration
guide](docs/reference.md#configuration) for other deployment settings.

In terminal 2, check that the server can answer requests and read its catalog:

```sh
curl --fail --silent --show-error -o /dev/null http://127.0.0.1:8000/health/live
curl --fail --silent --show-error -o /dev/null http://127.0.0.1:8000/health/ready
```

Both commands should finish successfully with no output. Readiness checks the
catalog; it does not scan table files or verify write permission.

## 3 Connect and create a table

In terminal 2, confirm that the same token is set and open Python:

```sh
: "${NABEDRA_TOKEN:?Set the same bearer token as the server}"
orm/python/.venv/bin/python
```

Paste the following Python blocks into this same session, in order:

```python
from nabedra import Column, Database, Model

class Task(Model, table="tutorial_tasks", key="id"):
    id: Column[str]
    title: Column[str]
    priority: Column[int]
    done: Column[bool]

db = Database("http://127.0.0.1:8000", mode="olap")
tasks = db.create_table(Task)
print(tasks.name)
print(tasks.describe().columns)
```

`Database(url=...)` validates the connection settings without contacting the server.
It reads `NABEDRA_TOKEN` when `token=` is omitted. The `mode` option records
a workload preference. The server at the URL determines the engine.
`create_table(...)` sends a request and returns the table. The fresh prefix of
step 2 has no table yet, so the name is free.

Each annotation is a column. `Column[str | None]` would accept empty values. The key
must be a unique `str` or `int` column. The
[reference](../orm/python/docs/reference.md#models-and-tables) has all the types.

## 4 Insert and retrieve tasks

```python
inserted = tasks.insert_many([
    Task(id="t1", title="Read the guide", priority=1, done=True),
    Task(id="t2", title="Build a demo", priority=3, done=False),
    Task(id="t3", title="Write tests", priority=2, done=False),
])
assert inserted == 3

print(tasks.get("t2"))
# Task(id='t2', title='Build a demo', priority=3, done=False)

assert tasks.get("missing") is None
```

`insert_many` is one atomic operation. A duplicate key anywhere in the batch,
including a key already stored in the table, rejects the entire batch. To add
one row, use `tasks.insert(Task(...))`.

## 5 Filter and query the table

```python
open_tasks = tasks.where(~Task.done)
urgent = open_tasks.where(Task.priority >= 2)
query = urgent.order_by(Task.priority.desc()).limit(10).select(Task.id, Task.title)

assert [row.title for row in query] == ["Build a demo", "Write tests"]
assert query.count() == 2
print(query.explain())
```

Builders such as `where`, `select`, `order_by`, and `limit` return new queries
without making requests. They leave `open_tasks` and `urgent` unchanged.
Going through the rows, `count`, and `explain` each send a request. Explain reads metadata
without scanning rows; the others each read a fresh committed snapshot.
Separate calls may therefore observe different data if another client writes.

The steps run in the order you write them. `select` comes last here, because a step
sees only the columns that the step before it left. Count respects a limit, so
`urgent.limit(1).count()` returns `1`.

Combine comparisons with `&`, `|`, and `~`, with parentheses around comparisons:

```python
matches = tasks.where((Task.priority >= 3) | (Task.title == "Write tests"))
assert matches.count() == 2
```

Python's `and`, `or`, and `not` can't combine them, and the error says what to write.

## 6 Update replace and delete rows

```python
updated = tasks.update("t2", {"done": True})
assert updated is True
assert tasks.get("t2").title == "Build a demo"

tasks.upsert(Task(id="t3", title="Write integration tests", priority=3, done=False))

deleted = tasks.delete("t1")
assert deleted is True
assert tasks.get("t1") is None
assert tasks.count() == 2
```

`update` changes only the supplied columns and returns `False` for a missing
row. It cannot change the primary key, even to its existing value. `upsert`
requires a complete row and replaces the whole existing row or inserts a new
one. Delete returns `False` when the key is already absent.

These calls commit separately. Only the batch insertion above is one atomic
batch; there is no transaction spanning multiple calls.

## 7 Restart and reopen the table

Leave Python running in terminal 2. In terminal 1, press Ctrl+C and wait for the
server to exit. It stops accepting work and attempts to drain admitted
operations. After every process from the previous run exits, restart in
the same terminal with the original
bucket, prefix, and token:

```sh
server/target/debug/nabedra-db serve --workers 4 --partition_size '64 KB' --cold-start
```

`--cold-start` fences the previous run and starts a fresh request queue.
Keep any outstanding write receipts to reconcile durable decisions.

Do not rerun the prefix generation command, since that would select a different
database. Back in your existing Python session:

```python
reopened = db.table(Task)
assert reopened.count() == 2
assert reopened.get("t2").done is True
print([table.name for table in db.tables()])
```

A new program can also open the table without the class, with
`db.table("tutorial_tasks")`.

On restart, the server follows `catalog.json` in S3. New tables start with an
empty `files: []` manifest and no Parquet file. Writes create immutable files at
`tables/<table_id>/<commit_id>/<ordinal>.parquet`; keyed changes rewrite only
affected files. Mutations can prepare files concurrently. One conditional
catalog update publishes the change. Reads retain the files in their
captured catalog.

Worker count is independent of partition count, so you can change `--workers`
on restart. A changed size target applies only to new or rewritten ranges;
unchanged files are not repacked. OLAP opens fenced catalog format 6, which
supports Legacy and Partitioned table layouts. A data change rewrites a
Legacy table as Partitioned.

## 8 Handle errors and storage limits

For example, trying to insert the same key again raises `ConflictError`:

```python
from nabedra import ConflictError

try:
    reopened.insert(Task(id="t2", title="Duplicate", priority=1, done=False))
except ConflictError as error:
    print(error.code, error.request_id, error.outcome)
```

A mistake in a query raises `QueryError` at your line; invalid values raise `ValidationError`; rejected authentication raises
`AuthenticationError`; missing tables raise `NotFoundError`. Error objects
carry a code, request ID, HTTP status, and outcome when available.

If a mutation raises `UnknownOutcomeError`, it may already have committed or
may still commit. Inspect and reconcile the intended change before deciding
whether to write again. An immediate read showing old data does not prove
rollback. Each call to a table method generates a new request ID. For a queued
submission, replay the original request ID and exact operation payload to
attach to the same request. See [errors and uncertain
writes](../orm/python/docs/reference.md#errors-and-uncertain-writes) and
[queue receipts](../orm/python/docs/reference.md#queue-receipts).

Keyed operations route to one partition. Queries scan partitions on the workers
and combine results with global ordering, key tie-breaking, limit, projection
and count semantics. Partitioning does not multiply any of these limits:

| Item | Maximum |
| --- | --- |
| Schema | 128 columns |
| One insert batch | 10,000 rows |
| Encoded JSON request, or one part of a result | 8 MiB each |
| One table | 100,000 rows and 64 MiB of decoded row payload |
| One new closed Parquet file including metadata | 64 MiB = 67,108,864 bytes |

A singleton can exceed the configured soft file target but never the hard cap;
an impossible file fails the whole mutation. Byte limits may be reached before
row limits. An answer has any number of rows and comes in parts:
`for task in tasks` reads one part at a time. There is no SQL and there are no
secondary indexes.

## 9 Finish the tutorial

The examples retain the table so you can inspect it after another restart.
If you want to remove this tutorial table from the catalog, run this optional
step in Python:

```python
reopened.drop()
```

Drop retains the Parquet snapshots in S3. Nabedra 0.3.0 does not collect unused S3 objects.
After a drop, the table raises `NotFoundError` until it is created again.

For a remote deployment, configure [native HTTPS](docs/reference.md#configuration)
and connect with an `https://` URL. The client verifies certificates and
hostnames; a private CA can be supplied with `Database(url=..., ca_file="/path/to/ca.pem")`.
[Streaming](../orm/python/docs/streaming.md) gives an answer in batches of one size, for training.
The [Python API guide](../orm/python/docs/reference.md) covers the full method contracts, and the
[server guide](docs/reference.md) covers deployment and operation settings.
