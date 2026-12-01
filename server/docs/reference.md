# Nabedra OLAP server reference

The `nabedra-db` Rust binary serves the table and query API over HTTP or
native HTTPS. Durable table data uses the configured object store. `serve`
composes one API with a local worker; `api --config PATH` and
`worker --bootstrap PATH` run separate processes with the same request, receipt,
and atomic publication contracts.

The [Python ORM guide](../../orm/python/docs/reference.md) covers client installation
and the full API. The [execution and recovery plan](../../plans/resource-aware-scheduling.md)
records worker and storage requirements; the
[test contract](../../docs/testing/scheduler-contract.md) defines their acceptance scenarios.

## Worker queue and resource configuration

`POST /v1/operations` waits for a terminal response. The connection or
observation can fail after acceptance. `POST /v1/requests` accepts
the same `{request_id, operation, payload}` envelope and returns HTTP 202 with
`request_id`, `run_id`, and `state: "queued"`. `GET /v1/requests/{run_id}/{request_id}`
returns its state, result, and protocol error. Both interfaces use the data bearer
token. A 202 response confirms replication to all ready workers, never successful
mutation publication.

In supervised deployments, the synchronous endpoint allows 25 seconds for
submission and receipt observation after the request body is read. A read
that cannot finish within the server's observation budget can return HTTP 503
`storage_unavailable` with outcome `not_applied`. Persistent partition read
failures settle with a storage error. A mutation whose result cannot be
confirmed may return `outcome_unknown`. For work that can outlast the synchronous deadline, submit
through `POST /v1/requests` and retain the receipt identifiers.

Requests and read snapshots live in replicated worker RAM. Individual failures
retain accepted work while another complete copy survives. Joining workers copy
outstanding requests before readiness; drains transfer copies before removal.
After a fixed/manual cluster's last queue holder stops, use `--cold-start` on
the API or local `serve` to fence old authority and create a fresh run. Stop
every API and worker process from the previous run before doing this. An old
mutation receipt can reconcile a durable success or failure, or report
abandonment after fencing and proving there was no publication. Storage
failure can prevent that check temporarily. Heartbeat expiry
can fence a failed incarnation but never authorizes an automatic cold start.
A configured provider can establish a new empty run only after fresh inventory
proves that every retained member stopped, as described in
[provider configuration](../../docs/testing/provisioning-adapters.md).

A brand new namespace creates a fenced format 6 catalog. Format 6 is the only
catalog format: a root of any other format is refused at startup and never
migrated.

For local `serve`, `--execution-config PATH` and `--resources-config PATH` read
strict JSON configuration objects matching
[the scheduling configuration](../../plans/resource-aware-scheduling.md). Legacy
`--workers`, `--queue-size`, and `--partition-size` supply defaults when those
files are absent. Standalone `serve` defaults to four compute threads, an 8 GiB
worker memory budget, a 512 MiB per-task ceiling and a 256 MiB control reserve.
Set worker memory limits to fit the host's available RAM. Heavy tasks can
queue while other tasks hold memory. Distributed worker templates carry
`execution` and each worker's `resources`. Signed enrollment preserves
heterogeneous CPU and RAM ceilings.
Each worker reports its actual limits, derived coordination capacity, and bounded
control thread/transport overhead in its startup announcement. The binary uses
two Tokio network threads and at most four Tokio blocking threads; each worker
has two separate control codec threads. Partition, Arrow/codec, and reducer work
share the advertised compute thread limit. Legacy
`operation_slots` no longer serializes queued requests as compute permits. Signed
`operation_slots` reports request coordination capacity; signed `partition_slots`
reports bounded job coordination/prefetch capacity. `resources.max_threads` is the
compute ceiling. A worker reserves at least two job actors per compute thread
plus progress capacity, independently of its legacy partition-slot hint.

Each request exposes a frontier of twice the compute capacity of its allowed
workers. The coordinator validates enough outgoing stream capacity for three
such frontiers plus progress slots before accepting a worker enrollment or
scaling policy. An unsupported topology reports the minimum required
`control_memory_reserve_bytes`; it does not silently restrict the advertised CPU
capacity. The supervised public `POST /v1/requests` executor has 16 slots.
Worker listeners reserve separate connection classes for job data, 8
submissions, 8 receipts, 8 ordinary replicas, 4 bootstrap transfers, 8
control requests, and 24 unclassified header handshakes. Signed queue metadata
binds the command to its connection class, which the decoded body must match.
Synchronize API and worker host clocks with NTP or equivalent so any two hosts
differ by at most two seconds. Signed queue and stream control requests expire
30 seconds after signing on the sender's clock. Receivers allow two seconds of
skew in either direction and retain used nonces through the expiration allowance.
Bootstrap copies and small control replies have reserved memory independent of
request staging and ordinary replica traffic. Startup announcements report these
network bounds and the derived outgoing stream limit.

Queue/result caps are charged for the lifetime of the worker. Active request
bodies, pinned snapshots, partition stages, outputs, and reductions retain
separate memory charges through settlement. Shared compute grants enforce
`max_threads`; coordinator waits, queue copies, storage I/O, and commit waits do
not hold those grants. Memory accounting contains ordinary allocation failures;
it does not provide process isolation from native aborts or an OS OOM kill.

Use [the scheduler test contract](../../docs/testing/scheduler-contract.md) to assess
individual acceptance cases. `scripts/acceptance_scheduler.py` exercises real TCP
queue/recovery gates with a local conditional store. Those assertions do not
establish AWS or Kubernetes behavior.

### Standalone OLAP partition cache

The native OLAP server started with `nabedra-db serve` automatically reuses
validated, decoded partitions across eligible reads of committed snapshots.
It uses the worker's own S3 client and starts with an empty cache on each
process start. Reads using request-scoped storage credentials, direct Parquet
counts, legacy snapshots, streaming and rewrites use their existing paths.

The cache reserves working memory for the life of the process. Its cap is the
smallest of **16 MiB**, **one eighth of the configured worker memory limit**, and
**working memory available after preserving the standalone startup minimum and
read slots**. The cap covers retained buffers and bookkeeping. Every read
still needs its ordinary task allowance. If the remaining memory cannot
support the cache, ordinary reads continue without caching. See the
[standalone warm-read benchmark](../../docs/benchmarks/olap-warm-reads.md).

## Build and start

Install the native server from crates.io with Rust 1.94.1 or newer and Cargo:

```sh
cargo install nabedra-database --version 0.3.0 --locked
nabedra-db --version
```

The package is named `nabedra-database`; its executable is `nabedra-db`
and its Rust library is `nabedra_database_server`.
The executable was named `nabedra-database-server` before 0.1.1.
The default `s3` feature includes the AWS storage backend. The Python CLI and ORM
are separate; use the [repository installer](../../scripts/install_nabedra.py) for
both the Python tools and native server. For fixed deployments with saved
configuration, follow the [getting-started guide](../README.md#get-started).

The crate uses edition 2024, pins direct
dependency versions in [Cargo.toml](../Cargo.toml), and records resolution in
[Cargo.lock](../Cargo.lock). Run these commands from the repository root:

```sh
cargo build --locked --manifest-path server/Cargo.toml
server/target/debug/nabedra-db serve
```

For a release binary:

```sh
cargo build --locked --release --manifest-path server/Cargo.toml
server/target/release/nabedra-db serve
```

Use a new empty prefix for the first native standalone launch. Configure an
AWS profile and supply a bearer token in the environment. Keep the bucket
and prefix for future launches.

```sh
export AWS_PROFILE='<configured-profile>'
export AWS_REGION='<bucket-region>'
export NABEDRA_S3_BUCKET='<existing-bucket>'
export NABEDRA_S3_PREFIX='nabedra-v0/'
: "${NABEDRA_TOKEN:?Set NABEDRA_TOKEN to your shared bearer token}"
server/target/debug/nabedra-db serve
```

After every process from the previous run stops, reuse the same environment
and add `--cold-start` to the native `serve` command.

For development in this shared checkout, keep Cargo commands sequential and
reuse `server/target`. The disk-saving settings are
`CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0`.

## Configuration

These environment settings configure the standalone S3 `serve` backend.
Supervised `api --config PATH` and `worker --bootstrap PATH` read their storage,
authentication and worker configuration files. Each process also resolves the
AWS settings below when its configured storage uses S3. See
[cluster process acceptance](#cluster-process-acceptance).

| Environment variable | Requirement and meaning |
| --- | --- |
| `NABEDRA_S3_BUCKET` | Required, nonempty existing S3 general purpose bucket. The server does not create buckets. |
| `NABEDRA_TOKEN` | Required, nonempty shared bearer token for native standalone operations. Use letters, digits and `._~+/-`, with optional `=` padding at the end. |
| `NABEDRA_S3_PREFIX` | Optional database namespace, default `nabedra-v0/`. An explicit empty prefix is invalid. Trailing slashes normalize to one; absolute paths, traversal, empty internal components and unsafe escaped paths are rejected. |
| `AWS_REGION` | Bucket region, required unless resolved by the standard AWS region chain. |
| `AWS_ENDPOINT_URL_S3` | Optional S3-specific endpoint URL. Takes precedence over `AWS_ENDPOINT_URL` for S3. |
| `AWS_ENDPOINT_URL` | Optional default endpoint for AWS services used by the SDK. |
| `NABEDRA_S3_FORCE_PATH_STYLE` | Accepts `true` or `false` and defaults to `false`. Set `true` when your store requires the bucket in the URL path. |
| `AWS_PROFILE` | Optional named shared AWS profile. Profiles and role-based credentials are valid server configurations. |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | Optional environment credentials for the standard AWS credential chain; unnecessary when another provider supplies credentials. |
| `AWS_SESSION_TOKEN` | Required with temporary environment credentials; otherwise optional. |
| `AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE` | Optional standard AWS shared-file location overrides. |

### S3 permissions

Use an existing general purpose bucket and a new empty prefix. Grant the AWS
identity that accesses the prefix the following permissions.

- On the bucket ARN, grant `s3:ListBucket`. For a missing object, S3 returns
  HTTP 404 when the caller can list the bucket. Otherwise it can return 403,
  which the server treats as an access failure. The server creates a catalog
  only after confirming that it is absent. See the [S3 GetObject
  permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html).
- On the objects under the prefix, grant `s3:GetObject` and `s3:PutObject`.
  Allow reads, HEAD checks, and writes with `If-None-Match: *` and
  `If-Match: <ETag>`. See the [S3 conditional write
  requirements](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html).

Apply this to standalone storage, supervised control storage, and each
serverless tenant prefix. To check a new prefix before launch, use the
server's AWS identity to read a known missing key under it. Expect 404.
A `doctor` read check does not test conditional write permissions.

### S3-compatible endpoints

The server uses the AWS SDK's standard region and credential chains, including
profiles and roles. Credentials stay on the server. Create the bucket before
starting. Set `AWS_ENDPOINT_URL_S3` to the store URL. These settings work for
a local MinIO instance.

```sh
export AWS_ENDPOINT_URL_S3=http://localhost:9000
export NABEDRA_S3_FORCE_PATH_STYLE=true
```

The store must support conditional object creation and ETag-based conditional
writes. You can also use `AWS_ENDPOINT_URL` as the SDK's default endpoint or
set `endpoint_url` in the AWS profile. The server fixes its S3 addressing at
startup. Use consistent endpoint and path-style settings across the API and
workers. Serverless context supplies the bucket, region and credentials.
Each process supplies its own endpoint and addressing settings. Use the same
settings on every worker for a tenant. See the
[AWS endpoint settings](https://docs.aws.amazon.com/sdkref/latest/guide/feature-ss-endpoints.html).

### Native serve flags

The supplied `.env` uses `BUCKET_NAME`. The server requires `NABEDRA_S3_BUCKET`
and does not implicitly load dotenv files or translate `BUCKET_NAME`. Supply
the server variables explicitly through the process environment or your service
manager. The guarded acceptance scripts below perform their own dotenv loading.

`nabedra-db serve` accepts exactly these application flags, plus standard
Clap help/version options:

| Flag | Default | Constraint |
| --- | --- | --- |
| `--host` | `127.0.0.1` | An IPv4 or IPv6 address. Nonloopback binding must be explicit. |
| `--port` | `8000` | Unsigned 16-bit port. |
| `--workers` | `4` | Default local compute thread ceiling, in `1..256`; overridden by `resources.max_threads` when a resource file is supplied. |
| `--partition-size`, alias `--partition_size` | `67108864 B` | Positive integer with a supported unit, at most 67,108,864 bytes. |
| `--queue-size` | `64` | Legacy additional pending-request default and ingress coordination backlog; zero is valid. An execution file supplies the request queue limit directly. |
| `--execution-config` | Absent | Readable strict JSON execution limits, including request count, replica/result bytes, retention and partition size. |
| `--resources-config` | Absent | Readable strict JSON compute and memory ceilings; `max_threads` overrides `--workers`. |
| `--cold-start` | `false` | Explicitly fence a previous stopped local run and start an empty request queue while retaining committed data. |
| `--tls-cert` | Absent | Readable PEM certificate file, supplied with `--tls-key`. |
| `--tls-key` | Absent | Readable matching PEM private key, supplied with `--tls-cert`. |

Without an execution file, `workers + queue-size` supplies
`execution.max_pending_requests`; checked configuration arithmetic must fit the
supported limits. Standalone and supervised OLAP default to 512 MiB per worker
for receipts, retained for five minutes. Setting worker resources alone keeps
this execution default.
Authentication and bounded ingress admission precede body
reads. Acceptance then requires queue-count and replica-byte capacity and copies
on all ready workers. Compute saturation queues accepted work within those caps.
A submission refused for ingress or queue capacity returns HTTP 429
`overloaded` with outcome `not_applied`. Retry it with backoff. An accepted
read can also settle as overloaded if it cannot retain its result within
the shared byte budget. Task and result limits can reject a request even
when the table is within its logical limits. Coordination and ingress
limits are separate from compute grants and queue storage.

For example:

```sh
server/target/debug/nabedra-db serve --workers 4 --partition_size '64 KB'
```

`--partition-size '64 KB'` is equivalent. Units are mandatory and case-insensitive:
`B`, `KB`, `MB`, `KiB`, `MiB`. Whitespace is optional, so `64kb`, `'64 Kb'` and
`64KiB` are accepted. SI units use powers of 1000; IEC units use powers of 1024.
Only positive integer quantities are valid. Bare numbers, signs, decimal
notation, zero, overflow and values above 64 MiB are rejected. The default and
hard maximum are 64 MiB, exactly 67,108,864 bytes; `64MiB` and `67108864B` are accepted.

`--workers N` supplies N persistent local compute threads unless the resource
file overrides that ceiling. Partition, codec and reducer jobs from concurrent
requests share those slots. A free slot takes the next eligible job; completions
release capacity and refill the frontier without waiting for a dispatch window.
CPU and working-memory reservations apply together, and remote node allocations
respect `max_workers_per_request`, including reduction. Coordination, storage
waits, queue replication and settlement use separate bounded progress capacity.
Changing the compute ceiling on restart preserves partition identities and
committed table contents; worker count does not determine file count.

Without TLS flags, the listener serves HTTP. To serve native HTTPS on an
explicit nonloopback address:

```sh
server/target/release/nabedra-db serve --host 0.0.0.0 --port 8443 \
  --workers 4 --queue-size 64 \
  --tls-cert /path/to/server-cert.pem --tls-key /path/to/server-key.pem
```

Clients must trust the certificate's CA and verify its hostname. For a private
CA, use curl's `--cacert /path/to/ca.pem` or the ORM's `ca_file` argument, as
shown in the ORM guide. Invalid configuration, inaccessible or invalid catalog
data, and invalid TLS material fail startup before HTTP ingress begins. A definitely
missing catalog is initialized with a conditional create; an unreadable or
unsupported catalog is never replaced with an empty database.

## Health, requests and shutdown

`GET /health/live` returns HTTP 200 without accessing storage. Both health
routes are unauthenticated and bypass operation admission.

- Native standalone `GET /health/ready` attempts a bounded catalog read and
  decode within five seconds. It returns an empty body with 200 or 503.
- In supervised mode the API samples readiness and answers from a recent
  sample without waiting. It returns 200 with `true` when it can read the
  control root and catalog, the scheduler is held by a live controller, the
  catalog matches the scheduler's term, and the coordinating worker answers
  an authenticated probe when workers are ready. Failed or stale samples
  return 503 with `false`. A sample is current for up to five seconds.
  A cluster configured to run workers reports ready after its coordinator
  answers a sample. A cluster configured for zero workers can report ready
  for administration in its controller process.

If a load balancer uses `/health/ready` for client traffic, keep worker
bootstrap reachable while the API is starting or recovering. Point the
workers' `api_urls` at direct private API addresses or a private route that
uses `/health/live`. Use a reachable API address for administration while
waiting for a coordinator.

Readiness does not scan table objects or verify write permissions. A cold
start while an old process is alive can report ready while requests fail.
Stop every process from the old run first. See the
[CLI startup and restart guide](cli-and-serverless.md#configure-and-run).

`POST /v1/operations` requires `Authorization: Bearer <token>` and
`Content-Type: application/json`. This lists table descriptors sorted by name:

```sh
curl --fail-with-body --silent --show-error \
  -H "Authorization: Bearer ${NABEDRA_TOKEN}" \
  -H 'Content-Type: application/json' \
  --data '{"request_id":"00000000-0000-4000-8000-000000000001","operation":"table.list","payload":{}}' \
  http://127.0.0.1:8000/v1/operations
```

An empty database returns HTTP `200` with
`{"request_id":"00000000-0000-4000-8000-000000000001","data":[]}`.
Use a fresh request UUID for correlation in actual calls. Errors carry a
non-2xx status and an `error` envelope with `code`, `message` and `outcome`.
The request ID can be null when validation has not recovered a valid UUID.
See the [Python API reference](../../orm/python/docs/reference.md) for operation
behavior and error mappings.

SIGINT or SIGTERM stops admission and ingress and attempts to drain admitted
work before exit. A client disconnect does not cancel accepted work. Operation
completion logs contain request IDs, static parsed operation names, elapsed
time, status and error codes. They omit tokens, request payloads, rows and
configuration values.

## HTTP queries

`query.collect`, `query.count` and `query.explain` take `payload.table_id` and
`payload.query`. Every query supplies the six fields below. Set `group_by`
and `aggregates` to `null` for a row query.

```json
{
  "select": null,
  "filter": {"op": "gt", "column": "amount", "value": 0.0},
  "group_by": ["country", "status"],
  "aggregates": [
    {"name": "revenue", "fn": "sum", "column": "amount"},
    {"name": "orders", "fn": "count", "column": null},
    {"name": "avg_amount", "fn": "avg", "column": "amount"}
  ],
  "order_by": {"column": "revenue", "desc": true},
  "limit": 20
}
```

OLAP applies `filter` before grouping and applies `order_by` and `limit` to
the resulting groups. A grouped query has 1 to 16 distinct schema columns
in `group_by` and 1 to 64 entries in `aggregates`. With aggregates, `select`
must be `null` and `order_by.column` must name a group key or an aggregate
output. Each aggregate `name` is an identifier unique among the output
columns. Results use ascending group-key order by default and to break sort
ties. Float group keys treat both signs of zero as `0.0`.

`count` takes `column: null` and returns an `int64`. `sum` and `avg` take an
`int64` or `float64` column. `sum` returns the column type and fails with
`limit_exceeded` if the final integer sum is outside the `int64` range. `avg`
returns `float64`. Float sums and averages that exceed the finite `float64`
range also return `limit_exceeded`. `min` and `max` preserve the type of an
`int64`, `float64` or `utf8` column. A global aggregate uses `group_by: null` and produces one
row before `limit`, even when no rows match. Its empty result has zero for
`count` and `sum`, and `null` for `avg`, `min` and `max`.

`query.collect` returns group keys followed by aggregate fields in request
order and applies the existing 10,000-row and 8 MiB result limits.
`query.count` returns the number of groups after `limit`. `query.explain`
shows the aggregate step without scanning rows. Group tables count against
the per-request memory budget. Invalid aggregate queries return HTTP 400
`validation_error`. OLTP rejects aggregate queries with the same code.
Values of `limit` above `2^64 - 1` are treated as that maximum.

## Storage behavior and limits

Within the prefix, `catalog.json` is the conditional publication root. It uses
format 6, which stores the durable decision head, the root of the immutable
decision index and the `run_id`/scheduler-term fence alongside table references.
The decision index (`decision-index/<sha256>.bin` pages) proves whether a request
ID was already decided in a bounded number of reads, however long the history. An ownership takeover
or cold start updates that same root, so an old attempt's catalog ETag cannot
publish after its fence has been superseded.

Two table layouts are supported inside format 6:
Legacy entries at `tables/<table_id>/<commit_id>.parquet` and Partitioned entries
at `tables/<table_id>/<commit_id>/<ordinal>.parquet`.
A manifest records each file's typed primary-key range, row count, closed byte
size and decoded payload size. Ranges are ordered, contiguous, lower-inclusive
and upper-exclusive, with unbounded outer ends. Empty tables use `files: []`
and create no Parquet object.

A Legacy table becomes partitioned on an actual data change, while reads and
no-op mutations retain its existing file. Mixed table layouts remain valid.

Each read captures one fresh catalog and retains its referenced files during
writes or drops, without taking the mutation lock. Keyed gets and mutations
route to the owning partition. Changed mutations rewrite only affected files;
unchanged files retain their object references. Queries scan partitions on the
shared workers. The coordinator combines their results with one global ordering,
ascending-primary-key tie-break, limit and projection; count sums matches and
applies the global limit. For aggregate queries, the workers send partial groups
and the coordinator merges them in partition order before finalizing. Explain
remains metadata-only.

Concurrent mutations prepare private candidates from captured catalogs. Every
affected partition and aggregate limit must pass before one conditional catalog
PUT publishes the complete reference set and durable request decision under the
current fence. A CAS loser recomputes against a fresh catalog within its bounded
retry policy. Preparation or upload failure exposes no partial table. Uploaded
objects that the root never references remain invisible orphans.

The size target measures closed Parquet bytes, including metadata and footer.
New files split by primary-key range toward the configured target. A singleton
may exceed that soft target but never the 67,108,864-byte hard cap. If no valid
file can fit, the whole mutation fails. Changing the configured size affects
new or rewritten ranges and does not automatically repack unchanged files.
Legacy files retain their existing 80 MiB encoded read allowance.

Table handles retain immutable UUID identities. Dropping and recreating a name
produces a new ID, so old handles return `not_found` instead of targeting the new
table. Old snapshots and orphan uploads remain in S3. Dropping removes only the
catalog entry and deletes no objects. Recovery follows the catalog, never a
listing or the newest-looking file.

Accepted requests deduplicate by their exact identity and body. An identical
same-run submission attaches to a retained execution or receipt. A different
body conflicts. After a read record retires, that ID can execute on a fresh
snapshot. Mutations also retain durable decisions, so recovery reconciles
a catalog PUT whose response was lost instead of applying the mutation twice.
An unresolved publication reports `outcome_unknown` with outcome `unknown`;
a timeout or an older read does not prove rollback. Recover the same receipt or
reconcile the durable decision before choosing another logical write. A complete worker
shutdown loses outstanding in-memory work. A catalog PUT already sent can
still publish before the new run fences it. The ORM sends each write once.

Schemas contain 1 to 128 columns and exactly four nonnullable scalar types:
`utf8` strings, signed `int64` integers, finite `float64` values and `bool`.
Values must match exactly, without coercion or nulls. Primary keys are unique
`utf8` or `int64` columns and cannot be changed by updates. Full rows must contain
every declared column and no extra columns. Table and column names match
`[A-Za-z_][A-Za-z0-9_]{0,63}` and are case-sensitive. Batches are atomic, including
duplicate-key validation.

| Limit | Maximum |
| --- | --- |
| Encoded JSON request or response, including envelope | 8 MiB each. A collected result must fit inside a receipt, including its metadata, on both synchronous and queued routes. |
| Catalog root, including schemas and partition references | 1 MiB. About 1,900 ten-column tables, depending on the schemas and partition counts. |
| Insert batch or collected row result | 10,000 rows |
| Table | 100,000 rows |
| Columns per table | 128 |
| Decoded logical row payload per table | 64 MiB |
| Closed bytes per new partition file, including metadata | 64 MiB = 67,108,864 bytes |

Keyed reads, row queries and aggregates read whole touched partitions. A
projection does not prune Parquet columns or row groups. The logical payload
charges 8 bytes per row, plus 8 bytes and the UTF-8 column-name length per cell.
It also charges the value length in UTF-8 bytes for strings, 8 bytes for numbers,
and 1 byte for booleans. A 128-column table reaches the logical payload cap
before the row cap.

Partition tasks use a conservative estimate of 768 bytes per cell, 256 bytes
per row, four times the decoded payload and four times the encoded file size.
Writes split a multi-row partition above three-eighths of the task budget
(384 MiB of estimated memory on standalone defaults) or the configured Parquet
byte target. This leaves room to prepare the next batch from the same key
range. Use smaller batches if a wide input reaches the JSON or task memory
ceiling. A limited row collect keeps at most the requested number of candidates
per partition. The standalone reducer drops candidates outside the global limit
as partitions finish. With `select`, it retains the selected columns, the sort
column and the primary key used to break ties. The reducer charges the retained
candidates to its request memory budget. A selective filter can reduce
matching rows. A small response can still hit a task or result memory ceiling.

Partitioning does not multiply table, request, batch or result limits.
Oversized results return HTTP 413 `limit_exceeded` without truncation.
Direct OLAP connections can use the authenticated
[row streams and shared snapshots](../../orm/python/docs/streaming.md).
The gateway forwards operations and receipts. `collect()` has no cursor.
Partition jobs can run on separate workers in a supervised deployment.
The server has no S3 garbage collection, general transactions across calls,
SQL, joins or indexes.

## Focused checks and live acceptance

For focused local HTTP, health and admission checks, run from the repository root:

```sh
cargo test --locked --manifest-path server/Cargo.toml --test api --test health --test executor
```

Live acceptance requires a built binary, Python 3.11+, the installed local ORM,
AWS CLI, and OpenSSL for the HTTPS lifecycle scenario. Install the ORM as shown
in its guide. The sole actual acceptance target is `meshdb-testing` in
`us-east-1`. The guarded runners explicitly load the repository `.env`, require
its `BUCKET_NAME`, `AWS_REGION` and supplied environment credentials, and ignore
ambient AWS profiles. This restriction belongs to the acceptance runners; the
server itself supports profiles and roles.

Each runner allocates fresh `test-<number>-<scenario>-<random-run-id>/` prefixes,
starts its own server and retains S3 fixtures. Restart scenarios reuse only
their own allocated namespace. The process helper retains the original child
receipt on that namespace and supplies `--cold-start` only after observing that
child's exit, including when a new helper changes the worker count. Always
use the runner's fresh prefix. Run the runners sequentially.

```sh
orm/python/.venv/bin/python scripts/acceptance_http.py --binary server/target/debug/nabedra-db
orm/python/.venv/bin/python scripts/acceptance_lifecycle.py --binary server/target/debug/nabedra-db
orm/python/.venv/bin/python scripts/acceptance_concurrency.py --binary server/target/debug/nabedra-db
orm/python/.venv/bin/python scripts/acceptance_latency.py --binary server/target/debug/nabedra-db
PYTHONDONTWRITEBYTECODE=1 orm/python/.venv/bin/python scripts/acceptance_partitions.py --binary server/target/debug/nabedra-db
```

The [HTTP runner](../../scripts/acceptance_http.py) checks types, CRUD and queries;
the [lifecycle runner](../../scripts/acceptance_lifecycle.py) checks restart and
trusted HTTPS; the [concurrency runner](../../scripts/acceptance_concurrency.py)
checks concurrent clients and retained storage; the
[latency runner](../../scripts/acceptance_latency.py) records single-row writes,
batches and scans as tables grow. Latencies are individual end-to-end samples,
not statistical estimates or scaling guarantees. Runners write fresh sanitized
JSON reports beneath `artifacts/`, or accept `--report` with an unused path.

The prepared [partition runner](../../scripts/acceptance_partitions.py) allocates
`test-10-partition-workers-<run-id>/`, checks actual object sizes and manifests,
routed CRUD, global query results, atomic failure and retained objects, then
restarts that namespace with three workers instead of two. Both runs use a
64 KB target. Retain its fixtures and sanitized report, and record the exact
command, report, outcome and allocated prefix under [scripts/notes/](../../scripts/notes).
Never source, print or commit the supplied dotenv file or credentials. Its historical live S3 run
[passed all 53 partition checks](../../scripts/notes/PW-E02.md). That report predates
the replicated queue and format 4 fences; current scheduler/provider evidence is
listed below.

Historical implementation details are recorded in the notes for
[configuration](../notes/R10a.md), [CLI](../notes/R10b.md),
[operations HTTP](../notes/R09.md), [health](../notes/R09b.md),
[S3/catalogs](../notes/R02.md) and [publication](../notes/R04.md).

## Cluster process acceptance

A local process acceptance runner starts a real HTTP object store, a supervised
API and two manually enrolled worker processes with synthetic credentials. It
checks public data operations, TCP peer/self partition jobs, competing writes,
exact replay after a lost response and API restart, and process shutdown.
Run from the repository root using the existing dependency cache:

```sh
CARGO_BUILD_JOBS=2 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo build --manifest-path server/Cargo.toml --locked --offline --no-default-features --features olap --bin nabedra-db
python3.11 scripts/acceptance_nodes.py --binary server/target/debug/nabedra-db
```

The runner needs Python 3.11+, its standard library and loopback TCP. It creates and
removes its own SQLite store and configuration. It reads no dotenv or cloud
profiles. Its startup exchange demonstrates `nabedra-db api --config PATH`
over the inherited `NABEDRA_SUPERVISOR_FD` socket and
`nabedra-db worker --bootstrap PATH`. An API requires that supervisor
exchange; it is not an unsupervised standalone command. `api` also accepts
`--cold-start` with the same cold-run confirmation requirement described above.

The fixture uses the HTTP object backend. Deployed supervised clusters can
use S3 with the default `s3` feature. The cluster supports heterogeneous
workers, replicated in-memory requests, fenced publication, cluster
administration and configured provider callbacks. The Kubernetes adapter creates
workers and uses fresh drain evidence before termination.

The scheduling, failure, and provider fixtures are
`scripts/acceptance_scheduler.py`, `scripts/acceptance_scheduler_load.py`, and
`scripts/acceptance_providers.py`. Their case mappings and execution results are
recorded in [scheduler evidence](../../docs/testing/scheduler-evidence.md).
See [provider configuration](../../docs/testing/provisioning-adapters.md) for managed
workers and the live-infrastructure verification boundary. Signal shutdown
attempts to drain owned local work. Provider termination also requires a
distributed idle proof.


## Existing storage and cluster compatibility

OLAP 0.3.0 accepts fenced catalog format 6. Reuse an existing prefix only with
a compatible catalog and the original deployment identity. Preserve the
configuration, auth file, cluster name and worker template settings for a
supervised deployment. Reopen native data with native `nabedra-db serve`.
Use a fresh prefix for data from older catalog formats and reload it from
your source. There is no in-place migration.

First setup records its progress in `cluster/bootstrap.json` before writing
the catalog and the control root. Run only one setup or server against a
new prefix at a time. If setup is interrupted, startup can refuse the prefix
with `incompatible_cluster`. If storage cannot be read, it retries until
the startup deadline and returns `storage_unavailable`. Keep the prefix intact
and contact support for an interrupted setup.

The earlier MeshDB rename changed the default native prefix from `meshdb-v0/`
to `nabedra-v0/`. Specify the original prefix when reopening compatible data.
The rename also changed environment variables and HTTP headers to the
`NABEDRA_*` and `X-Nabedra-*` names. The acceptance bucket kept its earlier name.
