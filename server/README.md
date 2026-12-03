# Nabedra Database server

`nabedra-db` is the Nabedra server. It serves an HTTP API, or HTTPS when you
give it a certificate. The default build uses the OLAP engine, which stores
every table as immutable Parquet snapshots in S3. For local use, `serve` runs
an API and a worker in one process. A cluster runs them as separate processes.

## Get started

You need Rust 1.94.1 or newer, Python 3.11 or newer, a host with at least
4 GiB of RAM, and an existing S3 general purpose bucket. Use a new, empty prefix. Grant the server's AWS
identity bucket-level `s3:ListBucket` so S3 can report a missing object as
404. Grant `s3:GetObject` and `s3:PutObject` on objects under the prefix.
Your policy must allow conditional writes. See the
[S3 permissions and endpoint settings](https://github.com/nabedra/database/blob/main/server/docs/reference.md#s3-permissions).

Install the server and Python CLI.

```sh
cargo install nabedra-database --version 0.5.0 --locked
nabedra-db --version
python3.11 -m venv .venv
. .venv/bin/activate
python -m pip install 'nabedra[database]==0.5.0'
```

Set up the database once, then start it from the saved configuration.

```sh
export AWS_PROFILE='<configured-profile>'
nabedra database init --mode fixed --storage s3://your-bucket/nabedra/ \
  --region eu-west-1 --output nabedra-database.json --non-interactive
nabedra database serve --config nabedra-database.json --local-workers 1
```

Replace the profile, bucket, prefix and region with your own values. You can
omit `AWS_PROFILE` when you use environment credentials or an instance role.
The server does not read `.env` files or create buckets. For an S3-compatible
store, set `AWS_ENDPOINT_URL_S3` and, if required by the store,
`NABEDRA_S3_FORCE_PATH_STYLE=true` before starting the server.

Keep `nabedra-database.json` and the protected `nabedra-database.auth.json`.
Both are needed to reopen the database. In another terminal, wait for
`/health/ready` to return HTTP 200, then get the data token for your client.

```sh
curl --fail --silent --show-error http://127.0.0.1:8000/health/ready
export NABEDRA_TOKEN="$(python3.11 -c 'import json; print(json.load(open("nabedra-database.auth.json"))["data_token"])')"
```

Connect with the
[Python ORM](https://github.com/nabedra/database/blob/main/orm/python/README.md)
using the server URL and that token. Keep AWS credentials and the other
tokens on the server.

Press Ctrl-C to stop the server. It stops accepting requests and attempts
to drain the work it already admitted. After every API and worker process
from the previous run has exited, restart with the same files.

```sh
nabedra database serve --config nabedra-database.json --local-workers 1 --cold-start
```

The new run starts with an empty queue. Keep your receipt IDs to reconcile
durable writes. If setup is interrupted, keep the prefix intact and contact
support. See the
[CLI guide](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md)
for startup, restarts and cluster deployment.

## Develop from this checkout

From the repository root, install the checkout's Python CLI and ORM with a
locked release build of the server.

```sh
python3.11 scripts/install_nabedra.py --prefix .nabedra
.nabedra/bin/nabedra --version --json
```

For a native standalone server with one local worker in the same process, see
the [native build and startup reference](https://github.com/nabedra/database/blob/main/server/docs/reference.md#build-and-start).

## Choose an engine

The checkout builds exactly one engine, selected with the `olap`, `oltp` or
`cache` Cargo feature. Any combination of them fails to compile. The default
features are still `olap,s3`, so for another engine you turn the defaults off
and name the one you want:

```sh
cargo build --locked --manifest-path server/Cargo.toml --no-default-features --features olap
cargo build --locked --manifest-path server/Cargo.toml --no-default-features --features oltp
```

The Cache engine has its own guides, linked from the
[repository README](https://github.com/nabedra/database/blob/main/README.md#cache).
It can't be built with `s3`.

The published 0.1.1 release predates this split. `nabedra-db --version` tells
you which engine a binary was built with.

### OLTP

The OLTP engine stores data on a local or attached disk using `nabedra-kv`,
the storage engine in
[`kv/`](https://github.com/nabedra/database/tree/main/server/kv). Its
design is in the
[native storage engine plan](https://github.com/nabedra/database/blob/main/plans/native-storage-engine.md).
OLTP doesn't need S3 or AWS credentials. Building it needs Rust and a C
compiler, which `ring` (the TLS crypto library) uses. You don't need a C++
compiler, CMake or libclang.

OLTP data uses pool format 2, which keeps the store under `<pool>/kv`. Data
directories from releases before `nabedra-kv` (format 1, or RocksDB files)
won't open. The server refuses them with an error that names the path and
leaves them unchanged, and there is no in-place migration, so start those
workers on empty volumes.

A standalone OLTP server has one worker and one data directory:

```sh
mkdir -p /path/to/attached-volume/nabedra
export NABEDRA_TOKEN='<your-private-bearer-token>'
server/target/debug/nabedra-db serve --data-dir /path/to/attached-volume/nabedra
python3.11 scripts/install_nabedra.py --prefix .nabedra-oltp --engine oltp
```

For replication, run registered workers that host replicated OLTP groups behind
a remote gateway. Adding the `s3` feature to an `oltp` build only pulls in the
S3 transport dependencies. It doesn't add backups, and it doesn't turn on the
OLAP engine.

The installer includes AWS dependencies for OLAP by default and leaves them out
for OLTP. Pass `--with-s3` or `--without-s3` to override either default. Before
it creates the install prefix, the installer checks which engine the built
binary contains. It also refuses to reuse an existing prefix, so installing a
different engine can't quietly replace an existing install.

### Scoped queues on registered RF3 workers

Scoped queues are off by default. Roll out the upgrade in this order. First
upgrade every Control voter, and only then let processes advertise the
capability. Before you activate it for a database, upgrade the Data, Catalog,
Timestamp and Status replicas, along with the recovery and restore tooling.

1. Set `node.scoped_oltp` to `true` in each registered worker's bootstrap
   config. Data-only workers use the top-level `scoped_oltp` setting.
2. Set `topology.scoped_oltp` to `true` in each remote gateway config.
3. On a registered worker's admin endpoint, call `queue.scoped.status` with an
   empty payload. Then call `queue.scoped.admission` with the returned
   capability as `expected` and `enabled` set to `true`. Control checks that
   the capability and membership are still current before it starts admitting
   requests.

To pause new scoped admissions, submit the latest capability with `enabled`
set to `false`. Leave scoped support on in the process configs while requests
that were already admitted finish under their recorded policy. After a full
stop, you have to activate again. The restart abandons pending work but keeps
every durable decision.

Once scoped admission is active, eligible primary-key `Get` and `Update`
requests go through the RF3 queue of the Data range that owns the key. Every
other operation keeps its old execution path, and so do requests that were
accepted under the earlier all-ready replication policy. The
[OLTP contract](https://github.com/nabedra/database/blob/main/docs/testing/oltp-contract.md)
defines what acceptance, recovery and receipts guarantee on this path.

### Direct point operations (`data.direct.v1`)

Every worker and gateway advertises the `data.direct.v1` Control capability
when it starts. Control activates the capability once every enrolled worker and
API ingress has advertised its current identity. Activation is durable and is
never reverted.

- Upgrade every Control voter first. As with scoped queues, an older Control
  replica can't decode the advertisement.
- Until activation, no node proposes a direct Data entry, and Data groups
  reject any that arrive.
- After activation, a worker that hasn't advertised can't join the ready set
  or become a voter or learner in any group. Control returns
  `DirectCapabilityRequired`. This covers older builds and re-enrolled
  processes that haven't advertised yet.
- You can't downgrade after activation. By then the Data groups hold direct
  entries, dedup records and forward markers, and an older build can't read
  the activated group configuration.
- `execution.direct_oltp` on workers and `topology.direct_oltp` on remote
  gateways default to `true`. Setting either to `false` keeps the capability
  active but sends eligible operations through the queue. The request ID is
  still settled at its anchor range before the request is queued.
- While the capability is active, the server refuses incremental backups. Take
  full backups instead.

See [OLTP worker recovery and direct-mode rollback](../docs/oltp-recovery.md)
for retained-mount restart, lost-volume replacement, and full archive restore.

### Docker

The Docker build takes the same engine choice. The OLAP image keeps the Python
CLI as its entrypoint, while the OLTP image runs `nabedra-db` directly:

```sh
docker build --build-arg NABEDRA_ENGINE=oltp -t nabedra:oltp .
docker run --rm -e NABEDRA_TOKEN -v /path/to/attached-volume:/data nabedra:oltp serve --data-dir /data --host 0.0.0.0
```

The `NABEDRA_S3` build argument defaults to `auto`, which includes S3 for OLAP
and leaves it out for OLTP. Set it to `true` or `false` to override that. Put
the engine name in release image and artifact tags, so that switching engines
in a deployment is always a visible change.

### Checking the feature matrix

`python3.11 scripts/check_engine_features.py` runs scenario O02. For each
valid feature set (the defaults, `olap`, `oltp`, `oltp-backup-s3` and `cache`)
it checks the dependency graph, builds and tests the server, and confirms the
engine the binary reports. It also confirms that every invalid combination
fails with the expected compile error. Pass
`--dependencies-only` to inspect the dependency graphs alone. That mode
doesn't build anything, so it can't show that the binaries work. Don't use
`--all-features` here, since the engines can't be built together.

## More documentation

- [Task tracker tutorial](https://github.com/nabedra/database/blob/main/server/TUTORIAL.md)
- [Configuration, HTTP API and storage reference](https://github.com/nabedra/database/blob/main/server/docs/reference.md)
- [Overview, limits and recorded benchmarks](https://github.com/nabedra/database/blob/main/server/docs/overview.md)
- [Scheduler test contract](https://github.com/nabedra/database/blob/main/docs/testing/scheduler-contract.md)
  and its [recorded results](https://github.com/nabedra/database/blob/main/docs/testing/scheduler-evidence.md)
- [Execution and recovery design](https://github.com/nabedra/database/blob/main/plans/resource-aware-scheduling.md)

Before you send a server change, run the formatting, Clippy and test commands
in the [contribution guide](https://github.com/nabedra/database/blob/main/CONTRIBUTING.md#development-checks).
