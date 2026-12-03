# CLI and server gateway

Install the 0.4.0 server and CLI as shown in the
[getting-started guide](../README.md#get-started). On a development checkout,
`python3.11 scripts/install_nabedra.py --prefix .nabedra` builds the locked
release binary and installs the CLI. Activate that environment with
`. .nabedra/bin/activate` when you use it.

The CLI looks for `NABEDRA_SERVER_BINARY`, then an environment-local
executable, then one on `PATH`. It requires the same major and minor server
version. An invalid explicit override is an error. Startup never runs Cargo.

Install `nabedra[database,gateway]==0.4.0` in the application environment
when you host a gateway. Add the `aws` extra for Boto3 credential discovery.

## Configure and run

Fixed mode serves one database with the operator's AWS credentials. Use
an existing bucket and an empty prefix. See [S3 permissions](reference.md#s3-permissions).

```sh
nabedra database init --mode fixed --storage s3://app-a/nabedra/ \
  --region eu-west-1 --output nabedra-database.json --non-interactive
nabedra database serve --config nabedra-database.json
```

Run `init` once. It writes version 2 JSON and a protected
`nabedra-database.auth.json` file with admin, data and enrollment tokens.
It refuses to overwrite saved files. Keep both files to reopen the database.
The CLI can also read existing version 1 configuration files.
Use the auth file's `data_token` as the client's `NABEDRA_TOKEN`. To supply
your own token, use `init --data-token-file`. Supervised data tokens must have
43 to 4,096 characters drawn from letters, digits and `._~+/-`, with optional
`=` padding at the end.

`serve` starts the API and owns its local worker processes in the foreground.
`--local-workers` counts processes, default 1. Set the thread count per worker
with `init --threads-per-worker` and keep the same worker template settings
when you reopen the database. `init` writes the standalone server's defaults:
four threads, a 3 GiB worker memory budget, a 1 GiB task ceiling and a 256 MiB
control reserve. Each local worker needs a host with at least 4 GiB of RAM.
Local worker processes share one host failure domain. `nabedra.serve.launched` reports that the API listener and local
processes launched. Check `/health/ready` for readiness and cluster status for
enrollment.

```sh
nabedra database doctor --config nabedra-database.json --json
nabedra database cluster status --url http://127.0.0.1:8000 \
  --admin-token-file nabedra-database.auth.json --json
```

`doctor` checks configuration, versions, secret permissions and storage
reads. A passing check does not establish write access. Exit codes are 0
for success, 2 for argument or configuration errors, and 1 for runtime
failures. Signal termination keeps its exit status.

### Restart and recover

On SIGINT or SIGTERM the launcher stops admission, attempts to drain and
reaps its children. After a full stop, use `--cold-start` with the original
config and auth files. Stop every API and worker process from the previous
run first, including processes on other hosts. Old processes can make a
cold start look ready while queries fail.

```sh
nabedra database serve --config nabedra-database.json --cold-start
```

Cold start fences the old run and opens committed rows with a fresh queue.
Keep receipt identities for reconciling prior writes. To restart only the
API while the previous workers are alive, use the same config without
`--cold-start`. A run that never had any ready workers can also restart
without that flag. Use the persisted cluster name and settings. The default
cluster name for new deployments is `Nabedra`.

The fixed-mode shortcut `serve --mode fixed --storage ... --region ...`
requires matching files previously saved by `init` in the current directory.
Use `serve --config` to select the file directly. Native standalone
`nabedra-db serve` databases use a different deployment identity. Reopen them
with their original launcher.

Startup refuses a prefix with an incompatible catalog or cluster identity.
Run only one first setup per prefix. If first setup was interrupted, or a
stale setup record remains, leave the prefix intact and contact support.
The server never advises deleting the prefix. To create a separate database,
use an empty prefix. For older OLAP catalogs, follow the
[format 8 upgrade instructions](../../docs/releases/v0.4.0.md#upgrade).

### Serverless compute

Use separate S3 control storage for the cluster. Tenant S3 credentials go
in the authorized storage context from the application gateway.

```sh
nabedra database init --mode serverless \
  --control-storage s3://nabedra-ops/production/ --region eu-west-1 \
  --data-token-file /run/secrets/nabedra-data --output nabedra-serverless.json \
  --non-interactive
nabedra database serve --config nabedra-serverless.json --local-workers 2
```

Use distinct admin, enrollment and gateway data tokens. Workers can run on
different hosts. Synchronize their clocks with the API hosts to within two
seconds. Use consistent S3 endpoints and addressing settings for each
tenant. See the [cluster process reference](reference.md#cluster-process-acceptance).

## Host an application endpoint

The client uses its existing ORM against the application's endpoint:

```python
from nabedra import Database

db = Database(url='https://app.example.com/nabedra', token=application_token, database='authorized-selector')
```

`database` is optional untrusted input. The application authenticates the user and authorizes that selector. The client receives no AWS credentials. The server integration accepts plain HTTP values:

```python
from nabedra.gateway import Gateway, GatewayContext, S3

gateway = Gateway(cluster_url='https://compute.internal',
                  token=private_compute_token, mount_path='/nabedra')

@gateway.middleware
async def authorize(ctx: GatewayContext):
    user = await authenticate(ctx.headers.get('authorization'))
    if user is None:
        ctx.reject('unauthorized', 'Authentication required')
    connection = await authorized_connection(user.id, ctx.database)
    ctx.principal = user.id
    ctx.storage = S3(connection.bucket, region=connection.region,
                     prefix=connection.prefix, credentials=connection.credentials)

async def endpoint(method, target, header_pairs, raw_body):
    return await gateway.handle_async(method=method, path=target,
        headers=tuple(header_pairs), body=raw_body)
```

`authenticate` and `authorized_connection` are application-owned functions. The server routing code maps the returned `HTTPResponse.status`, `.headers` and `.body` directly to its response. It does not inspect operation fields or reconstruct the operation with ORM methods. `target` includes any query string and is never a full URL. Supply original duplicate header pairs.

The host must stop collecting its input stream at 8 MiB, regardless of declared length. It must also bound headers, concurrent connections and read deadlines before allocating bodies. Gateway's post-read check cannot recover host memory already allocated. The finite loopback fixture in `scripts/gateway_host_fixture.py` demonstrates incremental collection and rejects oversized chunk lengths before reading their data; it is test infrastructure, not a production HTTP server.

The gateway bounds operation and response bodies at 8 MiB, decoded storage
context at 16 KiB, its encoded header at 24 KiB, and total headers at 32 KiB.
Supervised operation and submit routes require `Content-Length` and cap
all headers together at 16 KiB and 32 fields. Leave room for the encoded
storage context, compute token and other forwarded fields within those
upstream limits. The gateway forwards operation, submission and receipt
routes. Each receipt access runs middleware again. The helper removes the mount prefix, preserves the exact original operation bytes/ID and submits once. It consumes the application bearer and database selector, adds trusted storage context and compute authentication, and drops arbitrary client headers/cookies. Never pass external identity or storage headers through.

Use `async with gateway` for its application worker lifetime, or `with gateway` for synchronous hosts; explicit `aclose()`/`close()` are available. `handle()` accepts synchronous middleware. `handle_async()` accepts async middleware and runs synchronous callbacks in bounded threads. Python cannot kill a running synchronous callback: timeouts stop waiting but keep its capacity charged until it returns. Give middleware and credential providers their own finite I/O deadlines. Shutdown cannot guarantee interpreter exit if application callbacks never return.

`AwsCredentials` accepts a UTC `expires_at`; the wire timestamp floors fractional seconds. `S3` accepts these credentials or a zero-argument provider. Prefixes are nonempty safe paths, normalized with one trailing slash; root prefixes are unsupported. Supported regions belong to the standard, China or US Gov partitions. `nabedra.aws.default_credentials(profile=None)` lazily creates a persistent Boto3 session. Prefer scoped temporary credentials and role references. Never use a request UUID as authentication.

A lost or invalid response after possible mutation forwarding yields
HTTP 503 `outcome_unknown` for the original ID. Accepted work retains the
credentials it was submitted with. A repeat submission after rotating
credentials can report `not_applied` even while an accepted write applies.
Save the receipt IDs and use fresh, authorized credentials to poll the
original receipt. Give queued work credentials that stay valid through
execution. Receipt and submission checks can issue HEAD requests across
the tenant catalog. Responses retain original JSON bytes and status, use
`Cache-Control: no-store`, and return receipt locations under the public mount.

```mermaid
flowchart TD
    Client[Client operation and application bearer] --> Host[Host bounds stream and headers]
    Host --> Gateway[Parse immutable operation plus original bytes]
    Gateway --> Auth[Authenticate user and authorize database]
    Auth --> Lookup[Application connection store]
    Auth --> Compute[Forward same ID and bytes once]
    Compute --> Queue[Replicated worker RAM and trusted context]
    Queue --> Workers[Shared scheduler and resource ceilings]
    Workers --> A[S3 database A]
    Workers --> B[S3 database B]
    Workers --> Result[Original result or public receipt]
    Result --> Client
```

## Local image and deployment

```sh
docker build -t nabedra-database:local .
docker run --rm -p 8000:8000 \
  --mount type=bind,src="$PWD/deploy",dst=/etc/nabedra,readonly \
  nabedra-database:local database serve --config /etc/nabedra/nabedra-database.json
```

Put the config and protected secret files under the mounted directory with container-readable paths. Configure a workload role for control storage, verified TLS for external API/worker links, and an explicit reachable bind/advertise address. Listeners default to loopback. Separate workers use `database worker --bootstrap /run/secrets/worker.json`. No daemonization, cloud provisioning or registry upload occurs automatically.

The [historical CLI acceptance ledger](../../docs/testing/cli-serverless-evidence.md)
records the 2026-11-16 S3 run, including a catalog migration check for
that version. The migration command is unavailable in 0.3.0.
