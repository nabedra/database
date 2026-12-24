# Nabedra TypeScript ORM: reference

Start with the [README](../README.md), which shows tables and queries step by step.
Here is what fewer programs need. The examples go on with its `db`, `orders` and `Order`.

## Options of a connection

`new Database(url, { token, mode, timeout, caFile, database, readRetries })` sends
nothing until you use it. `timeout` is in seconds, 30 without one, and is how long the
server may be silent. While it works on a long query, `save()`, `load()` or `export()`, it says
so every 5 seconds, so these take as long as they need. `database` names one of several behind an application
endpoint. `DB` is another name for `Database`.

All requests share up to 24 connections, and the others wait for their turn. One that waits longer than
`timeout` throws a `TransportError` with the outcome `"not_applied"`, because nothing was sent.

`db.withSignal(signal)` is the same database for work that can be stopped. When the signal aborts, each call
that waits ends at once with the reason of the signal. A write that was already sent ends with an
`UnknownOutcomeError`, and its `cause` is that reason. Tables of `db` and of `db.withSignal(signal)` can't be
joined with each other, so take both from the same one.

## Uncertain writes

A write is sent once, with two exceptions that are always done by the client:

- `save()` and `load()` are sent again with the same identity when the connection or a machine is
  lost. The server does them once, and a repeat waits for the work that still runs. The
  client goes on for `timeout` or 60 seconds, whichever is more, and then throws
  `UnknownOutcomeError`.
- A write is sent again when the server says that its machine stopped before anything was
  changed. If that lasts as long, it throws `StorageError` with the code `interrupted`.

When the client can't read or trust the answer
of a write, it throws `UnknownOutcomeError` with the `requestId`, because the server
may have saved it. A read never throws it: a read whose answer is lost, or that the
server could not finish, throws `TransportError`, and you can ask again.

With `readRetries` (0 to 10, 0 without it) the client asks again by itself after a
`TransportError`, `OverloadedError` or `StorageError`, each time as a new request and
after a random wait. It does so for lists of tables, `get`, `collect`, `count` and
`explain`. New attempts begin within `timeout` after the first failure, and then the last error is thrown.
Streams have their own retries.

To follow a write to its end, send it with `submit`. It gives a receipt as soon as the
server has accepted the work. Save both of its IDs:

```typescript
const table = await orders.describe()
const from = { table: table.id, columns: Object.keys(table.columns) }
const receipt = await db.submit("query.count", { plan: { version: 2, from, steps: [] } })
console.log(receipt.runId, receipt.requestId)
const finished = await receipt.wait()
console.log(finished.state, finished.result)

const again = await db.receipt(receipt.runId, receipt.requestId) // also from another program
```

An error while you wait says nothing about the write itself. Wait again with the same
IDs. An `OverloadedError` from `submit` means that the server didn't take the work, and
you can send it again.

## List tables

`db.tables()` gives the tables that exist. When there are many, an OLAP server lists
their names and IDs a page at a time, from one moment:

```typescript
import { NotFoundError } from "nabedra"

for await (const member of db.tableMemberships(200)) {
  try {
    const found = await db.tableById(member.tableId)
    console.log(member.name, (await found.describe()).columns)
  } catch (error) {
    if (!(error instanceof NotFoundError)) throw error
  }
}
```

A page has 1 to 1,000 entries, 100 without a number. A name that is dropped and
created again meanwhile keeps the ID it had. The list expires after 15 minutes
without use, with a `NotFoundError`.

## Batches for training

`stream` gives batches of one size. For plain rows, `for await (const row of query)`
is simpler.

```typescript
await using batches = orders.select({ id: Order.id, price: Order.price }).stream({ batchRows: 64 })
for await (const batch of batches) {
  console.log(batch.length)
}
```

`streamArrow` gives the same batches as the bytes of an Arrow stream each.
`streamSnapshot({ shards })` fixes one moment that several streams read parts of.

## Other entry points

Besides `Database`, the package root exports `Cluster`, `serve`,
`KubernetesProvider` and the application gateway. The Events producer and
subscription client live in `nabedra/events`, and the OLAP sink lives in
`nabedra/events/sink`. To run the sink, save this as `sink.mjs` and start it
with `node sink.mjs --config sink.json`:

```javascript
import { main } from "nabedra/events/sink"

await main()
```

`nabedra/deployment` has the growth and drain adapters, and the Docker, EC2
and EKS adapters. The `nabedra database` CLI runs an installed `nabedra-db`
binary with the same major and minor version. For a new database, run
`nabedra database init --storage s3://...` once, keep the files that it writes, and
start with `nabedra database serve`. To add a machine, run `nabedra database invite`
and then the two lines that it prints on the new one. See the
[CLI guide](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md)
for restarts and tokens.

## AWS

The database client needs no AWS package, and this package installs none. Two parts
of it do.

### Credentials

`defaultCredentials()` finds credentials as the AWS tools do: in the environment, in
your profile or in the role of the machine. `S3` of the application gateway takes
it. Install what it uses first:

```sh
npm install @aws-sdk/credential-provider-node
```

```typescript
import { S3 } from "nabedra"
import { defaultCredentials } from "nabedra/aws"

const storage = new S3("my-bucket", { region: "eu-west-1", credentials: defaultCredentials() })
```

Without the package, the first request throws an error with this same command.

### EC2 and EKS

The EC2 adapters take an AWS SDK `EC2` client that you configure yourself,
plus a `meta` object that states its retry and timeout settings. The adapter
checks that metadata before it makes any call. Note the units: the SDK takes
milliseconds, while the Nabedra metadata is in seconds. See the
[EC2 client reference](https://docs.aws.amazon.com/AWSJavaScriptSDK/v3/latest/client/ec2)
for the SDK options.

```sh
npm install @aws-sdk/client-ec2 @smithy/node-http-handler
```

```typescript
import { EC2 } from "@aws-sdk/client-ec2"
import { NodeHttpHandler } from "@smithy/node-http-handler"
import type { Ec2Client } from "nabedra/deployment"

const region = "us-east-1"
const connectTimeout = 2
const readTimeout = 5
const metadata = { connectTimeout, readTimeout, retries: { mode: "standard", totalMaxAttempts: 1 } } as const
const client: Ec2Client = Object.assign(new EC2({
  region,
  maxAttempts: metadata.retries.totalMaxAttempts,
  retryMode: metadata.retries.mode,
  requestHandler: new NodeHttpHandler({
    connectionTimeout: connectTimeout * 1_000,
    socketTimeout: readTimeout * 1_000,
    requestTimeout: (connectTimeout + readTimeout) * 1_000,
    throwOnRequestTimeout: true,
  }),
}), { meta: { config: metadata, regionName: region } })
```

Pass `client` in the constructor options as `Ec2Provider.client`,
`EksProvider.stagingEc2Client` or `EksReplacementVerifier.ec2Client`. Adapters
that accept a deadline want an absolute monotonic time in seconds, for example
`{ deadline: performance.now() / 1_000 + 30 }`. Docker and Kubernetes worker
images keep using the bootstrap commands configured inside their containers.
