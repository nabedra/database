# Nabedra TypeScript ORM

This is the TypeScript client for the Nabedra Database server. It creates
tables, reads and writes rows, and builds queries. It needs Node.js 22.13 or
newer.

## Get started

To install from this checkout, run `npm ci` and `npm pack` in this directory,
then install the resulting tarball in your application. Set
`NABEDRA_TOKEN` to the server's data token before you connect. The examples
create new tables and keep them in the database.

```typescript
import { randomUUID } from "node:crypto"
import { Database, col } from "nabedra"

const db = new Database({ url: "http://127.0.0.1:8000" })
const suffix = randomUUID().replaceAll("-", "")
const users = await db.createTable(`users_${suffix}`, { id: String, age: BigInt }, "id")
await users.insertMany([{ id: "alice", age: 24n }, { id: "bob", age: 17n }])
const adults = await users.where(col("age").ge(18n)).select("id", "age").collect()
```

A schema maps each column to `String`, `BigInt`, `Number` or `Boolean`, which
stand for UTF-8 strings, signed 64-bit integers, 64-bit floats and booleans.
Integers keep their exact value across the whole signed 64-bit range. When you
get a table handle from `createTable`, its types follow the schema, so the
compiler checks the keys, rows, updates, filter objects and projections you
pass to it.

`Query.count()` returns an exact `bigint` after applying the query limit.
OLAP uses decimal strings for counts, including `agg.count()` results, and
the query API decodes them as `bigint`. The receipt result for a low-level
`submit()` call keeps the decimal string.

Building a query is synchronous, and anything that talks to the server returns
a promise. For an HTTPS server with a private CA, pass `caFile`. Timeouts are
in seconds.

The client never retries a write. When it can't authenticate or validate a
write's response, it throws `UnknownOutcomeError`, which carries the request
identity so you can find out what happened. Reads never throw
`UnknownOutcomeError`: a read whose response is lost, or that the server could
not finish (HTTP 503 with code `outcome_unknown`), throws `TransportError`. A
read changes nothing, so you can retry it. With `readRetries` (0 to 10, default
0) the client sends table discovery, `get`, `collect`, `count` and `explain`
again after `TransportError`, `OverloadedError` or `StorageError`, each time
as a new request with a new ID and after a random backoff. All attempts share
one deadline, `timeout` seconds after the first one starts; then the last
error is thrown. It never resends a write. `submit`, `receipt` and
`RequestReceipt.poll`/`wait` make their own exchanges without these retries,
and streams keep their own retries of the same stream request. A
`not_applied` outcome on a failed receipt poll describes that observation
only. Poll or wait again with the same run and request ID to learn what
happened to the original operation. `RequestReceipt.wait` starts polls within
its timeout budget and uses the remaining time as a socket timeout. A
response that keeps arriving can finish later. To track accepted work, use
`submit` and save both IDs for later calls to `receipt`. HTTP 429 on submission is retryable and means
the operation was not applied.

## Table discovery

On OLAP, `tableMemberships(pageSize = 100)` yields `TableMembership` values in
ascending name order from a snapshot captured when iteration starts. Each
request can return up to `pageSize` entries, from 1 to 1,000. A cursor expires
after 15 minutes of inactivity. An expired cursor raises `NotFoundError` and
ends the iterator. A new iterator captures a fresh snapshot.

A name dropped and recreated during the scan keeps its captured `tableId`.
Use `tableById()` to resolve the current schema of that generation.

```typescript
import { NotFoundError } from "nabedra"

for await (const member of db.tableMemberships(200)) {
  try {
    const table = await db.tableById(member.tableId)
    console.log(member.name, table.schema)
  } catch (error) {
    if (!(error instanceof NotFoundError)) throw error
  }
}
```

`tables()` collects current descriptors by captured ID and skips dropped
generations. On servers that do not support membership pages, including OLTP,
it uses the existing descriptor-list endpoint.

## Nullable columns

On an OLAP table, declare nullable non-key columns with `nullableColumns`.
Inserts and upserts can omit those fields or pass `null`. Omitting a field in
an update leaves it alone. Passing `null` clears a nullable field. Reads and
JSON row streams materialize missing nullable fields as `null`. Arrow streams
retain Arrow validity bitmaps.

```typescript
let sales = await db.createTable("sales", { id: String, region: String }, "id",
  { nullableColumns: ["region"] })
await sales.insert({ id: "s1" })
const withAmount = await sales.addColumn("amount", Number)
await withAmount.update("s1", { amount: 12.5 })
await withAmount.update("s1", { amount: null })
const missingAmount = await withAmount.where(col("amount").isNull()).select("id").collect()
sales = await withAmount.dropColumn("amount")
```

`addColumn` adds a nullable column and `dropColumn` removes a non-key
column. Use the new handle each method returns. `table.nullableColumns`
lists the nullable columns and `table.columnIds` gives the server's stable
`bigint` column IDs when available. `col(name).isNull()` and
`col(name).isNotNull()` compose with other query predicates.

## Aggregates

On an OLAP server, aggregates compute dashboard numbers without collecting the
rows. They run on the OLAP engine only; an OLTP server rejects them with
`ValidationError`.

```typescript
import { agg } from "nabedra"

const orders = await db.createTable(`orders_${suffix}`,
  { id: String, country: String, status: String, amount: Number, quantity: BigInt }, "id")
await orders.insertMany([
  { id: "a", country: "ES", status: "paid", amount: 25, quantity: 2n },
  { id: "b", country: "ES", status: "paid", amount: 15, quantity: 1n },
])
const { country, status, amount, quantity } = orders.columns
const topMarkets = await orders
  .where(amount.gt(0))
  .groupBy(country, status)
  .aggregate({ revenue: amount.sum(), orders: agg.count(), avgAmount: amount.avg() })
  .orderBy("revenue", true)
  .limit(20)
  .collect()
// [{ country: "ES", status: "paid", revenue: 40, orders: 2n, avgAmount: 20 }]

const [totals] = await orders.aggregate({ orders: agg.count(), units: quantity.sum() }).collect()
```

Each key of the object you pass to `aggregate` names one output column. The
`agg` functions build immutable `agg.Aggregate` values and make no requests:

| Function | Column types | Result type | No matching rows, without `groupBy` |
| --- | --- | --- | --- |
| `agg.count()` | none | `bigint` | `0n` |
| `agg.count(column)` | any | `bigint` | `0n` |
| `agg.sum(column)` | `BigInt`, `Number` | the column's type | `null` |
| `agg.avg(column)` | `BigInt`, `Number` | `number` | `null` |
| `agg.min(column)` | `BigInt`, `Number`, `String` | the column's type | `null` |
| `agg.max(column)` | `BigInt`, `Number`, `String` | the column's type | `null` |

Use `table.columns` for column-name completion and scalar type checking in
predicates. You can pass a column reference to `select`, `groupBy`, and
`orderBy`, and call `count()`, `sum()`, `avg()`, `min()`, or `max()` on it.
Column references, their predicates, and their aggregates belong to the handle
that created them. String arguments, `col("amount")`, and `agg.sum("amount")`
remain available. `amount.count()` counts non-null values in that column.

A `bigint` sum is exact. If a group's sum leaves the signed 64-bit range, the
query fails with `LimitExceededError` ("sum exceeds int64"). A float sum or
average that overflows fails the same way. `Boolean` columns can be grouped
or passed to `agg.count(column)`.

`groupBy(...columns)` takes 1 to 16 unique columns of any type, and
`aggregate({...})` takes 1 to 64 named aggregates. `Table` has both as
shortcuts. The builders can come in any order, and a repeated call replaces the
previous setting. With a typed table, the compiler checks the columns and their
types, and `collect()` returns rows typed with the group columns, then the
aggregates.

- `where` filters rows before grouping. `limit` and `orderBy` apply to groups.
  `orderBy` takes a group column or an aggregate name.
- Without `groupBy`, the result is one row before applying `limit`, even when
  no row matches. A nullable group key may be `null`. `agg.count()` counts
  rows and `agg.count(column)` counts non-null values. The other aggregates
  return `null` when they have no non-null inputs. The SDK also accepts zero
  sums returned by older OLAP servers.
- Without `orderBy`, groups come in ascending order of the group columns. With
  `orderBy`, ties break by that same ascending order, also for descending
  order. Strings compare by Unicode code point. `-0` and `0` are one group,
  returned as `0`.
- `count()` returns the number of groups after `limit`, and `explain()` shows
  the aggregate step. An aggregate query cannot be streamed; use `collect()`.
- The collect limits apply to the groups: at most 10,000 within an 8 MiB
  response, or the query fails with `LimitExceededError`. Add a smaller
  `limit`.

The client throws `ValidationError` with code `validation_error` before
sending an invalid query. `groupBy` and `aggregate` check columns and types.
When you call `collect`, `count` or `explain`, the client checks that grouping
has aggregates, `select` is absent, output names are unique, and `orderBy`
names a group column or an aggregate. The
[Python reference](https://github.com/nabedra/database/blob/main/orm/python/docs/reference.md#aggregates)
describes the same rules in full. `HAVING`, expressions inside
aggregates, distinct counts and time bucketing are not available; for a per-day
chart, store the day in its own column and group by it.

## Native inner join preview

Use the TypeScript SDK from the 0.5.0 source tree with an OLAP server built with
`olap-join-preview`. Open both tables through the same database connection.
For the SQLite-backed HTTP object store, follow the
[preview setup](https://github.com/nabedra/database/blob/main/docs/releases/v0.5.0.md#native-inner-join-preview).

For example, to group matching supplier sales by nation:

```ts
const sales = await suppliers.innerJoin(nations, {
  leftOn: "nation", rightOn: "nation",
  groupBy: [["right", "name"]],
  aggregates: { orders: ["count"], total: ["sum", "left", "cents"] },
}).collect()
```

Groups contain a `key` array and labeled aggregate `values`. Supply just the
keys to collect individual matches:

```ts
const matches = await suppliers.innerJoin(nations, { leftOn: "nation", rightOn: "nation" }).collect()
```

Each match contains a left array and a right array, with all columns on each
side sorted by identifier. Set `leftColumns` or `rightColumns` to select
columns on that side in the order you provide. Duplicate keys produce every
matching pair. Null join keys match no row. A collection
that exceeds the server's result budget raises `LimitExceededError`. Use
`.limit(n)` to request at most `n` pairs or finished groups. Join streaming
is under development.

## Streaming

Queries can also stream their results in batches:

```typescript
const query = users.query().select("id", "age")
await using batches = query.stream({ batchRows: 64 })
for await (const batch of batches) {
  console.log(batch)
}
```

## Cache

`Cache.connect` opens a connection pool to a Nabedra Cache server. Close it
when you are done.

```typescript
import { Cache } from "nabedra/cache"

const cache = await Cache.connect("rediss://cache.example.com:6379", {
  username, password, namespace: "catalog", caFile: "/path/to/ca.pem",
})
try {
  await cache.set("sku:42", new TextEncoder().encode("in stock"), { ttlMs: 30_000, when: "absent" })
  const value = await cache.get("sku:42")
} finally {
  await cache.close()
}
```

You can also import `Cache` from `nabedra`. The same handle has `delete`,
`expire`, `persist`, `ttlMs` and `increment`. `get` returns the stored bytes
unchanged, or `null` when the key is missing. Counters take and return
`bigint`.

For a cluster, pass `cluster: true` and a list of seed endpoints. If the
cluster nodes have different hostnames from the seeds, list them in
`allowedNodes` or give their common DNS suffix in `allowedNodeSuffix`. The
[shared Cache contract](https://github.com/nabedra/database/tree/main/orm/cache-contract)
describes deadlines, routing and errors.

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
`nabedra database init --storage s3://...` once, keep the files that it
writes, and start with `nabedra database serve`. To add a machine, run
`nabedra database invite` and then the two lines that it prints on the new
one. See the
[CLI guide](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md)
for restarts and tokens.

### EC2 client settings

The EC2 adapters take an AWS SDK `EC2` client that you configure yourself,
plus a `meta` object that states its retry and timeout settings. The adapter
checks that metadata before it makes any call. Note the units: the SDK takes
milliseconds, while the Nabedra metadata is in seconds. See the
[EC2 client reference](https://docs.aws.amazon.com/AWSJavaScriptSDK/v3/latest/client/ec2)
for the SDK options.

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

## Tests

`npm test` runs the type and protocol tests. A few more suites turn on when you
set these variables to absolute paths:

- `NABEDRA_TEST_SERVER_BINARY`, an OLTP server binary, runs the live server
  tests.
- `NABEDRA_TEST_PYTHON`, a Python 3.11 or newer executable, runs the
  differential tests that compare this package with the Python ORM.
- `NABEDRA_TEST_OLAP_BINARY`, an OLAP server binary, adds live row and Arrow
  streaming tests on top of the differential tests.
