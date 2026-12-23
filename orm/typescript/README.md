# Nabedra TypeScript ORM

This is the TypeScript client for a running Nabedra Database server. You describe
a table once, and your editor then knows every column, every calculation and
every row that comes back. It needs Node.js 22.13 or newer and nothing else. The
package also ships the `nabedra` CLI, the application gateway and the
deployment adapters.

## Get started

First start a database with the
[server guide](https://github.com/nabedra/database/blob/main/server/README.md).
Then run `npm ci` and `npm pack` in this directory, install the resulting
tarball in your application, and export the token you gave the server:

```sh
export NABEDRA_TOKEN='<same-token-configured-on-your-server>'
```

A whole program:

```typescript
import { Database, count, date, decimal, model, text } from "nabedra"

const orders = model("orders", {
  id: text(),
  country: text(),
  price: decimal(),
  day: date(),
}, { key: "id" })

const db = new Database("http://127.0.0.1:8000", { mode: "olap" })
const table = await db.createTable(orders)
await table.insert(
  { id: "a", country: "ES", price: "25.00", day: "2026-12-01" },
  { id: "b", country: "PT", price: "20.00", day: "2026-12-02" },
)

for await (const order of table.where(orders.price.gt(22))) {
  console.log(order.id, order.price)
}
```

`createTable` makes the table the first time. In later programs write
`const table = db.table(orders)`.

## Ask questions

A query is a list of steps, read from top to bottom. Each step sees the columns
that the step before it left.

```typescript
const best = table
  .where(orders.day.ge("2026-01-01"))
  .select({ country: orders.country, revenue: orders.price.sum(), orders: count() })
await best.show()
```

```text
country  revenue  orders
-------  -------  ------
ES       25.0000       1
PT       20.0000       1
```

`select` with a total, such as `sum()` or `count()`, makes one row for each
different value of the other columns. There is no separate step for groups.

Building a query sends nothing. It runs when you ask for rows:

| Write | Get |
| --- | --- |
| `for await (const row of query)` | One row after another, for answers of any size |
| `await query.collect()` | A list with every row |
| `await query.first()` | The first row, or `null` |
| `await query.count()` | How many rows |
| `await query.show()` | A printed table of the first 20 |
| `await query.save("name")` | A new table in the database |
| `await query.toArrow()` | The bytes of an Arrow stream, which other libraries read |
| `await query.explain()` | What the server will do |

## Name the columns of an answer

With `shape` the answer has columns of its own, and the next step can use them:

```typescript
import { rank, shape } from "nabedra"

const Sales = shape({
  country: orders.country,
  month: orders.day.trunc("month"),
  revenue: orders.price.sum(),
})

const winners = table
  .select(Sales)
  .select({
    month: Sales.month,
    country: Sales.country,
    place: rank().over({ per: Sales.month, orderBy: Sales.revenue.desc() }),
  })
  .where(s => s.place.le(3))
for await (const row of winners) {
  console.log(row.month, row.place, row.country) // string, bigint, string
}
```

`over` computes a total or a rank next to each row and keeps every row. `per`
says which rows belong together. `s => s.place` is a column of the step before,
for when it has no other name.

## Join tables

```typescript
const customers = model("customers", { id: text(), country: text(), name: text() }, { key: "id" })

const named = table
  .join(db.table(customers), orders.country.eq(customers.country))
  .select({ name: customers.name, price: orders.price })
```

A third argument can be `"inner"`, `"left"`, `"right"`, `"full"`, `"semi"` or
`"anti"`. When both sides have the column under one name, `join(other, "country")`
is enough.

## Calculate

Everything is a method of the column, and your editor lists what each one has:

```typescript
import { value, when } from "nabedra"

table.withColumns({
  withTax: orders.price.mul("1.21"),
  rest: value(100).sub(orders.price),
  size: when(orders.price.gt(100), "big").otherwise("small"),
})
```

`value(100)` is a value that starts a calculation.

## Files

```typescript
const raw = db.read("s3://raw/orders/*.parquet", orders)
await raw.where(orders.price.gt(0)).save("clean_orders", "replace")

await table.load("s3://raw/2026-12-22.csv") // adds the rows of a file to a table
```

Without a model, ask the server for the columns and name them yourself:

```typescript
const visits = await db.read("s3://raw/visits/*.json")
await visits.select(s => ({ page: s.page, visits: count() })).show()
```

## When something is wrong

tsc and your editor refuse most mistakes before the program runs. The rest are
found while the query is built, before anything is sent, and the error points at
your line. In JavaScript this finds all of them:

```javascript
table.where(orders.contry.eq("ES"))
```

```text
QueryError: orders has no column "contry". Did you mean "country"?
    at report.js:12:20
```

A column that can be empty is `text().optional()`, and its values are
`string | null`. A column of a left join can be empty too, and so can a total
without groups, which may have no rows to add up. In `select` write `.optional()` or
`.fillNull(0)` there. The error says when.

## Values

| Column | In your program |
| --- | --- |
| `text()` | `string` |
| `int()` | `bigint`. A `number` is fine to compare and insert |
| `int(8)`, `int(16)`, `int(32)`, `float()`, `float(32)` | `number` |
| `decimal(12, 2)` | `string`, such as `"12.50"`, with every digit |
| `bool()` | `boolean` |
| `date()` | `string`, such as `"2026-12-22"` |
| `timestamp()` | `string` in UTC. A `Date` is fine to compare and insert |
| `bytes()` | `Uint8Array` |
| `list(text())`, `record({ city: text() })` | A list, an object |

`type Order = RowOf<typeof orders>` is the type of a row, and `NewRow<typeof orders>`
of one to insert.

## Change rows and tables

```typescript
await table.update("a", { price: "26.00" })
await table.upsert({ id: "c", country: "FR", price: "7.50", day: "2026-12-03" })
const found = await table.get("a") // the row, or null
await table.delete("b")
```

A table can get a new column. Add it to the model with `.optional()`, then call
`table.addColumn(orders.note)`. `table.drop()` deletes the whole table, and in an
OLAP one `table.dropColumn("note")` deletes a column.

## Connect

The client reads the token from `NABEDRA_TOKEN` unless you pass `token`. Use HTTPS
for any server that isn't on your machine. The client checks the certificate and
the name of the host, and `caFile` lets you trust a private CA. Timeouts are in
seconds.

`mode: "olap"` is for questions over many rows. `mode: "oltp"` is the default, for
reading and changing rows by key. An OLTP table uses the same models, with
`where`, `select` of plain columns, `orderBy` and `limit`. The rest is refused with
a message that says it needs an OLAP table. The server at the URL must be of the
same kind.

## Retries and uncertain writes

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

`stream` gives batches of one size, as rows or as Arrow bytes with
`format: "arrow"`:

```typescript
await using batches = table.select({ id: orders.id, price: orders.price }).stream({ batchRows: 64 })
for await (const batch of batches) {
  console.log(batch.length)
}
```

`streamSnapshot({ shards })` fixes one moment that several streams read parts of.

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
binary with the same major and minor version. For a new fixed database,
run `nabedra database init --mode fixed --storage s3://... --region ...` once.
Keep the config and auth files and start with
`nabedra database serve --config nabedra-database.json`. See the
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

`npm test` checks the types, the README and the requests. A few more suites turn on when you
set these variables to absolute paths:

- `NABEDRA_TEST_SERVER_BINARY`, an OLTP server binary, runs the live server
  tests.
- `NABEDRA_TEST_PYTHON`, a Python 3.11 or newer executable, compares
  the exports of this package with those of the Python ORM.
- `NABEDRA_TEST_OLAP_BINARY`, an OLAP server binary, adds live row and Arrow
  streaming tests. They also need `NABEDRA_TEST_PYTHON`.
