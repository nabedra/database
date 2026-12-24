# Nabedra TypeScript ORM

This is the TypeScript client for a running Nabedra Database server. You describe
a table once as a model, and your editor then knows every column, every
calculation and every row that comes back. It needs Node.js 22.13 or newer and
nothing else.

## Get started

[Your first query](https://github.com/nabedra/database/blob/main/docs/guides/first-query.md)
starts a database on your computer, and the
[server guide](https://github.com/nabedra/database/blob/main/server/README.md)
one for others to use. Then run `npm ci` and `npm pack` in this directory, install the resulting
tarball in your application, and export the token you gave the server:

```sh
export NABEDRA_TOKEN='<same-token-configured-on-your-server>'
```

A whole program:

```typescript
import { Database, count, date, decimal, model, text } from "nabedra"

const Order = model("orders", {
  id: text(),
  customer: text(),
  country: text(),
  price: decimal(),
  day: date(),
}, { key: "id" })

const db = new Database("http://127.0.0.1:8000", { mode: "olap" })
const orders = await db.createTable(Order)
await orders.insert(
  { id: "a", customer: "ana", country: "ES", price: "25.00", day: "2026-12-01" },
  { id: "b", customer: "rui", country: "PT", price: "20.00", day: "2026-12-02" },
)

for await (const order of orders.where(Order.price.gt(22))) {
  console.log(order.id, order.price)
}
```

`key` names the column that is different in every row. `createTable` makes the
table the first time. In later programs write `const orders = db.table(Order)`.

A server is one of two kinds, and `mode` says which one yours is. `"olap"`
answers questions over many rows, as here. `"oltp"`, the default, is for reading
and changing single rows, and takes only the simple steps:
`where`, `select` of plain columns, `orderBy` and `limit`.

## Ask questions

A query is a list of steps, read from top to bottom. Each step sees the columns
that the step before it left.

```typescript
const best = orders
  .where(Order.day.ge("2026-01-01"))
  .select({ country: Order.country, revenue: Order.price.sum(), orders: count() })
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
| `await query.toArrow()` | The bytes of an Arrow stream, a format that DuckDB and many libraries read |
| `await query.explain()` | What the server will do |

If you know PySpark:

| PySpark | Here |
| --- | --- |
| `F.col("price")` | `Order.price` |
| `df.filter(...)` | `orders.where(...)` |
| `df.groupBy("country").agg(F.sum("price").alias("revenue"))` | `orders.select({ country: Order.country, revenue: Order.price.sum() })` |
| `df.withColumn("double", ...)` | `orders.withColumns({ double: ... })` |
| `df.orderBy(F.desc("price"))` | `orders.orderBy(Order.price.desc())` |
| `F.rank().over(Window.partitionBy("country").orderBy("price"))` | `rank().over({ per: Order.country, orderBy: Order.price })` |
| `df.write.mode("overwrite").saveAsTable("best")` | `await query.save("best", "replace")` |

When you write a name of PySpark or pandas, the error says the name here.

## Calculate

Everything is a method of the column, such as `add`, `sub`, `mul` and `div`. Your
editor lists what each one has:

```typescript
import { value, when } from "nabedra"

orders.withColumns({
  withTax: Order.price.mul("1.21"),
  rest: value(100).sub(Order.price),
  size: when(Order.price.gt(100), "big").otherwise("small"),
})
```

`withColumns` keeps the columns there are and adds these. `value(100)` is a value
that starts a calculation.

## Name the columns of an answer

A `shape` describes an answer. Your editor then knows its columns too, and the
next step can use them:

```typescript
import { shape } from "nabedra"

const Sales = shape({
  country: Order.country,
  month: Order.day.trunc("month"),
  revenue: Order.price.sum(),
})

const sales = orders.select(Sales).where(Sales.revenue.gt(10))
for await (const row of sales) {
  console.log(row.country, row.month, row.revenue) // string, string, string
}
```

## Compare a row with others

`over` puts a total or a rank next to each row and keeps every row. This finds the
three best countries of each month:

```typescript
import { rank } from "nabedra"

const winners = orders
  .select(Sales)
  .withColumns({ place: rank().over({ per: Sales.month, orderBy: Sales.revenue.desc() }) })
  .where(s => s.place.le(3))
```

`per` says which rows belong together. `s => s.place` is a column of the step
before, for one that no shape has.

## Join tables

```typescript
const Customer = model("customers", { id: text(), name: text() }, { key: "id" })

const customers = db.table(Customer)
const named = orders.join(customers, Order.customer.eq(Customer.id)).select({ name: Customer.name, price: Order.price })
```

A third argument says which rows stay when there is no match:

| Third argument | Keeps |
| --- | --- |
| `"inner"`, the default | Only the pairs that match |
| `"left"`, `"right"`, `"full"` | Also the rows of that side, or of both, without a match |
| `"semi"`, `"anti"` | Only the left rows that have a match, or that have none |

When both sides have the column under one name, `join(other, "country")` is enough.

## Change rows and tables

```typescript
await orders.update("a", { price: "26.00" })
await orders.upsert({ id: "c", customer: "eva", country: "FR", price: "7.50", day: "2026-12-03" })
const found = await orders.get("a") // the row, or null
await orders.delete("b")
```

`upsert` adds the row, or replaces the one with its key. `insertMany(rows)` adds a
list of up to 10,000 rows, all or none.

A table can get a new column. Add it to the model as `text().optional()`, then call
`orders.addColumn(Order.note)`. `orders.drop()` deletes the whole table, and in an
OLAP one `orders.dropColumn("note")` deletes a column. `orders.describe()` says what the server knows
about it: its ID, its key and its columns.

A model may have fewer columns than the table, in any order. Others can add columns
while your program runs, and nothing changes for it. When they drop one that the model
has, or add it again with another type, the next question throws a `ValidationError`
that names the column and the model.

## Files

The server reads Parquet, CSV and JSON files from its bucket:

```typescript
const raw = db.read("s3://raw/orders/*.parquet", Order)
await raw.where(Order.price.gt(0)).save("clean_orders", "replace")

await orders.load("s3://raw/2026-12-22.csv") // adds the rows of a file to a table
```

Without a model, name the columns with `s`:

```typescript
const visits = await db.read("s3://raw/visits/*.json")
await visits.select(s => ({ page: s.page, visits: count() })).show()
```

`await orders.export("s3://shared/orders")` writes a table as Parquet files that pandas,
DuckDB and Spark read. Whoever runs the server says which places it may use, with
`NABEDRA_FILES=s3://raw,s3://shared`. The [reference of the Python
ORM](https://github.com/nabedra/database/blob/main/orm/python/docs/reference.md#files) says which files
can be read, and what happens with bad rows. It is the same here.

## When something is wrong

Mistakes are found while the query is built, before anything is sent, and the
error points at your line:

```javascript
orders.where(Order.contry.eq("ES"))
```

```text
QueryError: orders has no column "contry". Did you mean "country"?
    at report.js:12:20
```

In TypeScript, the compiler and your editor find most of them before you run the
program.

A column that can be empty is `text().optional()`. A column of a left join can be
empty too, and so can a total without groups, which may have no rows to add up. In
`select` write `.optional()` or `.fillNull(0)` there. The error says when.

## Types

| Column | In your program |
| --- | --- |
| `text()` | `string` |
| `int()` | `bigint` of 64 bits. A `number` is fine to compare and insert |
| `int(32)`, `int(16)`, `int(8)` | `number`. They take less room |
| `float()`, `float(32)` | `number` |
| `decimal(12, 2)` | `string`, such as `"12.50"`, with every digit. It has 12 digits, 2 after the point |
| `bool()` | `boolean` |
| `date()` | `string`, such as `"2026-12-22"` |
| `timestamp()` | `string` in UTC. A `Date` is fine to compare and insert |
| `bytes()` | `Uint8Array` |
| `list(text())`, `record({ city: text() })` | A list, and an object |

A value in a query takes the type and the size of the column next to it:

- With a `float(32)`, `0.1` is a number of 32 bits too, so `where(Order.weight.eq(0.1))` finds the rows that were
  written as `0.1`. For the 64-bit `0.1` of PySpark, write `Order.weight.toFloat().eq(0.1)`.
- With an `int(8)`, `int(16)` or `int(32)`, a result that doesn't fit is an error and never another number. When
  `Order.small.mul(100)` has to be larger, write `Order.small.toInt().mul(100)`.
- Decimals are compared exactly, with every digit. PySpark first rounds them when both together need more than 38.

`RowOf<typeof Order>` is the type of a row, and `NewRow<typeof Order>` of one to
insert.

## Connect

The client reads the token from `NABEDRA_TOKEN` unless you pass `token`. Use HTTPS
for any server that isn't on your machine. The client checks the certificate and
the name of the host, and `caFile` names the file of a certificate authority of
your own. AWS credentials stay on the server.

The client sends each write once. If its answer is lost you get an
`UnknownOutcomeError`, because the server may have saved it, and
[the reference](https://github.com/nabedra/database/blob/main/orm/typescript/docs/reference.md#uncertain-writes)
says how to find out. A read changes nothing, and `readRetries: 3` sends it again
for you.

All requests share up to 24 connections, so you can start many at once. To stop one that
takes too long, or that nobody needs any more, use a signal:

```typescript
const soon = db.withSignal(AbortSignal.timeout(500))
await soon.table(Order).count()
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

## More documentation

- [Guides](https://github.com/nabedra/database/blob/main/docs/guides/README.md): your first query, files, asynchronous programs, errors, more machines, and coming from PySpark
- [Retries, receipts, lists of tables, batches for training and AWS](https://github.com/nabedra/database/blob/main/orm/typescript/docs/reference.md)
- [A tutorial that builds a task tracker, in Python](https://github.com/nabedra/database/blob/main/server/TUTORIAL.md)
- [The command line, and an endpoint of your application in front of the database](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md)
- [Contribution guide](https://github.com/nabedra/database/blob/main/CONTRIBUTING.md)

## Tests

`npm test` checks the types, the README and the requests. A few more suites turn on when you
set these variables to absolute paths:

- `NABEDRA_TEST_SERVER_BINARY`, an OLTP server binary, runs the live server
  tests.
- `NABEDRA_TEST_PYTHON`, a Python 3.11 or newer executable, compares
  the exports of this package with those of the Python ORM.
- `NABEDRA_TEST_OLAP_BINARY`, an OLAP server binary, adds live row and Arrow
  streaming tests. They also need `NABEDRA_TEST_PYTHON`.
