import { DB, Database, Query, agg, col, type AggregateRow, type Scalar, type Table, type TableMembership } from "nabedra"
import { Cache, type CacheOptions } from "nabedra/cache"

const cacheOptions: CacheOptions = { namespace: "catalog", timeoutMs: 250, poolSize: 4 }
const cache = await Cache.connect("redis://localhost:6379", cacheOptions)
const cacheValue: Uint8Array | null = await cache.get("sku:42")
void cacheValue
const counter: bigint = await cache.increment("count", 1n)
void counter
await cache.set("sku:42", Uint8Array.of(128, 0, 255), { when: "absent", ttlMs: 20_000 })
// @ts-expect-error The cache counter API requires a bigint.
await cache.increment("count", 1)
// @ts-expect-error The cache accepts binary values.
await cache.set("sku:42", "text")
await cache.close()

const db: Database = new DB({ apiUrl: "https://example.test", caFile: "/ca.pem" })
const sameMode: "oltp" | "olap" = new Database("https://example.test", "token", { mode: "olap" }).mode
void sameMode
const users = await db.createTable("users", { id: String, age: BigInt, active: Boolean, score: Number }, "id")
const table: Table<{ id: StringConstructor; age: BigIntConstructor; active: BooleanConstructor; score: NumberConstructor }, "id"> = users
const rawJoin = table.innerJoin(users, { leftOn: "id", rightOn: "id" }).limit(1)
for (const [left, right] of await rawJoin.collect()) {
  const pair: Scalar | null = left[0] ?? right[0] ?? null
  void pair
}
const explicitJoin = table.innerJoin(users, { leftOn: "id", rightOn: "id", rightColumns: ["age"] })
for (const [, right] of await explicitJoin.collect()) void right[0]
const groupedJoin = table.innerJoin(users, {
  leftOn: "id", rightOn: "id", groupBy: [["left", "active"]], aggregates: { count: ["count"] },
}).limit(1)
for (const { key, values } of await groupedJoin.collect()) {
  const count: bigint | null = values.count
  void key
  void count
}
// @ts-expect-error Raw projections and grouped aggregation cannot be combined.
table.innerJoin(users, { leftOn: "id", rightOn: "id", rightColumns: ["age"], groupBy: [["left", "active"]], aggregates: { count: ["count"] } })
await table.insert({ id: "ada", age: 25n, active: true, score: 100 })
await table.update("ada", { age: 26n })
await table.upsert({ id: "ada", age: 25n, active: true, score: 100 })
const query = table.where(col("age").ge(18n), { active: true }).orderBy("age", true)
const exactCount: bigint = await query.count()
void exactCount
// @ts-expect-error Counts cannot be assigned to numbers.
const unsafeCount: number = await query.count()
const memberships: AsyncIterableIterator<TableMembership> = db.tableMemberships(1)
for await (const entry of memberships) {
  const liveTable: Table = await db.tableById(entry.tableId)
  void liveTable
  // @ts-expect-error The membership identifies a captured table generation.
  entry.tableId = "other"
}
const rows: { id: string; age: bigint }[] = await query.select("id", "age").collect()
const stream = query.select("id").stream({ batchRows: 64 })
for await (const batch of stream) {
  const projected: { id: string }[] = batch
  void projected
}

// @ts-expect-error Int64 input must be exact.
await table.insert({ id: "ada", age: 25, active: true, score: 100 })
// @ts-expect-error The primary key is a string.
await table.get(100n)
// @ts-expect-error Updates cannot replace the primary key.
await table.update("ada", { id: "different" })
// @ts-expect-error Predicates must refer to schema columns.
table.where({ city: "Madrid" })
// @ts-expect-error Projection only accepts schema columns.
query.select("missing")
// @ts-expect-error Boolean cannot be a primary key.
await db.createTable("invalid", { active: Boolean }, "active")
// @ts-expect-error Projection returns only selected columns.
void rows[0].active

const baseQuery: Query = (await db.table("users")).query()
void baseQuery

const orders = await db.createTable("orders",
  { id: String, country: String, amount: Number, quantity: BigInt, paid: Boolean }, "id")
const byCountry = await orders.where(col("amount").gt(0)).groupBy("country", "paid")
  .aggregate({ revenue: agg.sum("amount"), orders: agg.count(), avgQuantity: agg.avg("quantity"), lastId: agg.max("id") })
  .orderBy("revenue", true).limit(20).collect()
const grouped: { country: string; paid: boolean; revenue: number; orders: bigint; avgQuantity: number; lastId: string }[] =
  byCountry
void grouped
const totals = await orders.aggregate({
  orders: agg.count(), units: agg.sum("quantity"), avgAmount: agg.avg("amount"), firstId: agg.min("id"),
}).collect()
const total: { orders: bigint; units: bigint | null; avgAmount: number | null; firstId: string | null }[] = totals
void total
const anyRows: AggregateRow[] = totals
void anyRows
const reordered = await orders.aggregate({ revenue: agg.sum("amount") }).groupBy("country").orderBy("country").collect()
const country: string = reordered[0].country
void country
const untyped = await (await db.table("orders")).groupBy("country").aggregate({ n: agg.count(), top: agg.max("amount") })
  .collect()
const untypedRow: { country: Scalar | null; n: bigint; top: Scalar | null } = untyped[0]
void untypedRow
const discovered = await db.table("orders")
const untypedBound = await discovered.where(discovered.columns.amount.gt(0))
  .groupBy(discovered.columns.country)
  .aggregate({ n: discovered.columns.amount.count(), top: discovered.columns.amount.max() }).collect()
const discoveredRow: { n: bigint; top: Scalar | null } & Record<string, Scalar | null> = untypedBound[0]
void discoveredRow
const spec: agg.Aggregate<"sum", "amount"> = agg.sum("amount")
void spec

const bound = orders.columns
const boundProjection = await orders.where(bound.paid.eq(true).and(bound.amount.gt(10)))
  .select(bound.id, "amount").orderBy(bound.amount, true).collect()
const boundRows: { id: string; amount: number }[] = boundProjection
void boundRows
const boundGrouped = await orders.groupBy(bound.country, "paid").aggregate({
  values: bound.paid.count(), revenue: bound.amount.sum(), average: bound.quantity.avg(),
  first: bound.id.min(), top: bound.quantity.max(),
}).orderBy(bound.country).collect()
const boundStats: { country: string; paid: boolean; values: bigint; revenue: number;
  average: number; first: string; top: bigint }[] = boundGrouped
void boundStats
// @ts-expect-error Bound columns are drawn from the schema.
void bound.missing
// @ts-expect-error Predicates require the scalar type of the referenced column.
bound.quantity.eq(1)
// @ts-expect-error Boolean columns only support equality comparisons and null predicates.
bound.paid.gt(true)
// @ts-expect-error String columns do not support sum.
bound.country.sum()
// @ts-expect-error Boolean columns do not support max.
bound.paid.max()
// @ts-expect-error Bound projection still contains only its selected columns.
void boundProjection[0].paid

// @ts-expect-error The global row has a null avg when no rows match.
const strictTotal: { avgAmount: number }[] = totals
// @ts-expect-error Grouped rows hold only the group keys and the aggregates.
void byCountry[0].amount
// @ts-expect-error sum and avg need a bigint or number column.
orders.aggregate({ bad: agg.sum("country") })
// @ts-expect-error min and max cannot read a boolean column.
orders.groupBy("country").aggregate({ bad: agg.min("paid") })
// @ts-expect-error Aggregates read schema columns.
orders.aggregate({ bad: agg.max("missing") })
// @ts-expect-error Groups use schema columns.
orders.query().groupBy("missing")
// @ts-expect-error orderBy names a column or an aggregate.
orders.aggregate({ revenue: agg.sum("amount") }).orderBy("profit")
void strictTotal

const nullable = await db.createTable("maybe", { id: String, note: String, required: Boolean }, "id",
  { nullableColumns: ["note"] })
await nullable.insert({ id: "x", required: false })
await nullable.update("x", { note: null })
const evolved = await nullable.addColumn("price", BigInt)
await evolved.upsert({ id: "x", required: false, price: null })
const prices: { price: bigint | null }[] = await evolved.query().select("price").collect()
void prices
const directQuery = new Query(evolved)
const directPrices: { price: bigint | null }[] = await directQuery.select("price").collect()
void directPrices
const stats = await evolved.groupBy("note").aggregate({
  filled: agg.count("price"), maximum: agg.max("price"),
}).collect()
const groupedNullable: { note: string | null; filled: bigint; maximum: bigint | null }[] = stats
void groupedNullable
const dropped = await evolved.dropColumn("note")
await dropped.update("x", { price: 4n })
// @ts-expect-error Required columns cannot be set to null.
await evolved.update("x", { required: null })
// @ts-expect-error The schema must still include all required input columns.
await evolved.insert({ id: "x" })
// @ts-expect-error Dropped columns are no longer part of the handle.
dropped.query().select("note")
// @ts-expect-error The primary key cannot be dropped.
await evolved.dropColumn("id")
// @ts-expect-error count(column) must reference a live column.
dropped.aggregate({ filled: agg.count("note") })
// @ts-expect-error The primary key cannot be nullable.
await db.createTable("invalid", { id: String }, "id", { nullableColumns: ["id"] })

import { KubernetesProvider, serve } from "nabedra"
import { GrowthTarget, type StatefulGrowthAdapter } from "nabedra/deployment"
import { Events, type Event as BrokerEvent } from "nabedra/events"

const provider = new KubernetesProvider({
  apiUrl: "https://kubernetes.example.test", token: "fixture", namespace: "example",
  clusterId: "e1f13e99-cff9-4d33-aa0e-3eeb299b835c", image: "example-worker",
})
await serve("example", [1, 2], { startNode: provider.startNode, stopNode: provider.stopNode, listNodes: provider.listNodes })
const bus = new Events("https://events.example.test", { token: "events-fixture" })
const event: BrokerEvent = await bus.publish("visits", {
  partition: 0, eventId: "a671477f-a07c-4ee7-b761-b3734202e99d", data: { url: "/" },
})
const offset: bigint = event.offset
const adapterTarget: ReturnType<StatefulGrowthAdapter["target"]> = new GrowthTarget({}, "pool", 1)
void offset
void adapterTarget
