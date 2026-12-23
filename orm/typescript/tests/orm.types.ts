/** What an editor and tsc see. tsc fails if a line under @ts-expect-error compiles, or if a type isn't exactly the one here. */
import {
  DB, Database, KubernetesProvider, alias, bool, bytes, concat, count, date, decimal, float, greatest, int, least, list, model, rank, record,
  serve, shape, text, timestamp, value, when, type Column, type Condition, type Loaded, type Query, type RowOf, type Table, type TableMembership,
} from "nabedra"
import { Cache, type CacheOptions } from "nabedra/cache"
import { GrowthTarget, type StatefulGrowthAdapter } from "nabedra/deployment"
import { Decimal, Events, type Event as BrokerEvent } from "nabedra/events"

type Same<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
function check<_T extends true>(): void {}
type Rows<Q> = Q extends Query<infer S> ? { [P in keyof RowOf<S>]: RowOf<S>[P] } : never

const Order = model("orders", {
  id: text(), customerId: text(), country: text(), price: decimal(12, 2), quantity: int(), at: date(), coupon: text().optional(),
}, { key: "id" })
const Customer = model("customers", { id: text(), name: text(), country: text(), nationkey: int() }, { key: "id" })
const Nation = model("nations", { nationkey: int(), name: text() }, { key: "nationkey" })
const Visit = model("visits", {
  id: int(), started: timestamp(), seconds: float(), small: int(32), light: float(32), paid: bool(), body: bytes(), tags: list(text()),
  marks: list(int().optional()), address: record({ city: text(), zip: text().optional() }), score: float().optional(),
}, { key: "id" })

const total = Order.price.mul(Order.quantity)
const Sales = shape({
  country: Order.country, month: Order.at.trunc("month"), revenue: total.sum(), buyers: Order.customerId.countDistinct(),
})

export async function right(db: Database): Promise<void> {
  const orders = db.table(Order), visits = db.table(Visit), customers = db.table(Customer)

  const rows = await orders.collect()
  check<Same<(typeof rows)[number], {
    id: string; customerId: string; country: string; price: string; quantity: bigint; at: string; coupon: string | null
  }>>()
  const visit = (await visits.first())!
  check<Same<typeof visit, {
    id: bigint; started: string; seconds: number; small: number; light: number; paid: boolean; body: Uint8Array; tags: string[]
    marks: (bigint | null)[]; address: { city: string; zip: string | null }; score: number | null
  }>>()

  // Rows to insert. What can be empty can be left out.
  await orders.insert({ id: "a", customerId: "c", country: "ES", price: "5.00", quantity: 1, at: "2026-01-01" })
  const inserted = await orders.insertMany(rows)
  check<Same<typeof inserted, number>>()
  await orders.update("a", { price: "6.00", coupon: null })
  await orders.upsert({ id: "a", customerId: "c", country: "ES", price: "5.00", quantity: 1n, at: "2026-01-01", coupon: "X" })
  check<Same<Awaited<ReturnType<typeof orders.get>>, (typeof rows)[number] | null>>()
  const loaded: Loaded = await orders.load("s3://raw/*.csv", { badRows: "skip" })
  const files: bigint = loaded.files
  void files

  const sales = orders.where(Order.price.gt(10), Order.at.ge("2026-01-01")).select(Sales)
  check<Same<Rows<typeof sales>, { country: string; month: string; revenue: string; buyers: bigint }>>()
  sales.orderBy(Sales.revenue.desc()).limit(3, { per: Sales.month })
  const saved: bigint = await sales.save("sales", "replace", { job: "2026-12-22" })
  void saved

  // Without naming the shape: the names of this step come in as the argument.
  const best = orders
    .select({ country: Order.country, month: Order.at.trunc("month"), revenue: total.sum() })
    .select(s => ({ ...s, place: rank().over({ per: s.month, orderBy: s.revenue.desc() }) }))
    .where(s => s.place.le(10))
  check<Same<Rows<typeof best>, { country: string; month: string; revenue: string; place: bigint }>>()

  // Joins
  const on = Order.customerId.eq(Customer.id)
  const Seller = alias(Nation)
  const names = await orders.join(customers, on, "left").join(db.table(Seller), Customer.nationkey.eq(Seller.nationkey))
    .select({ name: Customer.name.optional(), nation: Seller.name, orders: count() }).first()
  check<Same<typeof names, { name: string | null; nation: string; orders: bigint } | null>>()
  const inner = orders.join(customers, on)
  check<Same<Rows<typeof inner>, {
    customerId: string; price: string; quantity: bigint; at: string; coupon: string | null; name: string; nationkey: bigint
  }>>()
  const left = orders.join(customers, on, "left").select(s => ({ price: s.price, name: s.name }))
  check<Same<Rows<typeof left>, { price: string; name: string | null }>>()
  const full = orders.join(customers, on, "full").select(s => ({ price: s.price, name: s.name }))
  check<Same<Rows<typeof full>, { price: string | null; name: string | null }>>()
  const byName = orders.join(customers, "country", "left").select(s => ({ country: s.country, name: s.name }))
  check<Same<Rows<typeof byName>, { country: string; name: string | null }>>()
  check<Same<Rows<ReturnType<typeof anti>>, (typeof rows)[number]>>()
  function anti() { return orders.join(customers, (order, customer) => order.customerId.eq(customer.id), "anti") }

  // Calculations keep the exact type
  const sized = orders.withColumns({
    size: when(Order.price.gt(100), "big").when(Order.price.gt(10), "medium").otherwise("small"), price: Order.price.toFloat(),
  }).select(s => ({ size: s.size, price: s.price }))
  check<Same<Rows<typeof sized>, { size: string; price: number }>>()
  const numbers = visits.select({
    half: Visit.id.mul(0.5), twice: Visit.id.mul(2), exact: Visit.id.mul("0.21"), ratio: Visit.id.div(2), small: Visit.small.add(Visit.small), little2: Visit.small.floordiv(2), half2: Visit.small.mul(0.5),
    wide: Visit.small.add(Visit.id), light: Visit.light.mul(2), maybe: Visit.seconds.mul(Visit.score), whole: Visit.seconds.floor(),
    rest: value(1).sub(Visit.seconds), most: greatest(Visit.id, 3), little: least(Visit.score, Visit.seconds), filled: Visit.score.fillNull(0),
    case: when(Visit.paid, Visit.id), city: Visit.address.field("city"), zip: Visit.address.field("zip"), tag: Visit.tags.listGet(0),
    words: concat("a", Visit.tags.listGet(0)), n: Visit.id.nullIf(0), safe: Visit.address.field("city").toInt({ errors: "null" }),
  })
  check<Same<Rows<typeof numbers>, {
    half: number; twice: bigint; exact: string; ratio: number; small: number; little2: number; half2: number; wide: bigint; light: number; maybe: number | null; whole: bigint
    rest: number; most: bigint; little: number; filled: number; case: bigint | null; city: string; zip: string | null; tag: string | null
    words: string | null; n: bigint | null; safe: bigint | null
  }>>()
  const totals = visits.select({
    paid: Visit.paid, n: count(), sum: Visit.id.sum(), avg: Visit.id.avg(), max: Visit.score.max(), spread: Visit.seconds.stddev(),
    ids: Visit.id.toList(), first: Visit.address.minBy(Visit.started), any: Visit.paid.any(), about: Visit.id.countDistinct({ error: 0.01 }),
  })
  check<Same<Rows<typeof totals>, {
    paid: boolean; n: bigint; sum: bigint; avg: number; max: number | null; spread: number | null; ids: bigint[]
    first: { city: string; zip: string | null }; any: boolean; about: bigint
  }>>()
  const before = orders.select({
    id: Order.id, before: Order.price.previous().over({ orderBy: Order.at }), other: Order.price.previous(1, 0).over({ orderBy: Order.at }),
    week: Order.price.sum().over({ per: Order.country, orderBy: Order.at, last: { days: 7 } }),
  })
  check<Same<Rows<typeof before>, { id: string; before: string | null; other: string; week: string }>>()
  const tags = visits.explode(s => s.tags).select(s => ({ tag: s.tags, visits: count() }))
  check<Same<Rows<typeof tags>, { tag: string; visits: bigint }>>()
  const both = orders.select({ place: Order.country, n: Order.quantity }).union(customers.select({ n: Customer.nationkey, place: Customer.name }))
  check<Same<Rows<typeof both>, { place: string; n: bigint }>>()

  for await (const order of orders.where(Order.country.isIn(["ES", "PT"]).or(Order.coupon.isNull()))) check<Same<typeof order.price, string>>()
  for await (const batch of orders.select({ id: Order.id }).stream({ batchRows: 64 })) check<Same<typeof batch, { id: string }[]>>()
  for await (const batch of orders.streamArrow()) check<Same<typeof batch, Uint8Array>>()
  check<Same<Awaited<ReturnType<typeof orders.count>>, bigint>>()
  check<Same<Awaited<ReturnType<typeof orders.toArrow>>, Uint8Array>>()

  // Files
  const raw = db.read("s3://raw/orders/*.parquet", Order)
  check<Same<Rows<typeof raw>, (typeof rows)[number]>>()
  const kept = db.read("s3://raw/nations/*.csv", Nation, { badRows: "keep" })
  check<Same<Rows<typeof kept>, { nationkey: bigint | null; name: string | null; bad_row: string | null }>>()

  // Without a model, ask the server and name the columns yourself.
  const found: Table<{ readonly [name: string]: Column<"text"> }> | object = await db.table("orders")
  void found
  await (await db.read("s3://raw/visits/*.json")).select(s => ({ page: s.page, visits: count() })).show()

  // A condition to use again, and a function over any query that has the column.
  const recent: Condition = Order.at.ge("2026-01-01")
  orders.where(recent)
  const spanish = <S extends { readonly country: Column<"text"> }>(query: Query<S>): Query<S> => query.where(s => s.country.eq("ES"))
  check<Same<Rows<ReturnType<typeof spain>>, (typeof rows)[number]>>()
  function spain() { return spanish(orders) }
}

export async function wrong(db: Database): Promise<void> {
  const orders = db.table(Order), customers = db.table(Customer)
  // @ts-expect-error no such column
  orders.where(Order.contry.eq("ES"))
  // @ts-expect-error a number is not a text
  orders.where(Order.country.eq(5))
  // @ts-expect-error a boolean is not a price
  orders.where(Order.price.gt(true))
  // @ts-expect-error a year is not a date
  orders.where(Order.at.gt(2026))
  // @ts-expect-error a column is not a condition
  orders.where(Order.price)
  // @ts-expect-error no SQL text
  orders.where("country = 'ES'")
  // @ts-expect-error no such column in the answer
  void (await orders.select(Sales).collect())[0]?.revenu
  // @ts-expect-error texts don't add up
  Order.country.sum()
  // @ts-expect-error a price plus a country
  Order.price.add(Order.country)
  // @ts-expect-error a decimal and a float would lose digits
  Visit.seconds.mul(Order.price)
  // @ts-expect-error a price contains no text
  Order.price.contains("5")
  // @ts-expect-error a quantity has no month
  Order.quantity.trunc("month")
  // @ts-expect-error a date has no hour
  Order.at.hour()
  // @ts-expect-error no such unit
  Order.at.trunc("mounth")
  // @ts-expect-error the coupon can be null
  void (await orders.collect())[0]?.coupon.toUpperCase()
  // @ts-expect-error the name can be null after a left join
  void (await orders.join(customers, Order.customerId.eq(Customer.id), "left").select(s => ({ name: s.name })).collect())[0]?.name.length
  // @ts-expect-error both sides have an id
  orders.join(customers, Order.customerId.eq(Customer.id)).select(s => ({ id: s.id }))
  // @ts-expect-error only one side has the name
  orders.join(customers, "customerId")
  // @ts-expect-error a semi join brings no columns
  orders.join(customers, Order.customerId.eq(Customer.id), "semi").select(s => ({ name: s.name }))
  // @ts-expect-error the customer is missing
  await orders.insert({ id: "a", country: "ES", price: "5", quantity: 1, at: "2026-01-01" })
  // @ts-expect-error a boolean is not a price
  await orders.insert({ id: "a", customerId: "c", country: "ES", price: true, quantity: 1, at: "2026-01-01" })
  // @ts-expect-error the model has no such column
  await orders.insert({ id: "a", customerId: "c", country: "ES", price: "5", quantity: 1, at: "2026-01-01", city: "Vigo" })
  // @ts-expect-error a country can't be empty
  await orders.update("a", { country: null })
  // @ts-expect-error the key is a text
  await orders.get(5)
  // @ts-expect-error the key is a column of the model
  model("orders", { id: text() }, { key: "ident" })
  // @ts-expect-error no such kind of join
  orders.join(customers, Order.id.eq(Customer.id), "lefft")
  // @ts-expect-error no such way to save
  await orders.save("copy", "overwrite")
  // @ts-expect-error no groupBy
  orders.groupBy(Order.country)
  // @ts-expect-error a text or a number, not both
  when(Order.price.gt(1), "big").otherwise(5)
  // @ts-expect-error not in this step any more
  orders.select(Sales).where(s => s.price.gt(1))
  // @ts-expect-error a condition, not a name
  orders.orderBy("price")
  // @ts-expect-error a total joins rows
  orders.withColumns({ total: Order.price.sum() })
  // @ts-expect-error a rank needs an order
  orders.select({ place: rank().over({ per: Order.country }) })
  // @ts-expect-error a rank without over() is not a column
  orders.select({ place: rank() })
  // @ts-expect-error the last rows of what order
  orders.select({ week: Order.price.sum().over({ last: 7 }) })
  // @ts-expect-error a price is not a list
  orders.explode(s => s.price)
  // @ts-expect-error a country can't be filled with a number
  Order.coupon.fillNull(0)
  // @ts-expect-error counts are exact
  const few: number = await orders.count()
  void few
}

export async function others(): Promise<void> {
  const options: CacheOptions = { namespace: "catalog", timeoutMs: 250, poolSize: 4 }
  const cache = await Cache.connect("redis://localhost:6379", options)
  const kept: Uint8Array | null = await cache.get("sku:42")
  const counter: bigint = await cache.increment("count", 1n)
  await cache.set("sku:42", Uint8Array.of(128, 0, 255), { when: "absent", ttlMs: 20_000 })
  // @ts-expect-error the cache counts with bigint
  await cache.increment("count", 1)
  // @ts-expect-error the cache keeps bytes
  await cache.set("sku:42", "text")
  await cache.close()

  const db: Database = new DB({ apiUrl: "https://example.test", caFile: "/ca.pem" })
  const mode: "oltp" | "olap" = new Database("https://example.test", { mode: "olap" }).mode
  const memberships: AsyncIterableIterator<TableMembership> = db.tableMemberships(1)
  for await (const entry of memberships) {
    await (await db.tableById(entry.tableId)).drop()
    // @ts-expect-error it names one table that existed then
    entry.tableId = "other"
  }

  const provider = new KubernetesProvider({
    apiUrl: "https://kubernetes.example.test", token: "fixture", namespace: "example",
    clusterId: "e1f13e99-cff9-4d33-aa0e-3eeb299b835c", image: "example-worker",
  })
  await serve("example", [1, 2], { startNode: provider.startNode, stopNode: provider.stopNode, listNodes: provider.listNodes })
  const bus = new Events("https://events.example.test", { token: "events-fixture" })
  const event: BrokerEvent = await bus.publish("visits", {
    partition: 0, eventId: "a671477f-a07c-4ee7-b761-b3734202e99d", data: { url: "/", price: new Decimal("1.50") },
  })
  const offset: bigint = event.offset
  const target: ReturnType<StatefulGrowthAdapter["target"]> = new GrowthTarget({}, "pool", 1)
  void [kept, counter, mode, offset, target]
}
