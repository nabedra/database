//--- r01 every column of a table
for await (const order of db.table(orders)) {
  reveal(order.id)
  reveal(order.customer_id)
  reveal(order.country)
  reveal(order.price)
  reveal(order.quantity)
  reveal(order.day)
  reveal(order.paid_at)
  reveal(order.note)
  reveal(order.express)
  reveal(order.weight)
  reveal(order.tags)
}
//--- r02 where
for await (const order of db.table(orders).where(orders.price.gt(22))) {
  reveal(order.id)
  reveal(order.price)
}
//--- r03 and, or, not
const table = db.table(orders)
const big = orders.price.gt("10.00").and(orders.country.eq("FR").not())
for await (const order of table.where(big.or(orders.express), orders.quantity.between(1, 10))) {
  reveal(order.country)
  reveal(order.express)
  reveal(order.weight)
}
//--- r04 orderBy and limit
for await (const order of db.table(orders).orderBy(orders.price.desc(), orders.id).limit(10, { skip: 1 })) {
  reveal(order.quantity)
  reveal(order.day)
}
//--- r05 collect
const rows = await db.table(orders).collect()
reveal(rows.length)
for (const order of rows) {
  reveal(order.id)
  console.log(order.price, order.quantity)
}
//--- r06 first
const table = db.table(orders)
for (const wanted of ["o1", "nobody"]) {
  const found = await table.where(orders.id.eq(wanted)).first()
  reveal(found?.price)
  if (found !== null) {
    reveal(found.price)
  }
}
//--- r07 get by key
const table = db.table(orders)
for (const wanted of ["o1", "nobody"]) {
  const found = await table.get(wanted)
  reveal(found?.day)
  if (found) {
    reveal(found.day)
  }
}
//--- r08 count
const total = await db.table(orders).where(orders.express).count()
reveal(total)
//--- r09 insert
const table = db.table(customers)
await table.insert({ id: "c3", name: "Cy", country: "FR", joined: "2026-03-01", vip: false })
await table.insert(
  ...["c4", "c5"].map(each => ({ id: each, name: each.toUpperCase(), country: "ES", joined: "2026-03-02", vip: true, score: 0.5 })),
)
//--- r10 update, upsert, delete
const table = db.table(customers)
const changed = await table.update("c1", { name: "Ann", score: null })
reveal(changed)
await table.upsert({ id: "c2", name: "Bea", country: "PT", joined: "2026-01-01", vip: true })
const gone = await table.delete("c2")
reveal(gone)
//--- r11 create a table
const table = await db.createTable(products)
await table.insert({ sku: 1n, title: "Pen", price: "1.50", stock: 10n })
for await (const product of table.where(products.stock.gt(0))) {
  reveal(product.sku)
  reveal(product.title)
  reveal(product.price)
  reveal(product.stock)
}
//--- r12 record column
for await (const order of db.table(orders)) {
  const address = order.address
  reveal(address?.city)
  if (address !== null) {
    reveal(address.city)
    reveal(address.zip)
  }
}
//--- r13 list column
for await (const order of db.table(orders).where(orders.tags.listContains("a"))) {
  reveal(order.tags)
  for (const tag of order.tags) {
    reveal(tag)
  }
}
//--- r14 columns that can be empty
for await (const order of db.table(orders).where(orders.note.isNull().or(orders.paid_at.isNull()))) {
  reveal(order.note)
  reveal(order.paid_at)
  if (order.note !== null) console.log(order.note.toUpperCase())
  if (order.paid_at !== null) console.log(order.paid_at.slice(0, 4))
}
//--- r15 another table
for await (const customer of db.table(customers)) {
  reveal(customer.name)
  reveal(customer.joined)
  reveal(customer.vip)
  reveal(customer.score)
  if (customer.score !== null) console.log(customer.score * 2)
}
//--- r16 int key
const product = await db.table(products).get(1n)
if (product !== null) {
  reveal(product.sku)
  reveal(product.price)
}
//--- r17 bytes and timestamps
for await (const event of db.table(events).where(events.kind.eq("click"), events.ms.gt(5))) {
  reveal(event.id)
  reveal(event.at)
  reveal(event.payload)
  reveal(event.ms)
}
//--- r18 one column, distinct
for await (const row of db.table(orders).select({ country: orders.country }).distinct()) {
  reveal(row.country)
}
//--- r19 totals by group, named in select
const best = db.table(orders)
  .where(orders.day.ge("2026-01-01"))
  .select({ country: orders.country, revenue: orders.price.sum(), orders: count() })
for await (const row of best) {
  reveal(row.country)
  reveal(row.revenue)
  reveal(row.orders)
}
//--- r20 totals by group, shape
const ByCountry = shape({ country: orders.country, revenue: orders.price.sum(), orders: count() })
for await (const row of db.table(orders).select(ByCountry)) {
  reveal(row.country)
  reveal(row.revenue)
  reveal(row.orders)
}
//--- r21 more totals
const Summary = shape({
  country: orders.country,
  mean: orders.price.avg(),
  mean_quantity: orders.quantity.avg(),
  lowest: orders.price.min(),
  latest: orders.day.max(),
  units: orders.quantity.sum(),
  heaviest: orders.weight.max(),
  buyers: orders.customer_id.countDistinct(),
})
for await (const row of db.table(orders).select(Summary)) {
  reveal(row.mean)
  reveal(row.mean_quantity)
  reveal(row.lowest)
  reveal(row.latest)
  reveal(row.units)
  reveal(row.heaviest)
  reveal(row.buyers)
}
//--- r22 totals without a group
const Totals = shape({
  revenue: orders.price.sum().fillNull(0),
  latest: orders.day.max().optional(),
  orders: count(),
})
for (const wanted of ["ES", "XX"]) {
  for await (const row of db.table(orders).where(orders.country.eq(wanted)).select(Totals)) {
    reveal(row.revenue)
    reveal(row.latest)
    reveal(row.orders)
  }
}
//--- r23 calculations
const Line = shape({
  id: orders.id,
  total: orders.price.mul(orders.quantity),
  heavy: orders.weight.gt(1.0),
  unit: orders.price.div(orders.quantity),
  double: orders.quantity.mul(2),
  half: orders.quantity.div(2),
  whole: orders.quantity.floordiv(2),
  grams: orders.weight.mul(1000.5),
})
for await (const row of db.table(orders).select(Line)) {
  reveal(row.total)
  reveal(row.heavy)
  reveal(row.unit)
  reveal(row.double)
  reveal(row.half)
  reveal(row.whole)
  reveal(row.grams)
}
//--- r24 dates
const When = shape({
  month: orders.day.trunc("month"),
  year: orders.day.year(),
  weekday: orders.day.weekday(),
  due: orders.day.addDays(7),
  end: orders.day.lastDay(),
  label: orders.day.format("yyyy-MM"),
})
for await (const row of db.table(orders).select(When)) {
  reveal(row.month)
  reveal(row.year)
  reveal(row.weekday)
  reveal(row.due)
  reveal(row.end)
  reveal(row.label)
}
//--- r25 text
const Words = shape({
  loud: orders.country.upper(),
  size: orders.id.length(),
  start: orders.id.slice(1, 1),
  spanish: orders.country.startsWith("E"),
  parts: orders.id.split("-"),
})
for await (const row of db.table(orders).select(Words)) {
  reveal(row.loud)
  reveal(row.size)
  reveal(row.start)
  reveal(row.spanish)
  reveal(row.parts)
}
//--- r26 fill empty values
const Clean = shape({ note: orders.note.fillNull("none"), unpaid: orders.paid_at.isNull() })
for await (const row of db.table(orders).select(Clean)) {
  reveal(row.note)
  reveal(row.unpaid)
}
//--- r27 when
const Sized = shape({
  size: when(orders.price.gt(22), "big").otherwise("small"),
  rush: when(orders.express, 1).optional(),
})
for await (const row of db.table(orders).select(Sized)) {
  reveal(row.size)
  reveal(row.rush)
}
//--- r28 conversions
const Converted = shape({
  text: orders.quantity.toText(),
  real: orders.quantity.toFloat(),
  cents: orders.price.toInt(),
  exact: orders.quantity.toDecimal(12, 2),
  number: orders.id.toInt({ errors: "null" }).optional(),
  moment: orders.day.toTimestamp(),
})
for await (const row of db.table(orders).select(Converted)) {
  reveal(row.text)
  reveal(row.real)
  reveal(row.cents)
  reveal(row.exact)
  reveal(row.number)
  reveal(row.moment)
}
//--- r29 several columns
const Mixed = shape({
  most: greatest(orders.quantity, 2),
  least_weight: least(orders.weight, 1.0),
  code: concat(orders.country, "-", orders.id),
})
for await (const row of db.table(orders).select(Mixed)) {
  reveal(row.most)
  reveal(row.least_weight)
  reveal(row.code)
}
//--- r30 withColumns
for await (const row of db.table(orders).withColumns({ total: orders.price.mul(orders.quantity) })) {
  reveal(row.id)
  reveal(row.total)
  reveal(row.note)
}
//--- r31 filter and sort totals
const ByCountry = shape({ country: orders.country, revenue: orders.price.sum() })
const big = db.table(orders).select(ByCountry).where(ByCountry.revenue.gt(10)).orderBy(ByCountry.revenue.desc())
for await (const row of big) {
  reveal(row.country)
  reveal(row.revenue)
}
//--- r32 a column of the step before
const names = db.table(orders)
  .select({ country: orders.country, revenue: orders.price.sum() })
  .where(s => s.revenue.gt(10))
  .orderBy(s => s.revenue.desc())
for (const row of await names.collect()) {
  reveal(row.country)
  reveal(row.revenue)
}
//--- r33 answers in a chain
const Sales = shape({ country: orders.country, month: orders.day.trunc("month"), revenue: orders.price.sum() })
const winners = db.table(orders)
  .select(Sales)
  .select({
    month: Sales.month,
    country: Sales.country,
    place: rank().over({ per: Sales.month, orderBy: Sales.revenue.desc() }),
  })
  .where(s => s.place.le(3))
for await (const row of winners) {
  reveal(row.month)
  reveal(row.place)
  reveal(row.country)
}
//--- r34 totals next to each row
const History = shape({
  id: orders.id,
  before: orders.price.previous().over({ per: orders.country, orderBy: orders.day }).optional(),
  running: orders.price.sum().over({ per: orders.country, orderBy: orders.day }),
  week: orders.price.sum().over({ per: orders.country, orderBy: orders.day, last: { days: 7 } }),
  share: orders.price.div(orders.price.sum().over({ per: orders.country })),
})
for await (const row of db.table(orders).select(History)) {
  reveal(row.before)
  reveal(row.running)
  reveal(row.week)
  reveal(row.share)
}
//--- r35 ranks
const Places = shape({
  id: orders.id,
  number: rowNumber().over({ per: orders.country, orderBy: orders.price }),
  dense: denseRank().over({ orderBy: orders.price.desc() }),
  bucket: buckets(4).over({ orderBy: orders.price }),
})
for await (const row of db.table(orders).select(Places)) {
  reveal(row.number)
  reveal(row.dense)
  reveal(row.bucket)
}
//--- r36 first rows of each group
for await (const order of db.table(orders).orderBy(orders.price.desc()).limit(1, { per: orders.country })) {
  reveal(order.country)
  reveal(order.price)
}
//--- r37 join into a shape
const Named = shape({ name: customers.name, price: orders.price })
const named = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id)).select(Named)
for await (const row of named) {
  reveal(row.name)
  reveal(row.price)
}
//--- r38 join and pick columns
const named = db.table(orders)
  .join(db.table(customers), orders.country.eq(customers.country))
  .select({ name: customers.name, price: orders.price })
for await (const row of named) {
  reveal(row.name)
  reveal(row.price)
}
//--- r39 left join, optional
const Named = shape({ order: orders.id, name: customers.name.optional() })
for await (const row of db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "left").select(Named)) {
  reveal(row.order)
  reveal(row.name)
}
//--- r40 left join, filled
const Named = shape({ order: orders.id, name: customers.name.fillNull("unknown") })
for await (const row of db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "left").select(Named)) {
  reveal(row.name)
}
//--- r41 right join
const Named = shape({ order: orders.id.optional(), price: orders.price.optional(), name: customers.name })
for await (const row of db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "right").select(Named)) {
  reveal(row.order)
  reveal(row.price)
  reveal(row.name)
}
//--- r42 full join
const Both = shape({ order: orders.id.optional(), name: customers.name.optional() })
for await (const row of db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "full").select(Both)) {
  reveal(row.order)
  reveal(row.name)
}
//--- r43 semi join
const known = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "semi")
for await (const order of known) {
  reveal(order.id)
  reveal(order.price)
  reveal(order.note)
}
//--- r44 anti join
const strangers = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "anti")
const rows = await strangers.collect()
reveal(rows.length)
for (const order of rows) {
  reveal(order.customer_id)
}
//--- r45 join by the name of a column
const Neighbours = shape({ country: orders.country, order: orders.id, name: customers.name })
for await (const row of db.table(orders).join(db.table(customers), "country").select(Neighbours)) {
  reveal(row.country)
  reveal(row.order)
  reveal(row.name)
}
//--- r46 join, then totals
const PerName = shape({ name: customers.name, revenue: orders.price.sum(), last: orders.day.max() })
const joined = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id))
for await (const row of joined.select(PerName).orderBy(PerName.revenue.desc())) {
  reveal(row.name)
  reveal(row.revenue)
  reveal(row.last)
}
//--- r47 three tables
const Bought = shape({ name: customers.name, title: products.title, price: products.price })
const joined = db.table(orders)
  .join(db.table(customers), orders.customer_id.eq(customers.id))
  .join(db.table(products), orders.quantity.eq(products.sku))
for await (const row of joined.select(Bought)) {
  reveal(row.name)
  reveal(row.title)
  reveal(row.price)
}
//--- r48 a table with itself
const other = alias(orders)
const Pair = shape({ first: orders.id, second: other.id })
const pairs = db.table(orders).join(db.table(other), orders.customer_id.eq(other.customer_id).and(orders.id.lt(other.id)))
for await (const row of pairs.select(Pair)) {
  reveal(row.first)
  reveal(row.second)
}
//--- r49 union
const table = db.table(orders)
const both = table.where(orders.country.eq("ES")).union(table.where(orders.country.eq("PT")))
for await (const order of both) {
  reveal(order.id)
  reveal(order.country)
}
//--- r50 explode
for await (const row of db.table(orders).explode(s => s.tags)) {
  reveal(row.id)
  reveal(row.tags)
}
//--- r51 count the items of a list
for await (const row of db.table(orders).explode(s => s.tags).select(s => ({ tags: s.tags, orders: count() }))) {
  reveal(row.tags)
  reveal(row.orders)
}
//--- r52 files with a model
const raw = db.read("s3://raw/orders/*.parquet", orders)
for await (const order of raw.where(orders.price.gt(0))) {
  reveal(order.id)
  reveal(order.price)
  reveal(order.paid_at)
}
//--- r53 files, keeping bad rows
for await (const row of db.read("s3://raw/orders/*.csv", orders, { badRows: "keep" })) {
  reveal(row.bad_row)
  reveal(row.id)
  reveal(row.price)
}
//--- r54 files into tables
const table = db.table(orders)
const loaded = await table.load("s3://raw/2026-12-22.csv")
reveal(loaded.files)
reveal(loaded.rows)
reveal(loaded.badRows)
const saved = await db.read("s3://raw/orders/*.csv", orders, { badRows: "skip" }).save("clean_orders", "replace")
reveal(saved)
//--- r55 explain
const table = db.table(orders)
const plan = await table.where(orders.price.gt(0)).explain()
reveal(plan)
await table.limit(2).show()
//--- r56 save a report
const Report = shape({ country: orders.country, revenue: orders.price.sum() })
const saved = await db.table(orders).select(Report).save("report", "append", { job: "2026-12-22" })
reveal(saved)
//--- r57 what the table is
const table = db.table(orders)
reveal(table.name)
const what = await table.describe()
reveal(what.id)
reveal(what.name)
//--- r58 dates and moments in filters
const Ages = shape({
  id: orders.id,
  waited: orders.day.daysUntil("2026-12-31"),
  later: orders.paid_at.addSeconds(60).optional(),
  soon: orders.day.addDays(7),
})
const recent = db.table(orders).where(
  orders.day.ge("2026-01-01"),
  orders.paid_at.isNull().or(orders.paid_at.lt(new Date("2027-01-01T00:00:00Z"))),
)
for await (const row of recent.select(Ages)) {
  reveal(row.waited)
  reveal(row.later)
  reveal(row.soon)
}
//--- r59 statistics
const Stats = shape({
  country: orders.country,
  typical: orders.price.percentile(0.5),
  spread: orders.weight.stddev().optional(),
  wide: orders.quantity.variance().optional(),
  tied: orders.weight.correlation(orders.quantity).optional(),
  customers: orders.customer_id.countDistinct({ error: 0.01 }),
  some: orders.express.any(),
  every: orders.express.all(),
  cheapest: orders.id.minBy(orders.price),
  dearest: orders.id.maxBy(orders.price),
  ids: orders.id.toList(),
})
for await (const row of db.table(orders).select(Stats)) {
  reveal(row.typical)
  reveal(row.spread)
  reveal(row.wide)
  reveal(row.tied)
  reveal(row.customers)
  reveal(row.some)
  reveal(row.every)
  reveal(row.cheapest)
  reveal(row.dearest)
  reveal(row.ids)
}
//--- r60 first row of an answer
const Sales = shape({ country: orders.country, revenue: orders.price.sum() })
for (const wanted of ["ES", "XX"]) {
  const best = await db.table(orders).where(orders.country.eq(wanted)).select(Sales).orderBy(Sales.revenue.desc()).first()
  reveal(best?.revenue)
  if (best !== null) {
    reveal(best.revenue)
  }
  reveal(await db.table(orders).select(Sales).count())
}
