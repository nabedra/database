// Each program has one mistake, on the line marked WRONG. The text after the mark is the line
// as it should be: the check also runs that corrected program, which must be clean.
// Categories: a wrong column, b wrong type, c null forgotten, d wrong column of a joined table,
// e total used as a plain column, f result attribute that doesn't exist.
//--- a01 typo in a filter
for await (const order of db.table(orders).where(orders.prise.gt(10))) { // WRONG: for await (const order of db.table(orders).where(orders.price.gt(10))) {
  console.log(order.id)
}
//--- a02 typo in select
await db.table(orders).select({ country: orders.contry }).show() // WRONG: await db.table(orders).select({ country: orders.country }).show()
//--- a03 typo in orderBy
const table = db.table(orders)
await table.orderBy(orders.dya.desc()).show() // WRONG: await table.orderBy(orders.day.desc()).show()
//--- a04 a column that another language calls so
const table = db.table(orders)
await table.select({ country: orders.county, total: count() }).show() // WRONG: await table.select({ country: orders.country, total: count() }).show()
//--- a05 typo in a join condition
const table = db.table(orders)
const both = table.join(db.table(customers), orders.custumer_id.eq(customers.id)) // WRONG: const both = table.join(db.table(customers), orders.customer_id.eq(customers.id))
console.log(await both.count())
//--- a06 typo while inserting
await db.table(customers).insert({ id: "c3", nme: "Cy", country: "FR", joined: "2026-01-01", vip: false }) // WRONG: await db.table(customers).insert({ id: "c3", name: "Cy", country: "FR", joined: "2026-01-01", vip: false })
//--- a07 typo in the name of a column to update
await db.table(customers).update("c1", { nmae: "Cy" }) // WRONG: await db.table(customers).update("c1", { name: "Cy" })
//--- a08 typo in a column of the step before
const best = db.table(orders).select({ country: orders.country, revenue: orders.price.sum() })
await best.orderBy(s => s.revenu.desc()).show() // WRONG: await best.orderBy(s => s.revenue.desc()).show()
//--- a09 join by a name only one side has
const table = db.table(orders)
const both = table.join(db.table(customers), "customer_id") // WRONG: const both = table.join(db.table(customers), orders.customer_id.eq(customers.id))
console.log(await both.count())
//--- a10 typo in a window
const Ranked = shape({
  id: orders.id,
  place: rank().over({ per: orders.countr, orderBy: orders.price }), // WRONG:   place: rank().over({ per: orders.country, orderBy: orders.price }),
})
await db.table(orders).select(Ranked).show()
//--- b01 text for a number
const table = db.table(orders)
await table.where(orders.quantity.gt("2")).show() // WRONG: await table.where(orders.quantity.gt(2)).show()
//--- b02 number for a text
const table = db.table(orders)
await table.where(orders.country.eq(34)).show() // WRONG: await table.where(orders.country.eq("ES")).show()
//--- b03 a Date for a date column
const table = db.table(orders)
await table.where(orders.day.ge(new Date())).show() // WRONG: await table.where(orders.day.ge("2026-01-01")).show()
//--- b04 inserting text into a number
await db.table(products).insert({ sku: 1n, title: "Pen", price: "1.5", stock: "2" }) // WRONG: await db.table(products).insert({ sku: 1n, title: "Pen", price: "1.5", stock: 2n })
//--- b05 inserting text into a bool
await db.table(customers).insert({ id: "c3", name: "Cy", country: "FR", joined: "2026-01-01", vip: "false" }) // WRONG: await db.table(customers).insert({ id: "c3", name: "Cy", country: "FR", joined: "2026-01-01", vip: false })
//--- b06 adding up a text
await db.table(orders).select({ total: orders.country.sum() }).show() // WRONG: await db.table(orders).select({ total: orders.quantity.sum() }).show()
//--- b07 a text method on a number
await db.table(orders).select({ low: orders.quantity.lower() }).show() // WRONG: await db.table(orders).select({ low: orders.country.lower() }).show()
//--- b08 a decimal used as a number
for await (const order of db.table(orders)) {
  console.log(order.price * 1.21) // WRONG:   console.log(Number(order.price) * 1.21)
}
//--- b09 joining a number with a text
const table = db.table(orders)
const both = table.join(db.table(customers), orders.quantity.eq(customers.name)) // WRONG: const both = table.join(db.table(customers), orders.customer_id.eq(customers.name))
console.log(await both.count())
//--- b10 update with the wrong type
await db.table(customers).update("c1", { vip: "yes" }) // WRONG: await db.table(customers).update("c1", { vip: true })
//--- c01 method on a text that can be empty
for await (const order of db.table(orders)) {
  console.log(order.note.toUpperCase()) // WRONG:   console.log(order.note?.toUpperCase())
}
//--- c02 part of a moment that can be empty
for await (const order of db.table(orders)) {
  console.log(order.paid_at.slice(0, 4)) // WRONG:   console.log(order.paid_at?.slice(0, 4))
}
//--- c03 arithmetic on a number that can be empty
for await (const customer of db.table(customers)) {
  console.log(customer.score * 2) // WRONG:   console.log((customer.score ?? 0) * 2)
}
//--- c04 get may find nothing
const order = await db.table(orders).get("o1")
console.log(order.price) // WRONG: console.log(order?.price)
//--- c05 first may find nothing
const dearest = await db.table(orders).orderBy(orders.price.desc()).first()
console.log(dearest.id) // WRONG: console.log(dearest?.id)
//--- c06 a record that can be empty
for await (const order of db.table(orders)) {
  console.log(order.address.city) // WRONG:   console.log(order.address?.city)
}
//--- c07 a column of a left join
const Named = shape({ order: orders.id, name: customers.name.optional() })
for await (const row of db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "left").select(Named)) {
  console.log(row.name.toUpperCase()) // WRONG:   console.log(row.name?.toUpperCase())
}
//--- c08 a total of no rows
const Totals = shape({ revenue: orders.price.sum().optional() })
for await (const row of db.table(orders).where(orders.country.eq("XX")).select(Totals)) {
  console.log(row.revenue.length) // WRONG:   console.log(row.revenue?.length)
}
//--- c09 left join without saying that it can be empty
const Named = shape({
  order: orders.id,
  name: customers.name, // ALSO:   name: customers.name.optional(),
})
const both = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "left")
await both.select(Named).show() // WRONG: await both.select(Named).show()
//--- c10 there is no row before the first
const History = shape({ id: orders.id, before: orders.price.previous().over({ orderBy: orders.day }).optional() })
for await (const row of db.table(orders).select(History)) {
  console.log(row.before.length) // WRONG:   console.log(row.before?.length)
}
//--- d01 a column the joined table lacks
const both = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id))
await both.select({ price: customers.price }).show() // WRONG: await both.select({ price: orders.price }).show()
//--- d02 the column of the other table
const both = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id))
await both.select({ name: orders.name }).show() // WRONG: await both.select({ name: customers.name }).show()
//--- d03 the key of the joined table has another name
const table = db.table(orders)
const both = table.join(db.table(customers), orders.customer_id.eq(customers.customer_id)) // WRONG: const both = table.join(db.table(customers), orders.customer_id.eq(customers.id))
console.log(await both.count())
//--- d04 a table that was not joined
const both = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id))
await both.select({ name: customers.name, title: products.title }).show() // WRONG: await both.select({ name: customers.name, title: orders.price }).show()
//--- d05 the far side of a semi join
const known = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "semi")
await known.select({ id: orders.id, name: customers.name }).show() // WRONG: await known.select({ id: orders.id, name: orders.price }).show()
//--- d06 a column of the far side of an anti join
for await (const row of db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id), "anti")) {
  console.log(row.name) // WRONG:   console.log(row.id)
}
//--- d07 typo in a column of the joined table
const both = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id))
await both.select({ name: customers.name, price: orders.price }).orderBy(customers.nmae).show() // WRONG: await both.select({ name: customers.name, price: orders.price }).orderBy(customers.name).show()
//--- d08 the joined table calls it otherwise
const both = db.table(orders).join(db.table(products), orders.quantity.eq(products.sku))
await both.select({ id: orders.id, name: products.name }).show() // WRONG: await both.select({ id: orders.id, name: products.title }).show()
//--- d09 typo on the second name of a table
const other = alias(orders)
const pairs = db.table(orders).join(db.table(other), orders.customer_id.eq(other.customer_id))
await pairs.select({ first: orders.id, second: other.idd }).show() // WRONG: await pairs.select({ first: orders.id, second: other.id }).show()
//--- d10 a column of the joined table asked of this one
const both = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id))
await both.where(orders.vip).select({ id: orders.id }).show() // WRONG: await both.where(customers.vip).select({ id: orders.id }).show()
//--- e01 filtering rows by a total
const table = db.table(orders)
await table.where(orders.price.sum().gt(100)).show() // WRONG: await table.where(orders.price.gt(100)).show()
//--- e02 a total as a new column
const table = db.table(orders)
await table.withColumns({ total: orders.price.sum() }).show() // WRONG: await table.withColumns({ total: orders.price.mul(orders.quantity) }).show()
//--- e03 a total of a total
await db.table(orders).select({ total: orders.price.sum().sum() }).show() // WRONG: await db.table(orders).select({ total: orders.price.sum() }).show()
//--- e04 sorting a table by a total
const table = db.table(orders)
await table.orderBy(count().desc()).show() // WRONG: await table.orderBy(orders.price.desc()).show()
//--- e05 groups of a limit by a total
const table = db.table(orders)
await table.limit(3, { per: orders.price.sum() }).show() // WRONG: await table.limit(3, { per: orders.country }).show()
//--- e06 joining on a total
const table = db.table(orders)
const both = table.join(db.table(customers), count().gt(1)) // WRONG: const both = table.join(db.table(customers), orders.customer_id.eq(customers.id))
console.log(await both.count())
//--- e07 filtering groups before there are any
const table = db.table(orders)
await table.where(count().gt(1)).show() // WRONG: await table.where(orders.quantity.gt(1)).show()
//--- e08 the rows with the largest quantity
const table = db.table(orders)
await table.where(orders.quantity.eq(orders.quantity.max())).show() // WRONG: await table.orderBy(orders.quantity.desc()).limit(1).show()
//--- e09 a share without over()
const table = db.table(orders)
await table.withColumns({ share: orders.price.div(orders.price.sum()) }).show() // WRONG: await table.withColumns({ share: orders.price.div(orders.price.sum().over()) }).show()
//--- e10 a total times a column
const table = db.table(orders)
await table.select({ country: orders.country, revenue: orders.price.sum().mul(orders.quantity) }).show() // WRONG: await table.select({ country: orders.country, revenue: orders.price.mul(orders.quantity).sum() }).show()
//--- f01 typo on a row
for await (const order of db.table(orders)) {
  console.log(order.prise) // WRONG:   console.log(order.price)
}
//--- f02 typo on a row of a shape
const ByCountry = shape({ country: orders.country, revenue: orders.price.sum() })
for await (const row of db.table(orders).select(ByCountry)) {
  console.log(row.revenu) // WRONG:   console.log(row.revenue)
}
//--- f03 a column the answer doesn't have
const ByCountry = shape({ country: orders.country, revenue: orders.price.sum() })
for await (const row of db.table(orders).select(ByCountry)) {
  console.log(row.price) // WRONG:   console.log(row.revenue)
}
//--- f04 typo on a row of named columns
for await (const row of db.table(orders).select({ country: orders.country, revenue: orders.price.sum() })) {
  console.log(row.revenu) // WRONG:   console.log(row.revenue)
}
//--- f05 typo on a new column
for await (const row of db.table(orders).withColumns({ total: orders.price.mul(orders.quantity) })) {
  console.log(row.totl) // WRONG:   console.log(row.total)
}
//--- f06 typo on a joined row
const both = db.table(orders).join(db.table(customers), orders.customer_id.eq(customers.id))
for await (const row of both.select({ name: customers.name, price: orders.price })) {
  console.log(row.nmae) // WRONG:   console.log(row.name)
}
//--- f07 typo on the first row
const found = await db.table(orders).first()
if (found !== null) {
  console.log(found.contry) // WRONG:   console.log(found.country)
}
//--- f08 what load() returns
const loaded = await db.table(orders).load("s3://raw/2026-12-22.csv")
console.log(loaded.file) // WRONG: console.log(loaded.files)
//--- f09 an attribute a row never had
const customer = await db.table(customers).get("c1")
if (customer !== null) {
  console.log(customer.full_name) // WRONG:   console.log(customer.name)
}
//--- f10 a short name for a column
const rows = await db.table(orders).collect()
console.log(rows[0]!.qty) // WRONG: console.log(rows[0]!.quantity)
