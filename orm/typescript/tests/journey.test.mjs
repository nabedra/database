// One program after another over HTTP: create a table, fill it, ask, go through the answer and save it.
import assert from "node:assert/strict"
import { readFileSync } from "node:fs"
import { test } from "node:test"

import {
  LimitExceededError, NotFoundError, ProtocolError, QueryError, TableMembership, UnknownOutcomeError, ValidationError, count, date, decimal, int,
  list, model, rank, record, shape, text, timestamp,
} from "../dist/index.js"
import { OTHER, Refuse, TABLE, localServer, result, table } from "./localServer.mjs"

const orders = model("orders", {
  id: text(), country: text(), price: decimal(12, 2), at: timestamp(), coupon: text().optional(), tags: list(text()),
}, { key: "id" })
const Sales = shape({ country: orders.country, revenue: orders.price.sum(), orders: count() })
const columns = [["id", "text"], ["country", "text"], ["price", "decimal(12,2)"], ["at", "timestamp"], ["coupon", "text?"], ["tags", "list(text)"]]
const salesColumns = [["country", "text"], ["revenue", "decimal(38,2)"], ["orders", "int"]]
const now = "2026-12-22T10:00:00.000000Z"
const one = { id: "a", country: "ES", price: "10.5", at: new Date("2026-12-22T10:00:00Z"), tags: [] }

/** A database whose answers the test prepares by operation. A list gives one after another. */
async function prepared(t) {
  const answers = { "table.create": table("orders", columns), "table.describe": table("orders", columns) }
  const server = await localServer(t, operation => {
    let found = answers[operation]
    if (Array.isArray(found) && operation !== "table.list") found = found.shift()
    if (found instanceof Error) throw found
    return found
  })
  const sent = operation => {
    const [last, payload] = server.seen.at(-1)
    assert.equal(last, operation)
    return payload
  }
  return { ...server, answers, sent, db: server.database() }
}

test("create, insert, ask, iterate and save", async t => {
  const { db, answers, seen, sent } = await prepared(t)
  const table = await db.createTable(orders)
  assert.deepEqual(sent("table.create"), { name: "orders", columns, key: "id", format: "parquet" })
  answers["table.insert_many"] = 2n
  await table.insert(one, { id: "b", country: "PT", price: 3, at: now, coupon: "X", tags: ["new", "gift"] })
  assert.deepEqual(sent("table.insert_many"), { table_id: TABLE, columns: columns.map(([name]) => name), values: [
    ["a", "b"], ["ES", "PT"], ["10.5", "3"], [now, now], [null, "X"], [[], ["new", "gift"]]] })

  const sales = table.where(orders.price.gt(1)).select(Sales).orderBy(Sales.revenue.desc())
  assert.equal(seen.length, 2)  // A question is sent when it is asked, and the table is known.
  const parts = () => [result(salesColumns, [["ES", "PT"], ["10.50", "3.00"], [1n, 1n]], "p2"),
    result(salesColumns, [["FR"], ["1.50"], [9007199254740993n]], "p3"), result(salesColumns, [[], [], []])]
  answers["query.collect"] = parts()
  const found = []
  for await (const row of sales) {
    if (found.length === 0) assert.equal(seen.length, 3)  // The next part is read when the first one ends.
    found.push(row)
  }
  assert.deepEqual(found, [
    { country: "ES", revenue: "10.50", orders: 1n }, { country: "PT", revenue: "3.00", orders: 1n },
    { country: "FR", revenue: "1.50", orders: 9007199254740993n },
  ])
  assert.deepEqual(seen.slice(-2).map(([, payload]) => payload), [{ next: "p2" }, { next: "p3" }])
  answers["query.collect"] = parts()
  assert.deepEqual(await sales.collect(), found)
  answers["query.collect"] = parts()
  for await (const _ of sales) break
  assert.deepEqual(Object.keys(sent("query.collect")), ["plan"])  // Leaving the loop asks for no more.

  Object.assign(answers, { "query.save": { rows: 3n }, "query.count": "3", "query.explain": "reads 1 file" })
  assert.equal(await sales.save("sales", "merge", { job: "2026-12-22" }), 3n)
  const { plan, ...saved } = sent("query.save")
  assert.deepEqual(saved, { name: "sales", mode: "merge", job: "2026-12-22" })
  assert.equal(await sales.count(), 3n)
  assert.deepEqual(sent("query.count"), { plan })
  assert.equal(await sales.explain(), "reads 1 file")

  answers["query.collect"] = result(salesColumns, [["ES"], ["10.50"], [1n]])
  const log = t.mock.method(console, "log", () => {})
  await sales.show()
  log.mock.restore()
  assert.equal(log.mock.calls[0].arguments[0], "country  revenue  orders\n-------  -------  ------\nES         10.50       1")
  answers["query.collect"] = result(salesColumns, [[], [], []])
  assert.equal(await sales.first(), null)
  assert.deepEqual(sent("query.collect").plan.steps.at(-1), { do: "limit", rows: 1 })
})

test("rows by key, files and columns", async t => {
  const { db, answers, seen, sent } = await prepared(t)
  const table = db.table(orders)
  assert.deepEqual(seen, [])
  const wire = { id: "a", country: "ES", price: "10.50", at: now, coupon: null, tags: [] }
  answers["table.get"] = wire
  assert.deepEqual(await table.get("a"), wire)
  assert.deepEqual(seen.map(([operation]) => operation), ["table.describe", "table.get"])
  Object.assign(answers, {
    "table.get": null, "table.update": true, "table.upsert": null, "table.delete": false, "table.drop": null,
    "table.load": { files: 2n, rows: 90n, bad_rows: 1n }, "table.export": { files: 1n, rows: 90n }, "table.add_column": { ...answers["table.describe"], columns },
  })
  assert.equal(await table.get("b"), null)
  assert.equal(await table.update("a", { price: "7.25", coupon: null }), true)
  assert.deepEqual(sent("table.update"), { table_id: TABLE, key: "a", values: { price: "7.25", coupon: null } })
  await table.upsert(one)
  assert.deepEqual(sent("table.upsert").row, { ...wire, price: "10.5" })
  assert.equal(await table.delete("b"), false)
  assert.deepEqual(await table.load("s3://raw/*.csv", { badRows: "skip" }), { files: 2n, rows: 90n, badRows: 1n })
  assert.deepEqual(sent("table.load"), { table_id: TABLE, files: "s3://raw/*.csv", format: "csv", bad_rows: "skip" })
  assert.equal(await table.export("s3://lake/orders"), 90n)
  assert.deepEqual(sent("table.export"), { table_id: TABLE, path: "s3://lake/orders" })
  await table.addColumn(orders.coupon)
  assert.deepEqual(seen.at(-2), ["table.add_column", { table_id: TABLE, column: ["coupon", "text?"] }])
  await table.drop()
  assert.deepEqual(sent("table.drop"), { table_id: TABLE })
})

test("every type goes to the server and comes back", async t => {
  const { db, answers, sent } = await prepared(t)
  const all = model("all", { id: int(), small: int(16), day: date(), place: record({ city: text(), floors: list(int().optional()) }) }, { key: "id" })
  const types = [["id", "int"], ["small", "int16"], ["day", "date"], ["place", "record{city: text, floors: list(int?)}"]]
  answers["table.create"] = table("all", types)
  const made = await db.createTable(all)
  assert.deepEqual(sent("table.create").columns, types)
  answers["table.insert_many"] = 1n
  const row = { id: 9223372036854775807n, small: -7, day: "2026-12-22", place: { city: "Vigo", floors: [1n, null] } }
  await made.insert(row)
  const { values } = sent("table.insert_many")
  assert.equal(values[2][0], "2026-12-22")
  answers["query.collect"] = result(types, [[row.id], [-7n], [row.day], [row.place]])
  assert.deepEqual(await made.collect(), [row])
})

test("tables and files without a model", async t => {
  const { db, answers, sent } = await prepared(t)
  answers["query.collect"] = result(columns.slice(0, 3), [["a"], ["ES"], ["10.50"]])
  const found = await db.table("orders")
  assert.deepEqual((await found.describe()).columns.price, "decimal(12,2)")
  assert.deepEqual(await found.select(s => ({ id: s.id, country: s.country, price: s.price })).collect(), [{ id: "a", country: "ES", price: "10.50" }])
  assert.throws(() => found.where(s => s.contry.eq("ES")), /There is no column "contry" in this step. Did you mean "country"\?/)
  assert.throws(() => found.where(orders.price.gt(5)),
    /orders.price is not in this step, because the table was opened without a model. Write s => s.price\./)
  answers["files.describe"] = { columns: [["country", "text?"], ["day", "date"]] }
  answers["query.collect"] = result([["country", "text?"], ["n", "int"], ["place", "int"]], [["ES", null], [2n, 1n], [1n, 2n]])
  const days = await db.read("s3://raw/*.jsonl")
  assert.deepEqual(sent("files.describe"), { files: "s3://raw/*.jsonl", format: "json" })
  const counted = await days.select(s => ({ country: s.country, n: count() }))
    .withColumns(s => ({ place: rank().over({ orderBy: s.n.desc() }) })).collect()
  assert.deepEqual(counted, [{ country: "ES", n: 2n, place: 1n }, { country: null, n: 1n, place: 2n }])
  assert.deepEqual(sent("query.collect").plan.from,
    { files: "s3://raw/*.jsonl", format: "json", columns: { country: "text?", day: "date" }, bad_rows: "stop" })
})

test("a table created again or changed by others", async t => {
  const { db, answers, sent, database } = await prepared(t)
  const table_ = db.table(orders), gone = () => new Refuse(404, "not_found", "no such table")
  answers["query.count"] = 1n
  await table_.count()
  Object.assign(answers, { "table.describe": table("orders", columns, "id", OTHER), "query.count": [gone(), 7n] })
  assert.equal(await table_.count(), 7n)  // The known ID is gone, so the name is looked up once more.
  assert.deepEqual(sent("query.count").plan.from, { table: OTHER, columns: columns.map(([name]) => name) })
  answers["query.count"] = [gone(), gone()]
  await assert.rejects(table_.count(), NotFoundError)

  answers["query.count"] = 1n
  answers["table.describe"] = table("orders", [["note", "text?"], ...columns.toReversed()])
  await database().table(orders).count()
  assert.deepEqual(sent("query.count").plan.from.columns, columns.map(([name]) => name))
  assert.deepEqual(sent("query.count").plan.steps, [])
  for (const [changed, message] of [
    [columns.slice(0, -1), /The table "orders" has no column "tags", and the model orders does/],
    [[["id", "int"], ...columns.slice(1)], /"id" is an int in the table "orders", and text in the model orders/],
    [[columns[0], ["country", "text?"], ...columns.slice(2)], /"country" can be empty in the table "orders"/],
  ]) {
    answers["table.describe"] = table("orders", changed)
    await assert.rejects(database().table(orders).count(), { name: "ValidationError", message })
  }
})

test("values that don't fit are refused before anything is sent", async t => {
  const { db, answers, seen } = await prepared(t)
  const made = await db.createTable(orders)
  for (const [change, message] of [
    [{ price: 1.555 }, /"price" is decimal\(12,2\), and 1.555 in row 1 doesn't fit/], [{ price: true }, /"price" is a decimal, and row 1 has true/],
    [{ country: null }, /"country" can't be empty in row 1/], [{ at: "yesterday" }, /"at" is a timestamp, and row 1 has "yesterday"/],
    [{ tags: "new" }, /"tags" is a list/], [{ contry: "ES" }, /orders has no column "contry", which row 1 has. Did you mean "country"\?/],
  ]) await assert.rejects(made.insert({ ...one, ...change }), { name: "ValidationError", message })
  await assert.rejects(made.insertMany([one, { ...one, country: "a\ud800" }]),
    { name: "ValidationError", message: /"country" has a text with half a character in it in row 2, which can't be saved/ })
  const shops = db.table(model("orders", { id: text(), at: record({ city: text(), zip: text().optional() }).optional() }, { key: "id" }))
  for (const [at, message] of [
    [new Map([["city", "Vigo"]]), /"at" is a record, and row 1 has an object/], [new Set(), /"at" is a record/], [new Date(0), /"at" is a record/],
    [{ city: "Vigo", zipp: "1" }, /^"at" has no field "zipp"\. Did you mean "zip"\?$/],
  ]) await assert.rejects(shops.insert({ id: "a", at }), { name: "ValidationError", message })
  await assert.rejects(made.insertMany(Array(10_001).fill(one)), LimitExceededError)
  assert.equal(await made.insertMany([]), 0)
  await assert.rejects(made.insert(), { name: "ValidationError", message: "insert() needs a row. Write insert({ ... })." })
  await assert.rejects(made.insert([one]), { name: "ValidationError", message: "insert() takes rows, not a list. Write insertMany(rows)." })
  assert.equal(seen.length, 1)
  answers["table.insert_many"] = 5n
  await assert.rejects(made.insert(one), UnknownOutcomeError)
})

test("answers that break the contract are refused", async t => {
  const { db, answers } = await prepared(t)
  const query = db.table(orders).select({ id: orders.id, price: orders.price })
  const good = [["id", "text"], ["price", "decimal(12,2)"]]
  for (const answer of [
    null, {}, { columns: good }, result(good.slice(0, 1), [["a"]]), result([["x", "text"], good[1]], [["a"], ["1"]]),
    result(good, [["a"], ["1", "2"]]), result(good, [["a"], [null]]), result(good, [["a"], ["x"]]), result(good, [["a"], [1]]),
    result(good, [["a"], ["NaN"]]), result([good[0], ["price", "what"]], [["a"], ["1"]]), { ...result(good, [[], []]), next: 1 },
  ]) {
    answers["query.collect"] = answer
    await assert.rejects(query.collect(), ProtocolError, JSON.stringify(answer))
  }
})

test("OLTP takes the same steps as far as they go", async t => {
  const { answers, seen, database } = await prepared(t)
  const users = model("users", { id: text(), age: int() }, { key: "id" })
  const types = [["id", "text"], ["age", "int"]]
  Object.assign(answers, { "table.create": table("users", types), "query.collect": result(types, [["a"], [36n]]) })
  const db = database("oltp"), made = await db.createTable(users)
  assert.deepEqual(await made.where(users.age.gt(18)).orderBy(users.age.desc()).limit(5).collect(), [{ id: "a", age: 36n }])
  const before = seen.length
  for (const ask of [async () => made.select({ total: users.age.sum() }), async () => made.distinct(), () => db.createTable(orders)]) {
    await assert.rejects(ask, error => error instanceof QueryError && /OLAP/.test(error.message))
  }
  assert.equal(seen.length, before)
})

test("Arrow parts become one stream", async t => {
  const { db, answers, seen } = await prepared(t)
  const query = db.table(orders).select({ n: count() })
  const { about, ...samples } = JSON.parse(readFileSync(new URL("./fixtures/arrow.json", import.meta.url), "utf8"))
  const { first, second, both, other } = Object.fromEntries(Object.entries(samples).map(([name, each]) => [name, Buffer.from(each, "base64")]))
  answers["query.collect"] = [{ arrow: first, next: "p2" }, { arrow: second }]
  assert.deepEqual(Buffer.from(await query.toArrow()), both)
  assert.equal(seen.at(-2)[1].format, "arrow")
  assert.deepEqual(seen.at(-1)[1], { next: "p2" })
  for (const answer of [result([["n", "int"]], [[1n]]), { arrow: first.subarray(0, -8) }, [{ arrow: first, next: "p2" }, { arrow: other }]]) {
    answers["query.collect"] = answer
    await assert.rejects(query.toArrow(), ProtocolError)
  }
})

test("the list of tables is lazy and keeps each table's ID across changes", async t => {
  const { db, answers, seen } = await prepared(t)
  const accounts = "32345678-1234-4234-8234-123456789abc", cursor = "42345678-1234-4234-8234-123456789abc"
  const page = (entries, next) => ({ entries: entries.map(([name, table_id]) => ({ name, table_id })), next })
  const first = page([["accounts", accounts]], cursor), last = page([["orders", TABLE]], null)
  const missing = () => new Refuse(404, "not_found")
  const listed = db.tableMemberships(1)
  assert.deepEqual(seen, [])
  answers["table.list_page"] = [first, page([], OTHER), last]
  assert.deepEqual((await listed.next()).value, new TableMembership("accounts", accounts))
  assert.deepEqual((await listed.next()).value, new TableMembership("orders", TABLE))
  assert.equal((await listed.next()).done, true)
  assert.deepEqual(seen.map(([, payload]) => payload), [{ limit: 1 }, { limit: 1, cursor }, { limit: 1, cursor: OTHER }])
  Object.assign(answers, { "table.list_page": [first, last], "table.describe_id": [missing(), table("orders", columns)] })
  assert.deepEqual((await db.tables()).map(({ name }) => name), ["orders"])
  Object.assign(answers, { "table.list_page": new Refuse(400, "unsupported_operation"), "table.list": [table("orders", columns, "id", OTHER)] })
  assert.equal((await (await db.tables())[0].describe()).id, OTHER)
  answers["table.describe_id"] = table("orders", columns, "id", OTHER)
  await assert.rejects(db.tableById(TABLE), ProtocolError)
  const before = seen.length
  for (const size of [0, 1001, true, 1.5, "1"]) await assert.rejects(db.tableMemberships(size).next(), ValidationError)
  await assert.rejects(db.tableById("bad"), ValidationError)
  assert.equal(seen.length, before)
})
