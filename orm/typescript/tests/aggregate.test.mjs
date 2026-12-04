import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { once } from "node:events"
import { createServer } from "node:http"
import { test } from "node:test"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"
import { Database, LimitExceededError, ProtocolError, ValidationError, agg, col } from "nabedra"
import { parseJson } from "../dist/transport.js"

const tableId = "12345678-1234-4234-8234-123456789abc"
const schema = { id: "utf8", country: "utf8", status: "utf8", amount: "float64", quantity: "int64", paid: "bool" }
// The JSON example of plans/olap-aggregates.md, "Wire contract".
const designWire = {
  select: null,
  filter: { op: "gt", column: "amount", value: 0 },
  group_by: ["country", "status"],
  aggregates: [
    { name: "revenue", fn: "sum", column: "amount" },
    { name: "orders", fn: "count", column: null },
    { name: "avg_amount", fn: "avg", column: "amount" },
  ],
  order_by: { column: "revenue", desc: true },
  limit: 20n,
}
const designBody = '"query":{"select":null,"filter":{"op":"gt","column":"amount","value":0.0},'
  + '"group_by":["country","status"],"aggregates":[{"name":"revenue","fn":"sum","column":"amount"},'
  + '{"name":"orders","fn":"count","column":null},{"name":"avg_amount","fn":"avg","column":"amount"}],'
  + '"order_by":{"column":"revenue","desc":true},"limit":20}'

async function fixture(t) {
  const requests = []
  const state = { reply: null, status: 200 }
  const server = createServer(async (request, response) => {
    const chunks = []
    for await (const chunk of request) chunks.push(chunk)
    const raw = Buffer.concat(chunks).toString("utf8")
    const { request_id: requestId, operation, payload } = parseJson(raw, { integers: "bigint" })
    requests.push({ operation, payload, raw })
    const data = operation === "table.describe"
      ? JSON.stringify({ id: tableId, name: "orders", schema, key: "id", format: "parquet" })
      : state.reply
    const body = state.status === 200 || operation === "table.describe"
      ? `{"request_id":"${requestId}","data":${data}}`
      : `{"request_id":"${requestId}","error":${data}}`
    const status = operation === "table.describe" ? 200 : state.status
    response.writeHead(status, { "content-type": "application/json", "content-length": Buffer.byteLength(body) })
    response.end(body)
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  const url = `http://127.0.0.1:${server.address().port}`
  const db = new Database({ url, token: "test", mode: "olap" })
  t.after(async () => {
    db.close()
    server.close()
    await once(server, "close")
  })
  const orders = await db.table("orders")
  requests.length = 0
  const reply = (data, status = 200) => {
    state.reply = data
    state.status = status
  }
  return { orders, requests, reply, url, db }
}

test("bound column queries send the same requests and decode the same results as string queries", async t => {
  const { orders, requests, reply, db } = await fixture(t)
  const { country, paid, amount, quantity, id } = orders.columns
  const filter = paid.eq(true).and(amount.isNotNull())
  const freeFilter = col("paid").eq(true).and(col("amount").isNotNull())
  reply('[{"id":"o-1","amount":7.0}]')
  const projected = await orders.where(filter).select(id, "amount").orderBy(amount, true).collect()
  assert.deepEqual(projected, [{ id: "o-1", amount: 7 }])
  assert.deepEqual(projected, await orders.where(freeFilter).select("id", "amount").orderBy("amount", true).collect())
  assert.deepEqual(requests[0].payload, requests[1].payload)

  const bound = orders.groupBy(country, "paid").where(filter).aggregate({
    values: quantity.count(), rows: agg.count(), revenue: amount.sum(), mean: quantity.avg(),
    first: id.min(), top: amount.max(),
  }).orderBy(country)
  const free = orders.groupBy("country", "paid").where(freeFilter).aggregate({
    values: agg.count("quantity"), rows: agg.count(), revenue: agg.sum("amount"), mean: agg.avg("quantity"),
    first: agg.min("id"), top: agg.max("amount"),
  }).orderBy("country")
  reply('[{"country":"ES","paid":true,"values":"2","rows":"3","revenue":10.5,"mean":4.5,"first":"o-1","top":7.0}]')
  assert.deepEqual(await bound.collect(), await free.collect())
  assert.deepEqual(requests[2].payload, requests[3].payload)
  reply('"1"')
  assert.equal(await bound.count(), 1n)
  assert.equal(requests[4].operation, "query.count")
  assert.deepEqual(requests[4].payload, requests[3].payload)

  const sameName = orders.groupBy(country).aggregate({ amount: amount.sum() })
  assert.throws(() => sameName.orderBy(amount).collect(), /must be a groupBy column/)
  assert.equal(await sameName.orderBy("amount").count(), 1n)

  const foreign = (await db.table("orders")).columns
  const before = requests.length
  for (const build of [
    () => orders.where(filter.or(foreign.paid.eq(false).not())),
    () => orders.query().select(foreign.id),
    () => orders.groupBy(foreign.country),
    () => orders.query().orderBy(foreign.amount),
    () => orders.aggregate({ total: foreign.amount.sum() }),
  ]) assert.throws(build, /different table handle/)
  assert.throws(() => orders.aggregate({ bad: paid.min() }), ValidationError)
  assert.throws(() => orders.query().select(id, "id"), ValidationError)
  assert.throws(() => orders.groupBy(country, "country"), ValidationError)
  assert.equal(requests.length, before)
})

function designQuery(orders) {
  return orders.where(col("amount").gt(0))
    .groupBy("country", "status")
    .aggregate({ revenue: agg.sum("amount"), orders: agg.count(), avg_amount: agg.avg("amount") })
    .orderBy("revenue", true)
    .limit(20)
}

function wireOf(query, requests) {
  // Terminal calls send the query; explain is the cheapest one to fake.
  return query.explain().then(() => requests.pop().payload.query)
}

test("builders return new queries, replace settings and send nothing", async t => {
  const { orders, requests, reply } = await fixture(t)
  reply('"plan"')
  const base = orders.query()
  const grouped = base.groupBy("country")
  const aggregated = grouped.aggregate({ orders: agg.count() })
  assert.notEqual(grouped, base)
  assert.notEqual(aggregated, grouped)
  assert.ok(Object.isFrozen(aggregated))
  assert.equal(requests.length, 0)
  assert.deepEqual((await wireOf(base, requests)).group_by, null)
  assert.deepEqual((await wireOf(aggregated.groupBy("status"), requests)).group_by, ["status"])
  assert.deepEqual((await wireOf(aggregated, requests)).group_by, ["country"])
  assert.deepEqual((await wireOf(aggregated.aggregate({ revenue: agg.sum("amount") }), requests)).aggregates,
    [{ name: "revenue", fn: "sum", column: "amount" }])
  assert.deepEqual((await wireOf(aggregated, requests)).aggregates, [{ name: "orders", fn: "count", column: null }])
  assert.deepEqual(await wireOf(orders.groupBy("country").aggregate({ orders: agg.count() }), requests),
    await wireOf(aggregated, requests))
  assert.equal((await wireOf(orders.aggregate({ orders: agg.count() }), requests)).group_by, null)
})

test("the wire matches the design example in any builder order", async t => {
  const { orders, requests, reply } = await fixture(t)
  reply("[]")
  await designQuery(orders).collect()
  const sent = requests.pop()
  assert.equal(sent.operation, "query.collect")
  assert.deepEqual(sent.payload, { table_id: tableId, query: designWire })
  assert.ok(sent.raw.includes(designBody), sent.raw)
  const steps = [
    q => q.where(col("amount").gt(0)),
    q => q.groupBy("country", "status"),
    q => q.aggregate({ revenue: agg.sum("amount"), orders: agg.count(), avg_amount: agg.avg("amount") }),
    q => q.orderBy("revenue", true),
    q => q.limit(20),
  ]
  const permutations = items => items.length <= 1 ? [items]
    : items.flatMap((item, index) => permutations(items.filter((_, other) => other !== index)).map(rest => [item, ...rest]))
  reply('"plan"')
  for (const order of permutations(steps)) {
    const query = order.reduce((current, step) => step(current), orders.query())
    await query.explain()
    assert.ok(requests.pop().raw.includes(designBody))
  }
})

test("terminal calls check settings that span builders and send nothing", async t => {
  const { orders, requests, reply } = await fixture(t)
  const grouped = orders.groupBy("country")
  const aggregated = grouped.aggregate({ revenue: agg.sum("amount") })
  const invalid = [
    ["groupBy requires aggregate", grouped],
    ["select cannot be combined with aggregate", aggregated.select("country")],
    ["Aggregate name 'country' is also a groupBy column", orders.aggregate({ country: agg.count() }).groupBy("country")],
    ["orderBy column 'amount' must be a groupBy column or an aggregate name", aggregated.orderBy("amount")],
    ["orderBy column 'profit' must be a groupBy column or an aggregate name", aggregated.orderBy("profit")],
    ["Unknown column 'revenue'", orders.query().orderBy("revenue")],
  ]
  for (const [message, query] of invalid) {
    for (const terminal of ["collect", "count", "explain"]) {
      assert.throws(() => query[terminal](), error => error instanceof ValidationError && error.message.includes(message),
        `${terminal}: ${message}`)
    }
  }
  for (const query of [aggregated, grouped, orders.aggregate({ orders: agg.count() })]) {
    assert.throws(() => query.stream(), /cannot be streamed; use collect/)
    assert.throws(() => query.streamSnapshot({ shards: 2 }), /cannot be streamed; use collect/)
  }
  assert.equal(requests.length, 0)
  reply('"plan"')
  const fixed = orders.aggregate({ country: agg.count() }).groupBy("country").aggregate({ n: agg.count() })
  assert.deepEqual((await wireOf(fixed, requests)).aggregates, [{ name: "n", fn: "count", column: null }])
  assert.deepEqual((await wireOf(aggregated.orderBy("country"), requests)).order_by, { column: "country", desc: false })
  const early = orders.query().orderBy("revenue", true).aggregate({ revenue: agg.sum("amount") })
  assert.deepEqual((await wireOf(early, requests)).order_by, { column: "revenue", desc: true })
})

test("grouped rows decode with exact types in request order", async t => {
  const { orders, requests, reply } = await fixture(t)
  const query = orders.groupBy("country", "paid").aggregate({
    orders: agg.count(), units: agg.sum("quantity"), revenue: agg.sum("amount"), mean: agg.avg("quantity"),
    first: agg.min("id"), top: agg.max("amount"),
  })
  const row = '"country":"ES","paid":true,"orders":"2","units":9223372036854775807,"revenue":10.5,"mean":4.5,'
    + '"first":"o-1","top":7.0'
  reply(`[{"top":7.0,"first":"o-1","mean":4.5,"revenue":10.5,"units":9223372036854775807,"orders":"2","paid":true,"country":"ES"}]`)
  const rows = await query.collect()
  assert.deepEqual(rows, [{ country: "ES", paid: true, orders: 2n, units: 9223372036854775807n, revenue: 10.5, mean: 4.5,
    first: "o-1", top: 7 }])
  assert.deepEqual(Object.keys(rows[0]), ["country", "paid", "orders", "units", "revenue", "mean", "first", "top"])
  const bad = [
    row.replace("9223372036854775807", "9223372036854775808"), row.replace('"orders":"2"', '"orders":2.0'),
    row.replace('"mean":4.5', '"mean":4'), row.replace('"top":7.0', '"top":7'), row.replace('"o-1"', "1"),
    row.replace('"paid":true', '"paid":1'), row.replace('"mean":4.5', '"mean":null'), row.replace('"o-1"', "null"),
    row.replace('"orders":"2"', '"orders":null'), row.replace(',"top":7.0', ""), row + ',"extra":1',
  ]
  for (const item of bad) {
    reply(`[{${item}}]`)
    await assert.rejects(query.collect(), ProtocolError, item)
  }
  reply(`[{${row}},{${row}},{${row}}]`)
  await assert.rejects(query.limit(2).collect(), ProtocolError)
  reply('"3"')
  assert.equal(await query.count(), 3n)
  const counted = requests.at(-1)
  assert.equal(counted.operation, "query.count")
  assert.deepEqual(counted.payload.query.group_by, ["country", "paid"])
  reply('"aggregate country, paid"')
  assert.equal(await query.explain(), "aggregate country, paid")
  assert.equal(requests.at(-1).payload.query.aggregates.length, 6)
})

test("the single row without groupBy may hold null avg, min and max", async t => {
  const { orders, reply } = await fixture(t)
  const query = orders.aggregate({
    orders: agg.count(), units: agg.sum("quantity"), revenue: agg.sum("amount"), mean: agg.avg("amount"),
    first: agg.min("id"), top: agg.max("quantity"),
  })
  const empty = '{"orders":"0","units":0,"revenue":0.0,"mean":null,"first":null,"top":null}'
  reply(`[${empty}]`)
  assert.deepEqual(await query.collect(),
    [{ orders: 0n, units: 0n, revenue: 0, mean: null, first: null, top: null }])
  reply(`[${empty.replace('"units":0,"revenue":0.0', '"units":null,"revenue":null')}]`)
  assert.deepEqual(await query.collect(),
    [{ orders: 0n, units: null, revenue: null, mean: null, first: null, top: null }])
  reply('[{"orders":"3","units":-5,"revenue":1.25,"mean":0.5,"first":"a","top":9}]')
  assert.deepEqual(await query.collect(), [{ orders: 3n, units: -5n, revenue: 1.25, mean: 0.5, first: "a", top: 9n }])
  for (const bad of ["[]", `[${empty},${empty}]`, `[${empty.replace('"orders":"0"', '"orders":null')}]`,
    `[${empty.replace('"revenue":0.0', '"revenue":0')}]`,
    `[${empty.replace('"units":0', '"units":0.0')}]`]) {
    reply(bad)
    await assert.rejects(query.collect(), ProtocolError, bad)
  }
  reply("[]")
  assert.deepEqual(await query.limit(0).collect(), [])
  assert.deepEqual(await query.limit(0n).collect(), [])
  reply('"1"')
  assert.equal(await query.count(), 1n)
})

test("server errors keep their meaning", async t => {
  const { orders, reply } = await fixture(t)
  const query = designQuery(orders)
  reply('{"code":"validation_error","message":"order_by must name an aggregate output column","outcome":"not_applied"}', 400)
  await assert.rejects(query.collect(), error => error instanceof ValidationError && error.code === "validation_error"
    && error.statusCode === 400)
  reply('{"code":"limit_exceeded","message":"sum exceeds int64","outcome":"not_applied"}', 413)
  await assert.rejects(query.collect(), error => error instanceof LimitExceededError && error.message === "sum exceeds int64")
})

test("Python sends the same aggregate requests", { skip: !process.env.NABEDRA_TEST_PYTHON }, async t => {
  const { orders, requests, reply, url } = await fixture(t)
  reply('"plan"')
  const { paid, country, amount } = orders.columns
  const typescript = [
    designQuery(orders),
    orders.aggregate({ orders: agg.count(), low: agg.min("id"), high: agg.max("quantity") }),
    orders.where({ paid: true }).aggregate({ n: agg.count() }).groupBy("paid", "country").orderBy("country").limit(0),
    orders.where(paid.eq(true)).groupBy(country)
      .aggregate({ n: amount.count(), total: amount.sum(), mean: amount.avg(), low: amount.min(), high: amount.max() })
      .orderBy(country),
  ]
  for (const query of typescript) await query.explain()
  const expected = requests.splice(0).map(({ payload }) => payload)
  const workload = `
import sys
from nabedra import Database, agg, col
orders = Database(url=sys.argv[1], token="test", mode="olap").table("orders")
c = orders.columns
queries = [
    orders.where(col("amount") > 0.0).group_by("country", "status")
    .aggregate(revenue=agg.sum("amount"), orders=agg.count(), avg_amount=agg.avg("amount"))
    .order_by("revenue", desc=True).limit(20),
    orders.aggregate(orders=agg.count(), low=agg.min("id"), high=agg.max("quantity")),
    orders.where(paid=True).aggregate(n=agg.count()).group_by("paid", "country").order_by("country").limit(0),
    orders.where(c.paid == True).group_by(c.country)
    .aggregate(n=c.amount.count(), total=c.amount.sum(), mean=c.amount.avg(), low=c.amount.min(), high=c.amount.max())
    .order_by(c.country),
]
for query in queries:
    assert query.explain() == "plan"
`
  await promisify(execFile)(process.env.NABEDRA_TEST_PYTHON, ["-c", workload, url], {
    env: { ...process.env, PYTHONPATH: fileURLToPath(new URL("../../python/src/", import.meta.url)) },
    timeout: 15_000,
  })
  assert.deepEqual(requests.filter(({ operation }) => operation === "query.explain").map(({ payload }) => payload), expected)
})
