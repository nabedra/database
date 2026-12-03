import assert from "node:assert/strict"
import { test } from "node:test"
import * as arrow from "apache-arrow"
import { Database, NabedraError, ProtocolError, UnknownOutcomeError, ValidationError, agg, col } from "nabedra"
import { Transport, encodeJson, parseJson } from "../dist/transport.js"

const tableId = "10000000-0000-0000-0000-000000000001"
const runId = "20000000-0000-0000-0000-000000000002"
const streamId = "30000000-0000-0000-0000-000000000003"
const json = "application/json"
const arrowType = "application/vnd.apache.arrow.stream"
const base = {
  id: tableId, name: "sales", key: "id", format: "parquet",
  schema: { id: "utf8", region: "utf8", paid: "bool" }, nullable_columns: ["region"],
  column_ids: { id: 1n, region: 2n, paid: 3n },
}
const evolved = {
  ...base, schema: { ...base.schema, amount: "float64" }, nullable_columns: ["amount", "region"],
  column_ids: { ...base.column_ids, amount: 2n ** 64n - 1n },
}

function fixture(t) {
  const requests = []
  const replies = []
  const batches = []
  function response(status, data, contentType = json) {
    return { status, headers: { "content-type": contentType }, rawHeaders: [],
      body: Buffer.isBuffer(data) ? data : encodeJson(data) }
  }
  t.mock.method(Transport.prototype, "exchange", async (method, route, { body }) => {
    const request = body === undefined ? null : parseJson(body, { integers: "bigint" })
    if (route === "/v1/operations") {
      requests.push([request.operation, request.payload])
      const { value, status } = replies.shift()
      return response(status, { request_id: request.request_id, [status === 200 ? "data" : "error"]: value })
    }
    if (route.endsWith("/capabilities")) {
      return response(200, {
        version: 1, run_id: runId, max_batch_rows: 64, max_batch_bytes: 4096, max_prefetch_batches: 2,
      })
    }
    if (route === "/v1/streams") {
      return response(201, { run_id: runId, stream_id: streamId, expires_at: 1, prefetch_batches: 1 })
    }
    if (method === "DELETE" || batches.length === 0) return response(204, Buffer.alloc(0))
    return response(200, ...batches.shift())
  })
  const db = new Database({ url: "http://example.test", token: "fixture", mode: "olap", readRetries: 2 })
  t.after(() => db.close())
  return { db, requests, batches, reply: (value, status = 200) => replies.push({ value, status }) }
}

test("OLAP creation and DDL return descriptor snapshots and nullable writes retain field presence", async t => {
  const { db, requests, reply } = fixture(t)
  reply(base)
  const original = await db.createTable("sales", { id: String, region: String, paid: Boolean }, "id",
    { nullableColumns: ["region"] })
  assert.deepEqual(requests.at(-1), ["table.create", {
    name: "sales", key: "id", format: "parquet", schema: base.schema, nullable_columns: ["region"],
  }])
  reply(evolved)
  const table = await original.addColumn("amount", Number)
  assert.deepEqual(requests.at(-1), ["table.add_column", { table_id: tableId, column: "amount", type: "float64" }])
  assert.equal(Object.hasOwn(original.schema, "amount"), false)
  assert.deepEqual(new Set(table.nullableColumns), new Set(["amount", "region"]))
  assert.equal(table.columnIds.amount, 2n ** 64n - 1n)
  delete table.columnIds.id
  assert.equal(table.columnIds.id, 1n)

  for (const values of [{}, { amount: null }, { amount: 0 }]) {
    reply(true)
    assert.equal(await table.update("s1", values), true)
    assert.deepEqual(requests.at(-1), ["table.update", { table_id: tableId, key: "s1", values }])
  }
  const sparse = { id: "s1", paid: false }
  reply(null)
  await table.insert(sparse)
  assert.deepEqual(requests.at(-1)[1].row, sparse)
  reply(1n)
  assert.equal(await table.insertMany([{ ...sparse, region: null }]), 1)
  assert.deepEqual(requests.at(-1)[1].rows, [{ ...sparse, region: null }])
  reply({ ...sparse, region: null })
  assert.deepEqual(await table.get("s1"), { ...sparse, region: null, amount: null })
  assert.throws(() => table.update("s1", { paid: null }), ValidationError)
  assert.throws(() => table.insert({ id: "s1" }), ValidationError)
  assert.throws(() => table.dropColumn("id"), ValidationError)

  reply(base)
  const dropped = await table.dropColumn("amount")
  assert.deepEqual(requests.at(-1), ["table.drop_column", { table_id: tableId, column: "amount" }])
  assert.equal(Object.hasOwn(table.schema, "amount"), true)
  assert.equal(Object.hasOwn(dropped.schema, "amount"), false)
  reply({ ...evolved, id: runId })
  await assert.rejects(dropped.addColumn("amount", Number), UnknownOutcomeError)
})

test("legacy descriptors keep required columns and creation omits empty nullability metadata", async t => {
  const { db, requests, reply } = fixture(t)
  const { column_ids, nullable_columns, ...legacy } = base
  reply(legacy)
  const table = await db.createTable("sales", { id: String, region: String, paid: Boolean }, "id")
  assert.equal(Object.hasOwn(requests.at(-1)[1], "nullable_columns"), false)
  assert.deepEqual(table.nullableColumns, [])
  assert.deepEqual(table.columnIds, {})
  assert.throws(() => table.update("s1", { region: null }), ValidationError)
  reply({ id: "s1", paid: false })
  await assert.rejects(table.get("s1"), ProtocolError)
})

test("null predicates and COUNT(column) encode correctly and nullable aggregate responses keep their types", async t => {
  const { db, requests, reply } = fixture(t)
  reply(evolved)
  const table = await db.table("sales")
  reply([{ region: null }, {}])
  const projected = table.where(col("region").isNull().and(col("amount").isNotNull().not())).select("region")
  assert.deepEqual(await projected.collect(), [{ region: null }, { region: null }])
  assert.deepEqual(requests.at(-1)[1].query.filter, {
    op: "and", args: [{ op: "is_null", column: "region" }, { op: "not", arg: { op: "is_not_null", column: "amount" } }],
  })

  const result = { region: null, rows: 2n, paid: 2n, filled: 0n, total: null, average: null, maximum: null }
  reply([{ ...result, rows: "2", paid: "2", filled: "0" }])
  const stats = table.groupBy("region").aggregate({
    rows: agg.count(), paid: agg.count("paid"), filled: agg.count("amount"),
    total: agg.sum("amount"), average: agg.avg("amount"), maximum: agg.max("amount"),
  })
  assert.deepEqual(await stats.collect(), [result])
  assert.deepEqual(requests.at(-1)[1].query.aggregates.slice(0, 3), [
    { name: "rows", fn: "count", column: null },
    { name: "paid", fn: "count", column: "paid" },
    { name: "filled", fn: "count", column: "amount" },
  ])
  reply([{ ...result, rows: "2", paid: "2", filled: null }])
  await assert.rejects(stats.collect(), ProtocolError)
  const totals = { filled: 0n, total: null }
  reply([{ ...totals, filled: "0" }])
  assert.deepEqual(await table.aggregate({ filled: agg.count("amount"), total: agg.sum("amount") }).collect(), [totals])
  for (const malformed of [
    { ...evolved, nullable_columns: ["id"] }, { ...evolved, column_ids: { id: 1n } },
    { ...evolved, column_ids: { ...evolved.column_ids, region: 1n } },
    { ...evolved, column_ids: { ...evolved.column_ids, amount: 2n ** 64n } },
  ]) {
    reply(malformed)
    await assert.rejects(db.table("sales"), ProtocolError)
  }
  reply({ code: "unsupported_operation", message: "OLAP only", outcome: "not_applied" }, 400)
  await assert.rejects(table.dropColumn("amount"), error => error instanceof NabedraError && error.outcome === "not_applied")
})

test("nullable JSON streams materialize sparse cells", async t => {
  const { db, batches, reply } = fixture(t)
  reply(evolved)
  const table = await db.table("sales")
  batches.push([Buffer.from('{"rows":[{},{"amount":null},{"amount":0.0}]}'), json])
  const result = await Array.fromAsync(table.query().select("amount").stream())
  assert.deepEqual(result, [[{ amount: null }, { amount: null }, { amount: 0 }]])
})

test("nullable Arrow streams accept validity bitmaps and still reject nonfinite values", async t => {
  const { db, batches, reply } = fixture(t)
  reply(evolved)
  const table = await db.table("sales")
  const query = table.query().select("amount")
  function ipc(values) {
    const type = new arrow.Float64()
    const input = arrow.tableFromArrays({ amount: arrow.vectorFromArray(values, type) })
    const schema = new arrow.Schema([new arrow.Field("amount", type, true)])
    const record = new arrow.RecordBatch(schema, input.batches[0].data)
    return Buffer.from(arrow.tableToIPC(new arrow.Table(schema, [record]), "stream"))
  }
  for (const values of [[null, 1], [null, null]]) {
    batches.push([ipc(values), arrowType])
    const [batch] = await Array.fromAsync(query.stream({ format: "arrow" }))
    assert.deepEqual([...batch.getChild("amount")], values)
  }
  batches.push([ipc([null, Infinity]), arrowType])
  await assert.rejects(Array.fromAsync(query.stream({ format: "arrow" })), ProtocolError)
})
