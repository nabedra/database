import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { once } from "node:events"
import { createServer } from "node:http"
import { test } from "node:test"
import { Database, OverloadedError, StorageError, TransportError, UnknownOutcomeError, ValidationError } from "nabedra"
import { raiseResponseError } from "../dist/streamTransport.js"

const tableId = "12345678-1234-4234-8234-123456789abc"
const descriptor = { id: tableId, name: "users", schema: { id: "utf8", age: "int64" }, key: "id", format: "parquet" }
const unknown = [503, { code: "outcome_unknown", message: "result unavailable", outcome: "unknown" }]
const unknownStorage = [503, { code: "storage_unavailable", message: "store slow", outcome: "unknown" }]

async function peer(t) {
  const state = { seen: [], replies: [], fallback: descriptor }
  const server = createServer(async (request, response) => {
    const chunks = []
    for await (const chunk of request) chunks.push(chunk)
    const raw = Buffer.concat(chunks).toString("utf8")
    const value = raw ? JSON.parse(raw) : null
    state.seen.push({ path: request.url, value })
    const requestId = value?.request_id ?? request.url.split("/").at(-1)
    const [status, reply, delay] = state.replies.shift() ?? [200, state.fallback]
    if (delay) await new Promise(resolve => setTimeout(resolve, delay * 1000))
    if (response.destroyed) return
    const body = JSON.stringify(status === 200 || status === 202
      ? { request_id: requestId, data: reply } : { request_id: requestId, error: reply })
    response.writeHead(status, { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) })
    response.end(body)
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  t.after(() => new Promise(resolve => server.close(resolve)))
  state.url = `http://127.0.0.1:${server.address().port}`
  state.table = async (options = {}) => {
    const db = new Database({ url: state.url, token: "test", mode: "olap", ...options })
    t.after(() => db.close())
    const users = await db.table("users")
    state.seen.length = 0
    return { db, users }
  }
  return state
}

test("a read without a result is a retryable TransportError", async t => {
  const fixture = await peer(t)
  const { users } = await fixture.table()
  const reads = {
    "table.get": () => users.get("ada"), "query.count": () => users.query().count(),
    "query.collect": () => users.query().collect(), "query.explain": () => users.query().explain(),
  }
  for (const [operation, read] of Object.entries(reads)) {
    fixture.replies.push(unknown)
    await assert.rejects(read(), error => {
      assert.ok(error instanceof TransportError && !(error instanceof UnknownOutcomeError), operation)
      assert.deepEqual([error.code, error.statusCode, error.outcome], ["outcome_unknown", 503, "not_applied"])
      assert.equal(error.requestId, fixture.seen.at(-1).value.request_id)
      assert.equal(fixture.seen.at(-1).value.operation, operation)
      assert.match(error.message, /retry/)
      return true
    })
  }
  fixture.replies.push(unknownStorage)
  await assert.rejects(users.query().count(), error => error instanceof StorageError && error.outcome === "not_applied")
})

test("a mutation keeps its unknown outcome and request ID", async t => {
  const fixture = await peer(t)
  const { users } = await fixture.table()
  const mutations = {
    "table.insert": () => users.insert({ id: "ada", age: 36n }),
    "table.insert_many": () => users.insertMany([{ id: "ada", age: 36n }]),
    "table.delete": () => users.delete("ada"),
  }
  for (const [operation, mutate] of Object.entries(mutations)) {
    for (const reply of [unknown, unknownStorage]) {
      fixture.replies.push(reply)
      await assert.rejects(mutate(), error => {
        assert.ok(error instanceof UnknownOutcomeError, operation)
        assert.deepEqual([error.code, error.statusCode, error.outcome], [reply[1].code, 503, "unknown"])
        assert.equal(error.requestId, fixture.seen.at(-1).value.request_id)
        return true
      })
    }
  }
})

test("receipt reads and read submissions are TransportErrors", async t => {
  const fixture = await peer(t)
  const { db, users } = await fixture.table()
  const runId = randomUUID()
  const requestId = randomUUID()
  fixture.replies.push(unknown)
  await assert.rejects(db.receipt(runId, requestId),
    error => error instanceof TransportError && error.requestId === requestId && error.outcome === "not_applied")
  const query = { select: null, filter: null, group_by: null, aggregates: null, order_by: null, limit: null }
  fixture.replies.push(unknown)
  await assert.rejects(db.submit("query.count", { table_id: users.id, query }, { requestId }),
    error => error instanceof TransportError && !(error instanceof UnknownOutcomeError))
  fixture.replies.push(unknown)
  await assert.rejects(db.submit("table.delete", { table_id: users.id, key: "ada" }, { requestId }),
    error => error instanceof UnknownOutcomeError && error.requestId === requestId)
})

test("stream errors are reads", () => {
  const body = Buffer.from(JSON.stringify({ request_id: null, error: unknown[1] }))
  assert.throws(() => raiseResponseError(503, "application/json", body, "r-1"),
    error => error instanceof TransportError && error.code === "outcome_unknown" && error.outcome === "not_applied")
})

test("readRetries resend reads only", async t => {
  const fixture = await peer(t)
  const { users } = await fixture.table({ readRetries: 3 })
  fixture.replies.push(unknown, [429, { code: "overloaded", message: "busy", outcome: "not_applied" }])
  fixture.fallback = 7
  assert.equal(await users.query().count(), 7n)
  assert.equal(fixture.seen.length, 3)
  assert.equal(new Set(fixture.seen.map(({ value }) => value.request_id)).size, 3)
  fixture.seen.length = 0
  fixture.replies.push(unknown, unknown, unknown, unknown)
  await assert.rejects(users.query().count(), TransportError)
  assert.equal(fixture.seen.length, 4)
  fixture.seen.length = 0
  fixture.replies.length = 0
  fixture.replies.push(unknown)
  await assert.rejects(users.insert({ id: "ada", age: 36n }), UnknownOutcomeError)
  assert.equal(fixture.seen.length, 1)
  fixture.seen.length = 0
  fixture.replies.push([404, { code: "not_found", message: "gone", outcome: "not_applied" }])
  await assert.rejects(users.query().count())
  assert.equal(fixture.seen.length, 1)
})

test("readRetries share one deadline", async t => {
  const fixture = await peer(t)
  const { users } = await fixture.table({ readRetries: 1, timeout: 0.5 })
  fixture.replies.push([...unknown, 0.3], [200, 7, 0.35])
  const started = performance.now()
  await assert.rejects(users.query().count(), TransportError)
  assert.ok(performance.now() - started < 650, `${performance.now() - started} ms`)
  assert.equal(fixture.seen.length, 2)
})

test("writes are sent once with readRetries", async t => {
  const fixture = await peer(t)
  const { db, users } = await fixture.table({ readRetries: 5 })
  const writes = {
    "table.create": () => db.createTable("other", { id: String }, "id"),
    "table.drop": () => users.drop(),
    "table.insert": () => users.insert({ id: "ada", age: 36n }),
    "table.insert_many": () => users.insertMany([{ id: "ada", age: 36n }]),
    "table.update": () => users.update("ada", { age: 37n }),
    "table.upsert": () => users.upsert({ id: "ada", age: 36n }),
    "table.delete": () => users.delete("ada"),
  }
  const replies = [
    [[429, { code: "overloaded", message: "busy", outcome: "not_applied" }], OverloadedError],
    [[503, { code: "storage_unavailable", message: "down", outcome: "not_applied" }], StorageError],
    [unknown, UnknownOutcomeError],
  ]
  for (const [operation, write] of Object.entries(writes)) {
    for (const [reply, expected] of replies) {
      fixture.seen.length = 0
      fixture.replies.splice(0, Infinity, reply, reply)
      await assert.rejects(write(), expected, `${operation} ${reply[1].code}`)
      assert.deepEqual(fixture.seen.map(({ value }) => value.operation), [operation])
    }
  }
  fixture.replies.length = 0
})

test("readRetries default to none and are bounded", async t => {
  const fixture = await peer(t)
  const { users } = await fixture.table()
  fixture.replies.push(unknown, unknown)
  await assert.rejects(users.query().count(), TransportError)
  assert.equal(fixture.seen.length, 1)
  for (const bad of [-1, 11, 1.5, true, "2", NaN]) {
    assert.throws(() => new Database({ url: fixture.url, token: "test", readRetries: bad }), ValidationError, String(bad))
  }
})
