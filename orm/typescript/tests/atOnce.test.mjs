// Many requests at once, and work that is cancelled. tests/test_async.py has the same for Python.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import http from "node:http"
import { test } from "node:test"
import { setTimeout as sleep } from "node:timers/promises"
import { Database, QueryError, TransportError, UnknownOutcomeError, ValidationError, int, model, text } from "../dist/index.js"
import { TABLE, localServer, table } from "./localServer.mjs"

const users = model("users", { id: int(), name: text() }, { key: "id" })
const columns = [["id", "int"], ["name", "text"]]

async function server(t) {
  const state = { busy: 0, most: 0, open: Promise.resolve(), go() {} }
  state.hold = () => { state.open = new Promise(resolve => { state.go = resolve }) }
  const made = await localServer(t, async (operation, payload) => {
    if (operation === "table.describe") return table("users", columns)
    state.most = Math.max(state.most, ++state.busy)
    await sleep(2)
    await state.open
    state.busy--
    if (operation === "table.get") return { id: payload.key, name: `n${payload.key}` }
    return operation === "table.insert_many" ? 1 : null
  })
  return { ...made, state }
}
const numbers = count => Array.from({ length: count }, (_, at) => at)

test("a thousand requests share connections", async t => {
  const { seen, state, database } = await server(t)
  const db = database()
  const found = await Promise.all(numbers(1000).map(id => db.table(users).get(id)))
  assert.deepEqual(found.map(row => ({ ...row })), numbers(1000).map(id => ({ id: BigInt(id), name: `n${id}` })))
  assert.equal(seen.filter(([operation]) => operation === "table.describe").length, 1)
  assert.ok(state.most > 1 && state.most <= 24, String(state.most))
})

test("a signal stops half of the requests, and the database stays usable", async t => {
  const { seen, state, database } = await server(t)
  const db = database()
  await db.table(users).get(0)
  state.hold()
  const control = new AbortController()
  const mine = db.withSignal(control.signal)
  assert.equal(mine.mode, "olap")
  const asked = numbers(400).map(id => (id % 2 ? db : mine).table(users).get(id))
  const stopped = Promise.allSettled(asked.filter((_, id) => id % 2 === 0))
  await sleep(100)
  const reason = new Error("the user went away")
  const started = performance.now()
  control.abort(reason)
  assert.ok((await stopped).every(each => each.reason === reason))
  assert.ok(performance.now() - started < 300)
  state.go()
  assert.deepEqual((await Promise.all(asked.filter((_, id) => id % 2))).map(row => Number(row.id)), numbers(400).filter(id => id % 2))
  assert.equal((await db.table(users).get(7)).name, "n7")
  const before = seen.length
  await assert.rejects(mine.table(users).count(), error => error === reason)
  await assert.rejects(mine.table("users"), error => error === reason)
  assert.ok(seen.length <= before + 1)
  assert.throws(() => db.withSignal(control), ValidationError)
  assert.throws(() => db.table(users).union(mine.table(users)), QueryError)
})

test("a cancelled write says whether it was sent", async t => {
  const { seen, state, database } = await server(t)
  const db = database()
  await db.table(users).get(0)
  state.hold()
  const control = new AbortController()
  const mine = db.withSignal(control.signal).table(users)
  const asked = Promise.allSettled(numbers(40).map(id => mine.insert({ id, name: "new" })))
  await sleep(100)
  const sent = new Set(seen.slice(2).map(([, payload]) => payload.values[0][0]))
  assert.equal(sent.size, 24)
  control.abort()
  for (const [id, { reason }] of (await asked).entries()) {
    if (!sent.has(id)) assert.equal(reason, control.signal.reason)
    else {
      assert.ok(reason instanceof UnknownOutcomeError && reason.requestId !== null)
      assert.equal(reason.cause, control.signal.reason)
    }
  }
  state.go()
  await sleep(100)
  assert.equal(seen.length, 2 + sent.size)  // The others never arrive.
})

test("waiting for a connection ends too", async t => {
  const { seen, state, database } = await server(t)
  const db = database("olap", { timeout: 0.4 })
  await db.table(users).get(0)
  state.hold()
  const answers = await Promise.allSettled(numbers(90).map(id => db.table(users).insert({ id, name: "new" })))
  const sent = new Set(seen.slice(2).map(([, payload]) => payload.values[0][0]))
  for (const [id, { reason }] of answers.entries()) {
    assert.equal(reason.constructor, sent.has(id) ? UnknownOutcomeError : TransportError)
    if (!sent.has(id)) {
      assert.equal(reason.outcome, "not_applied")
      assert.match(reason.message, /^Nothing was sent. All 24 connections were busy for 0.4 seconds/)
    }
  }
  assert.ok(sent.size >= 24 && sent.size <= 48, String(sent.size))
  state.go()
})

test("a cancelled stream is closed on the server", async t => {
  const run_id = randomUUID(), stream_id = randomUUID(), expires_at = 1234567890000, seen = []
  const answers = {
    "/v1/operations": request_id => [200, { request_id, data: table("users", columns, "id", TABLE) }],
    "/v1/streams/capabilities": () => [200, { version: 1, run_id, max_batch_rows: 100, max_batch_bytes: 2048, max_prefetch_batches: 2 }],
    "/v1/streams": () => [201, { stream_id, run_id, prefetch_batches: 1, expires_at }],
  }
  const peer = http.createServer(async (request, response) => {
    let body = ""
    for await (const part of request) body += part
    seen.push(request.method)
    if (request.method === "DELETE") return response.writeHead(204).end()
    if (answers[request.url] === undefined) return  // A batch that takes long.
    const [status, value] = answers[request.url](body && JSON.parse(body).request_id)
    const raw = JSON.stringify(value)
    response.writeHead(status, { "content-type": "application/json", "content-length": raw.length }).end(raw)
  })
  await new Promise(resolve => peer.listen(0, "127.0.0.1", resolve))
  t.after(() => { peer.closeAllConnections(); peer.close() })
  const control = new AbortController()
  const db = new Database(`http://127.0.0.1:${peer.address().port}`, "test", { mode: "olap" })
  const reading = (async () => { for await (const _ of db.withSignal(control.signal).table(users).stream()) assert.fail() })()
  const refused = assert.rejects(reading, error => error === control.signal.reason)
  await sleep(100)
  const started = performance.now()
  control.abort()
  await refused
  assert.ok(performance.now() - started < 300)
  assert.deepEqual(seen, ["POST", "GET", "POST", "POST", "DELETE"])
})
