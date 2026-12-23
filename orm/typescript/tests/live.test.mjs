import assert from "node:assert/strict"
import { execFile, spawn } from "node:child_process"
import { once } from "node:events"
import { mkdtemp, rm } from "node:fs/promises"
import { connect, createServer } from "node:net"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { test } from "node:test"
import { setTimeout as sleep } from "node:timers/promises"
import { promisify } from "node:util"
import { randomUUID } from "node:crypto"
import { AuthenticationError, ConflictError, Database, NotFoundError, bool, float, int, model, text } from "nabedra"

const binary = process.env.NABEDRA_TEST_SERVER_BINARY
const python = process.env.NABEDRA_TEST_PYTHON

async function ephemeralPort() {
  const server = createServer()
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  const { port } = server.address()
  server.close()
  await once(server, "close")
  return port
}

async function launchServer(t, port) {
  const data = await mkdtemp(join(tmpdir(), "nabedra-typescript-"))
  const token = randomUUID() + randomUUID()
  const database = "typescript_test"
  const url = `http://127.0.0.1:${port}`
  const child = spawn(binary, ["serve", "--data-dir", data, "--database", database,
    "--port", String(port), "--workers", "2"], {
    stdio: ["ignore", "ignore", "pipe"],
    env: { ...process.env, NABEDRA_TOKEN: token },
  })
  let diagnostic = ""
  child.stderr.setEncoding("utf8").on("data", chunk => { diagnostic = (diagnostic + chunk).slice(-2048) })
  const exit = new Promise(resolve => {
    child.once("close", resolve)
  })
  let startupError
  child.once("error", error => { startupError = error })
  let stopping
  const stop = () => stopping ??= (async () => {
    child.kill("SIGTERM")
    const kill = setTimeout(() => child.kill("SIGKILL"), 5_000)
    try {
      await exit
    } finally {
      clearTimeout(kill)
      await rm(data, { recursive: true, force: true })
    }
  })()
  t.after(stop)
  const deadline = performance.now() + 30_000
  while (performance.now() < deadline) {
    if (startupError || child.exitCode !== null) {
      await stop()
      // `serve` does not report its port: another process took the picked one before the child bound it.
      if (!startupError && diagnostic.includes("listener failed")) return { lostPort: true }
      throw new Error(`OLTP fixture stopped during startup. ${startupError?.message ?? diagnostic}`)
    }
    try {
      const response = await fetch(`${url}/health/ready`, { signal: AbortSignal.timeout(1_000) })
      await response.body?.cancel()
      if (response.ok) return { url, token, database, stop }
    } catch {
      // The server may still be opening the process-local store.
    }
    await sleep(50)
  }
  throw new Error(`OLTP fixture was never ready. ${diagnostic}`)
}

// The port is picked before launch and released, so another process can take it first (PERF2e):
// launch again on a fresh port when that happens.
async function startServer(t) {
  for (let attempt = 1; ; attempt++) {
    const port = await ephemeralPort()
    const server = await launchServer(t, port)
    if (!server.lostPort) return server
    if (attempt === 5) throw new Error("OLTP fixture lost its port 5 times")
    t.diagnostic(`port ${port} was taken before the fixture bound it; retrying`)
  }
}

test("O01/T06 live ORM and Q04–Q06 receipt identity", { skip: !binary, timeout: 180_000 }, async t => {
  const { stop, ...connection } = await startServer(t)
  const db = new Database({ ...connection, mode: "olap", timeout: 15 })
  const columns = { id: text(), age: int(), score: float(), active: bool() }
  const User = model("typescript_users", columns, { key: "id" })
  const users = await db.createTable(User)
  const { id: usersId, ...described } = await users.describe()
  assert.deepEqual(described, { name: "typescript_users", key: "id", columns: { id: "text", age: "int", score: "float", active: "bool" } })
  assert.equal((await (await db.table(users.name)).describe()).id, usersId)
  assert.deepEqual((await db.tables()).map(table => table.name), [users.name])

  const alice = { id: "alice", age: (1n << 63n) - 1n, score: -0, active: true }
  const bob = { id: "bob", age: -(1n << 63n), score: 0.5, active: false }
  const carol = { id: "carol", age: 24n, score: 3, active: true }
  assert.equal(await users.insert(alice), undefined)
  await users.insert(bob, carol)
  assert.deepEqual(await users.get("alice"), alice)
  assert.deepEqual(await users.get("bob"), bob)
  assert.equal(await users.get("missing"), null)
  const adults = users.where(User.age.ge(18), User.active)
  assert.deepEqual(await adults.orderBy(User.age.desc()).select({ id: User.id }).limit(2).collect(),
    [{ id: "alice" }, { id: "carol" }])
  assert.equal(await adults.limit(1).count(), 1n)
  assert.equal(await adults.count(), 2n)
  assert.match(await adults.explain(), /\S/)
  assert.equal(await users.update("bob", { age: 18n, active: true }), true)
  assert.equal(await users.update("missing", { age: 1n }), false)
  assert.equal(await users.upsert({ ...alice, age: 25n }), undefined)
  assert.equal((await users.get("alice")).age, 25n)
  assert.equal(await users.delete("missing"), false)
  assert.equal(await users.delete("carol"), true)
  await assert.rejects(users.insert({ ...carol, id: "new" }, alice), ConflictError)
  assert.equal(await users.get("new"), null)
  assert.equal((await users.get("alice")).age, 25n)

  const requestId = randomUUID()
  const row = { id: "receipt", age: 42n, score: 2, active: true }
  const payload = { table_id: usersId, row }
  const accepted = await db.submit("table.upsert", payload, { requestId })
  const settled = await accepted.wait({ timeout: 5 })
  assert.equal(settled.requestId, requestId)
  assert.equal(settled.state, "succeeded")
  assert.equal(settled.result, null)
  assert.equal((await db.receipt(settled.runId, requestId)).state, "succeeded")
  const replay = await (await db.submit("table.upsert", payload, { requestId })).wait({ timeout: 5 })
  assert.equal(replay.requestId, requestId)
  assert.equal(replay.runId, settled.runId)
  assert.equal(replay.result, null)
  await assert.rejects(db.submit("table.upsert", { ...payload, row: { ...row, age: 43n } }, { requestId }), ConflictError)
  assert.deepEqual(await users.get(row.id), row)
  await assert.rejects(new Database({ ...connection, token: "invalid" }).tables(), AuthenticationError)

  const Noted = model("typescript_users", { ...columns, note: text().optional() }, { key: "id" })
  const noted = new Database({ ...connection, timeout: 15 }).table(Noted)
  await noted.addColumn(Noted.note)
  assert.equal((await noted.describe()).columns.note, "text?")
  assert.equal((await noted.get("alice")).note, null)
  assert.equal(await noted.update("alice", { note: "first" }), true)
  assert.equal((await noted.get("alice")).note, "first")
  assert.equal(await noted.where(Noted.note.eq("first")).count(), 1n)
  // The first Database still knows the table without its new column.
  assert.deepEqual((await users.orderBy(User.id).collect())[0], { ...alice, age: 25n })

  const perBatch = []
  for (const size of [1, 100, 1_000]) {
    const Batch = model(`typescript_batch_${size}`, { id: int(), value: text() }, { key: "id" })
    const table = await db.createTable(Batch)
    const rows = Array.from({ length: size }, (_, index) => ({ id: BigInt(index), value: `row-${index}-é` }))
    const start = performance.now()
    assert.equal(await table.insertMany(rows), rows.length)
    perBatch.push({ rows: size, insertMs: Number((performance.now() - start).toFixed(2)) })
    assert.equal(await table.count(), BigInt(size))
    assert.deepEqual(await table.orderBy(Batch.id).collect(), rows)
    assert.deepEqual(await table.get(BigInt(size - 1)), rows.at(-1))
    await table.drop()
  }
  await users.drop()
  await assert.rejects(users.get("alice"), NotFoundError)
  const replacement = await db.createTable(User)
  assert.notEqual((await replacement.describe()).id, usersId)
  await replacement.drop()
  t.diagnostic(JSON.stringify(perBatch))

  if (python) {
    await stop()
    const reference = await startServer(t)
    const { stdout } = await promisify(execFile)(python, [
      "../../server/tests/oltp_orm_contract.py", "--url", reference.url, "--database", reference.database,
    ], { env: { ...process.env, NABEDRA_TEST_TOKEN: reference.token }, timeout: 120_000 })
    const observation = JSON.parse(stdout)
    assert.equal(observation.operations.length, 14)
    assert.deepEqual(observation.scales, [1, 100, 1_000])
    assert.equal(observation.stale_handle, "not_found")
  }
})

// serve_router_keep_alive's connection budget in server/src/network.rs: 64 data plus 68 others.
const listenerSlots = 64 + 16 + 8 + 8 + 4 + 8 + 24

// A raw connection that made one successful request and is now idle on the server.
async function idleConnection(host, port) {
  const socket = connect({ host, port })
  await once(socket, "connect")
  socket.setEncoding("latin1")
  const state = { ended: false, error: null }
  socket.on("end", () => { state.ended = true })
  socket.on("error", error => { state.error = error })
  const response = new Promise((resolve, reject) => {
    let data = ""
    socket.on("data", chunk => {
      data += chunk
      const head = data.indexOf("\r\n\r\n")
      if (head < 0) return
      const length = Number(/content-length: *(\d+)/i.exec(data.slice(0, head))?.[1] ?? 0)
      if (data.length - head - 4 >= length) resolve(data)
    })
    socket.once("end", () => reject(new Error("closed before its response")))
  })
  socket.write(`GET /health/ready HTTP/1.1\r\nHost: ${host}\r\n\r\n`)
  const data = await response
  assert.match(data, /^HTTP\/1\.1 200/)
  assert.doesNotMatch(data, /connection: close/i)
  socket.state = state
  return socket
}

test("O01 PERF2e a full listener evicts the oldest idle connection and the ORM replaces it", { skip: !binary, timeout: 120_000 }, async t => {
  const { stop, ...connection } = await startServer(t)
  const db = new Database({ ...connection, timeout: 15 })
  const Evicted = model("typescript_evicted", { id: text(), n: int() }, { key: "id" })
  const table = await db.createTable(Evicted)
  // The ORM's pooled connection is idle now. Fill every slot with newer idle connections: each one
  // past the budget evicts the oldest idle connection, so the ORM's is evicted and every filler stays.
  const fillers = []
  t.after(() => { for (const socket of fillers) socket.destroy() })
  const { hostname, port } = new URL(connection.url)
  for (let index = 0; index < listenerSlots; index++) fillers.push(await idleConnection(hostname, Number(port)))
  await sleep(200)   // the evicted connection's FIN crosses loopback
  assert.deepEqual(fillers.filter(socket => socket.state.ended || socket.state.error), [])
  // The ORM sees its pooled connection closed and opens a new one before sending; that connection
  // evicts the oldest filler, which closes cleanly. The mutation is applied once.
  assert.equal(await table.insert({ id: "evicted", n: 1n }), undefined)
  while (!fillers[0].state.ended) await sleep(10)
  assert.equal(fillers[0].state.error, null)
  assert.equal(fillers[1].state.ended, false)
  assert.equal(await table.where(Evicted.id.eq("evicted")).count(), 1n)
  assert.deepEqual(await table.get("evicted"), { id: "evicted", n: 1n })
  await table.drop()
  await stop()
})
