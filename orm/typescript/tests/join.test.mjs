import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { once } from "node:events"
import { createServer } from "node:http"
import { test } from "node:test"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"
import { Database, JoinUnsupportedError, LimitExceededError, NotFoundError, ProtocolError, StorageError, ValidationError } from "nabedra"

const ids = {
  left: "12345678-0000-4000-8000-000000000001",
  right: "12345678-0000-4000-8000-000000000002",
}

test("native join collect uses one versioned request and fails closed on older endpoints", async t => {
  const joins = []
  let mode = "normal"
  const server = createServer(async (req, res) => {
    let raw = ""
    for await (const chunk of req) raw += chunk
    const request = JSON.parse(raw)
    if (req.url === "/v1/operations") {
      assert.equal(request.operation, "table.describe", "join must not issue an alternate operation")
      const { name } = request.payload
      res.setHeader("Content-Type", "application/json")
      return res.end(JSON.stringify({ request_id: request.request_id, data: {
        id: ids[name], key: "id", name, format: "parquet",
        schema: { id: "int64", k: "int64", label: "utf8", amount: "int64" },
        nullable_columns: ["amount"],
      } }))
    }
    assert.equal(req.url, "/v1/joins")
    joins.push(request)
    if (mode === "old") {
      res.statusCode = 404
      return res.end()
    }
    res.setHeader("Content-Type", "application/json")
    const errors = {
      stale: [404, "not_found"],
      disabled: [400, "unsupported_operation"],
      full: [413, "limit_exceeded"],
      store: [503, "storage_unavailable"],
    }
    if (Object.hasOwn(errors, mode)) {
      const [status, code] = errors[mode]
      res.statusCode = status
      return res.end(JSON.stringify({ request_id: request.request_id, error: {
        code, message: mode, outcome: "not_applied",
      } }))
    }
    const fixtures = {
      left: { id: "9007199254740993", k: "7", label: '"left"', amount: "12" },
      right: { id: "9007199254740994", k: "7", label: '"x"', amount: "null" },
    }
    const row = (side, columns) => "[" + columns.map(name => fixtures[side][name]).join(",") + "]"
    const data = mode === "malformed" ? '{"rows":[[["invalid-id"],["x"]]]}'
      : request.output.kind === "grouped"
        ? '{"groups":[{"key":["x"],"values":{"n":"18446744073709551617","sum":-9007199254740993}}]}'
        : '{"rows":[[' + row("left", request.output.left_columns) + ',' + row("right", request.output.right_columns) + ']]}'
    res.end('{"request_id":' + JSON.stringify(request.request_id) + ',"data":' + data + '}')
  }).listen(0, "127.0.0.1")
  await once(server, "listening")
  t.after(() => new Promise(resolve => server.close(resolve)))
  const url = "http://127.0.0.1:" + server.address().port
  const db = new Database({ url, token: "fixture", mode: "olap", readRetries: 2 })
  t.after(() => db.close())
  const [left, right] = await Promise.all([db.table("left"), db.table("right")])
  const query = left.innerJoin(right, { leftOn: "k", rightOn: "k", leftColumns: ["id"], rightColumns: ["label", "amount"] })
  assert.throws(() => left.innerJoin(right, { leftOn: "id", rightOn: "label", leftColumns: ["id"], rightColumns: ["label"] }), ValidationError)
  assert.equal(joins.length, 0)
  assert.deepEqual(await query.limit(1n).collect(), [[[9007199254740993n], ["x", null]]])
  const { request_id, ...submitted } = joins[0]
  assert.match(request_id, /^[0-9a-f-]{36}$/)
  assert.deepEqual(submitted, {
    version: 1, left: { table_id: ids.left, key: "k" }, right: { table_id: ids.right, key: "k" },
    limit: 1, output: { kind: "rows", left_columns: ["id"], right_columns: ["label", "amount"] },
  })

  const keys = { leftOn: "k", rightOn: "k" }
  const allColumns = ["amount", "id", "k", "label"]
  const fullLeft = [12n, 9007199254740993n, 7n, "left"]
  const fullRight = [null, 9007199254740994n, 7n, "x"]
  const defaultCases = [
    [keys, [fullLeft, fullRight], allColumns, allColumns],
    [{ ...keys, leftColumns: ["label", "id"] }, [["left", 9007199254740993n], fullRight], ["label", "id"], allColumns],
    [{ ...keys, rightColumns: ["label", "amount"] }, [fullLeft, ["x", null]], allColumns, ["label", "amount"]],
  ]
  const expectedDefaultRequests = []
  for (const [options, pair, left_columns, right_columns] of defaultCases) {
    const before = joins.length
    assert.deepEqual(await left.innerJoin(right, options).collect(), [pair])
    assert.equal(joins.length, before + 1)
    const { request_id, ...call } = joins.at(-1)
    assert.deepEqual(call, { ...submitted, limit: null, output: { kind: "rows", left_columns, right_columns } })
    expectedDefaultRequests.push(call)
  }
  assert.throws(() => left.innerJoin(right, { ...keys, leftColumns: [] }), ValidationError)

  const grouped = left.innerJoin(right, { leftOn: "k", rightOn: "k", groupBy: [["right", "label"]],
    aggregates: { n: ["count"], sum: ["sum", "left", "amount"] } })
  assert.deepEqual(await grouped.collect(), [{ key: ["x"], values: { n: 18446744073709551617n, sum: -9007199254740993n } }])
  for (const [response, error] of [["old", JoinUnsupportedError], ["disabled", JoinUnsupportedError],
    ["stale", NotFoundError], ["full", LimitExceededError], ["store", StorageError], ["malformed", ProtocolError]]) {
    mode = response
    const before = joins.length
    await assert.rejects(() => query.collect(), error)
    assert.equal(joins.length, before + 1, "read retries must not resubmit a native join")
  }

  await t.test("the Python SDK emits the same versioned join body", { skip: !process.env.NABEDRA_TEST_PYTHON }, async () => {
    mode = "normal"
    const fixture = [
      "import sys",
      "from nabedra import Database",
      "with Database(sys.argv[1], 'fixture', mode='olap') as db:",
      "    left, right = db.table('left'), db.table('right')",
      "    join = left.inner_join(right, left_on='k', right_on='k', left_columns=['id'], right_columns=['label','amount'])",
      "    assert join.limit(1).collect() == [((9007199254740993,), ('x', None))]",
      "    keys = dict(left_on='k', right_on='k')",
      "    full_left = (12, 9007199254740993, 7, 'left')",
      "    full_right = (None, 9007199254740994, 7, 'x')",
      "    assert left.inner_join(right, **keys).collect() == [(full_left, full_right)]",
      "    assert left.inner_join(right, **keys, left_columns=['label', 'id']).collect() == [(('left', 9007199254740993), full_right)]",
      "    assert left.inner_join(right, **keys, right_columns=['label', 'amount']).collect() == [(full_left, ('x', None))]",
    ].join("\n")
    const python = fileURLToPath(new URL("../../python/src/", import.meta.url))
    await promisify(execFile)(process.env.NABEDRA_TEST_PYTHON, ["-c", fixture, url], {
      env: { ...process.env, PYTHONPATH: python }, timeout: 15_000,
    })
    const pythonSubmitted = joins.slice(-4).map(({ request_id, ...body }) => {
      assert.match(request_id, /^[0-9a-f-]{36}$/)
      return body
    })
    assert.deepEqual(pythonSubmitted, [submitted, ...expectedDefaultRequests])
  })
})
