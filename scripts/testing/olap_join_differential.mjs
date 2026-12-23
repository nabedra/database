// Verify the joins of the TypeScript ORM against the Python SQLite scale oracle.
import assert from "node:assert/strict"
import { randomUUID } from "node:crypto"
import { readFile, writeFile } from "node:fs/promises"
import { performance } from "node:perf_hooks"
import { parseArgs } from "node:util"

const { values: options } = parseArgs({ options: {
  "nabedra-url": { type: "string" },
  "nabedra-auth-file": { type: "string" },
  "nabedra-ca-file": { type: "string" },
  "sqlite-oracle": { type: "string" },
  "page-rows": { type: "string", default: "257" },
  "insert-batch-rows": { type: "string", default: "5000" },
  timeout: { type: "string", default: "30" },
  output: { type: "string" },
} })

for (const name of ["nabedra-url", "nabedra-auth-file", "sqlite-oracle"]) {
  assert.ok(options[name], "--" + name + " is required")
}
const oracle = JSON.parse(await readFile(options["sqlite-oracle"], "utf8"))
assert.equal(oracle.mode, "oracle-only")
assert.ok(["paged", "large", "release"].includes(oracle.scale))
const groupedOracle = oracle.checks.find(check => check.case === "scale-grouped")
const rawOracle = oracle.checks.find(check => check.case === "scale-skew")
assert.ok(groupedOracle && rawOracle)
const [factRows, dimensionRows] = groupedOracle.input_rows
const [leftRows, rightRows] = rawOracle.input_rows.map(rows => rows - 1)
for (const value of [factRows, dimensionRows, leftRows, rightRows, rawOracle.rows]) {
  assert.ok(Number.isSafeInteger(value) && value > 0)
}
assert.equal(rawOracle.rows, leftRows * rightRows)
const limit = Number(options["page-rows"])
const insertLimit = Number(options["insert-batch-rows"])
assert.ok(Number.isInteger(limit) && limit >= 1 && limit <= 1000 && limit < rawOracle.rows)
assert.ok(Number.isInteger(insertLimit) && insertLimit >= 1 && insertLimit <= 10000)
const credentials = JSON.parse(await readFile(options["nabedra-auth-file"], "utf8"))
const { Database, count, int, model, text } = await import("../../orm/typescript/dist/index.js")
const db = new Database(options["nabedra-url"], { token: credentials.data_token, mode: "olap",
  timeout: Number(options.timeout), caFile: options["nabedra-ca-file"] })
const prefix = "join_ts_" + randomUUID().replaceAll("-", "").slice(0, 12)
const tables = []

async function seed(rows, size, row) {
  const table = await db.createTable(rows)
  tables.push(table)
  for (let offset = 0; offset < size; offset += insertLimit) {
    const batch = Array.from({ length: Math.min(insertLimit, size - offset) }, (_, n) => row(n + offset))
    assert.equal(await table.insertMany(batch), batch.length, table.name + " acknowledged batch")
  }
  return table
}

async function run() {
  const setup = performance.now()
  const facts = model(prefix + "_fact", { id: int(), join_key: int(), cents: int().optional() }, { key: "id" })
  const dimensions = model(prefix + "_dimension", { id: int(), match_key: int(), bucket: text() }, { key: "id" })
  const lefts = model(prefix + "_left", { id: int(), join_key: int().optional() }, { key: "id" })
  const rights = model(prefix + "_right", { id: int(), match_key: int().optional() }, { key: "id" })
  const fact = await seed(facts, factRows,
    n => ({ id: BigInt(n), join_key: BigInt(n % dimensionRows), cents: n % 17 === 0 ? null : BigInt(n % 101 - 47) }))
  const dimension = await seed(dimensions, dimensionRows,
    n => ({ id: BigInt(n), match_key: BigInt(n), bucket: "all" }))
  const left = await seed(lefts, leftRows + 1,
    n => ({ id: BigInt(n), join_key: n === leftRows ? null : 7n }))
  const right = await seed(rights, rightRows + 1,
    n => ({ id: BigInt(n), match_key: n === rightRows ? null : 7n }))
  const setupSeconds = (performance.now() - setup) / 1000

  const grouped = fact.join(dimension, facts.join_key.eq(dimensions.match_key))
    .select({ bucket: dimensions.bucket, matches: count(), balance_cents: facts.cents.sum().optional() })
  const groupStart = performance.now()
  let groups = 0
  let firstGroup = null
  for await (const batch of grouped.stream({ batchRows: limit })) {
    firstGroup ??= (performance.now() - groupStart) / 1000
    assert.equal(groups, 0)
    groups++
    assert.deepEqual(batch, [{ bucket: "all", matches: BigInt(groupedOracle.matched_pairs),
      balance_cents: BigInt(groupedOracle.balance_cents) }])
  }
  const groupSeconds = (performance.now() - groupStart) / 1000
  assert.equal(groups, 1)

  const raw = left.join(right, lefts.join_key.eq(rights.match_key)).select({ left: lefts.id, right: rights.id })
  const groupCheck = { ...groupedOracle, first_batch_seconds: firstGroup, request_seconds: groupSeconds }
  const seen = new Uint8Array(Math.ceil(rawOracle.rows / 8))
  const rawStart = performance.now()
  let pages = 0
  let pairs = 0
  let firstRaw = null
  const maxLeft = BigInt(leftRows)
  const maxRight = BigInt(rightRows)
  for await (const batch of raw.stream({ batchRows: limit })) {
    firstRaw ??= (performance.now() - rawStart) / 1000
    assert.ok(batch.length > 0 && batch.length <= limit)
    pages++
    for (const { left: leftId, right: rightId } of batch) {
      assert.equal(typeof leftId, "bigint")
      assert.equal(typeof rightId, "bigint")
      assert.ok(leftId >= 0n && leftId < maxLeft)
      assert.ok(rightId >= 0n && rightId < maxRight)
      const ordinal = Number(leftId) * rightRows + Number(rightId)
      const byte = Math.floor(ordinal / 8)
      const bit = 1 << (ordinal % 8)
      assert.equal(seen[byte] & bit, 0, "duplicate physical pair " + ordinal)
      seen[byte] |= bit
      pairs++
    }
  }
  const rawSeconds = (performance.now() - rawStart) / 1000
  assert.equal(pairs, rawOracle.rows)
  assert.ok(pages > 1)
  let startedEarly = false
  for await (const batch of raw.stream({ batchRows: limit })) {
    assert.ok(batch.length > 0)
    startedEarly = true
    break
  }
  assert.ok(startedEarly)
  assert.equal((await raw.limit(1).collect()).length, 1)
  return { mode: "live", scale: oracle.scale,
    scale_setup_seconds: setupSeconds, checks: [
    groupCheck,
    { ...rawOracle, pages, first_batch_seconds: firstRaw, request_seconds: rawSeconds },
  ] }
}

let result
let failure
try {
  result = await run()
} catch (error) {
  failure = error
} finally {
  const errors = failure ? [failure] : []
  for (const table of tables.reverse()) {
    try { await table.drop() } catch (error) { errors.push(error) }
  }
  db.close()
  if (errors.length) throw new AggregateError(errors, "join acceptance or fixture cleanup failed")
}
const report = JSON.stringify(result, null, 2) + "\n"
if (options.output) await writeFile(options.output, report)
else process.stdout.write(report)
