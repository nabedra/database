// Verify the proposed TypeScript join builder against the Python SQLite scale oracle.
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
  "collect-only": { type: "boolean", default: false },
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
const { Database, LimitExceededError } = await import("../../orm/typescript/dist/index.js")
const db = new Database({ url: options["nabedra-url"], token: credentials.data_token, mode: "olap",
  timeout: Number(options.timeout), caFile: options["nabedra-ca-file"] })
const prefix = "join_ts_" + randomUUID().replaceAll("-", "").slice(0, 12)
const tables = []

async function seed(name, schema, nullableColumns, size, row) {
  const table = await db.createTable(prefix + "_" + name, schema, "id", { nullableColumns })
  tables.push(table)
  for (let offset = 0; offset < size; offset += insertLimit) {
    const batch = Array.from({ length: Math.min(insertLimit, size - offset) }, (_, n) => row(n + offset))
    assert.equal(await table.insertMany(batch), batch.length, name + " acknowledged batch")
  }
  return table
}

async function run() {
  const setup = performance.now()
  const fact = await seed("fact", { id: BigInt, join_key: BigInt, cents: BigInt }, ["cents"], factRows,
    n => ({ id: BigInt(n), join_key: BigInt(n % dimensionRows), cents: n % 17 === 0 ? null : BigInt(n % 101 - 47) }))
  const dimension = await seed("dimension", { id: BigInt, match_key: BigInt, bucket: String }, [], dimensionRows,
    n => ({ id: BigInt(n), match_key: BigInt(n), bucket: "all" }))
  const left = await seed("left", { id: BigInt, join_key: BigInt }, ["join_key"], leftRows + 1,
    n => ({ id: BigInt(n), join_key: n === leftRows ? null : 7n }))
  const right = await seed("right", { id: BigInt, match_key: BigInt }, ["match_key"], rightRows + 1,
    n => ({ id: BigInt(n), match_key: n === rightRows ? null : 7n }))
  const setupSeconds = (performance.now() - setup) / 1000

  const grouped = fact.innerJoin(dimension, {
    leftOn: "join_key", rightOn: "match_key", groupBy: [["right", "bucket"]],
    aggregates: { matches: ["count"], balance_cents: ["sum", "left", "cents"] },
  })
  const groupStart = performance.now()
  let groups = 0
  let firstGroup = null
  const groupedBatches = options["collect-only"] ? [await grouped.collect()] : grouped.stream({ batchRows: limit })
  for await (const batch of groupedBatches) {
    if (!options["collect-only"]) firstGroup ??= (performance.now() - groupStart) / 1000
    assert.equal(batch.length, 1)
    assert.equal(groups, 0)
    groups++
    assert.deepEqual(batch[0].key, ["all"])
    assert.equal(batch[0].values.matches, BigInt(groupedOracle.matched_pairs))
    assert.equal(batch[0].values.balance_cents, BigInt(groupedOracle.balance_cents))
  }
  const groupSeconds = (performance.now() - groupStart) / 1000
  assert.equal(groups, 1)

  const raw = left.innerJoin(right, {
    leftOn: "join_key", rightOn: "match_key", leftColumns: ["id"], rightColumns: ["id"],
  })
  const groupCheck = { ...groupedOracle, first_batch_seconds: firstGroup, request_seconds: groupSeconds }
  if (options["collect-only"] && ["large", "release"].includes(oracle.scale)) {
    const started = performance.now()
    await assert.rejects(() => raw.collect(), error =>
      error instanceof LimitExceededError && error.statusCode === 413)
    return { mode: "live", scale: oracle.scale, collect_only: true, scale_setup_seconds: setupSeconds,
      checks: [groupCheck, { case: "scale-skew", expected_pairs: rawOracle.rows,
        outcome: "limit_exceeded", request_seconds: (performance.now() - started) / 1000 }] }
  }
  const seen = new Uint8Array(Math.ceil(rawOracle.rows / 8))
  const rawStart = performance.now()
  let pages = 0
  let pairs = 0
  let firstRaw = null
  const maxLeft = BigInt(leftRows)
  const maxRight = BigInt(rightRows)
  const rawBatches = options["collect-only"] ? [await raw.collect()] : raw.stream({ batchRows: limit })
  for await (const batch of rawBatches) {
    if (!options["collect-only"]) {
      firstRaw ??= (performance.now() - rawStart) / 1000
      assert.ok(batch.length > 0 && batch.length <= limit)
    }
    pages++
    for (const [[leftId], [rightId]] of batch) {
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
  if (!options["collect-only"]) {
    assert.ok(pages > 1)
    let startedEarly = false
    for await (const batch of raw.stream({ batchRows: limit })) {
      assert.ok(batch.length > 0)
      startedEarly = true
      break
    }
    assert.ok(startedEarly)
  }
  assert.equal((await raw.limit(1n).collect()).length, 1)
  return { mode: "live", scale: oracle.scale, collect_only: options["collect-only"],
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
