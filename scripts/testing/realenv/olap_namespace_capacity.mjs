import assert from "node:assert/strict"
import { createHash } from "node:crypto"
import { readFile } from "node:fs/promises"
import { createInterface } from "node:readline"
import { Database, NotFoundError } from "../../../orm/typescript/dist/index.js"

const [url, token, size, oracle, held] = process.argv.slice(2)
const { expected, retiredId, liveName, liveId } = JSON.parse(await readFile(oracle, "utf8"))
const db = new Database(url, { token, mode: "olap", timeout: 30, readRetries: 5 })
try {
  const iterator = db.tableMemberships(Number(size))
  const first = await iterator.next()
  assert.equal(first.done, false)
  const actual = [[first.value.name, first.value.tableId]]
  console.log("captured")
  if (held === "1") {
    const input = createInterface({ input: process.stdin })
    const step = await input[Symbol.asyncIterator]().next()
    input.close()
    assert.equal(step.value, "continue")
  }
  for await (const entry of iterator) actual.push([entry.name, entry.tableId])
  assert.deepEqual(actual, expected)
  await assert.rejects(() => db.tableById(retiredId), error =>
    error instanceof NotFoundError && error.code === "not_found" && error.statusCode === 404)
  if (liveId !== null) {
    const table = await db.tableById(liveId)
    assert.equal((await table.describe()).id, liveId)
    assert.equal(table.name, liveName)
    assert.equal((await (await db.table(liveName)).describe()).id, liveId)
    assert.equal(await table.count(), 0n)
  }
  const sha256 = createHash("sha256").update(JSON.stringify(actual)).digest("hex")
  console.log(JSON.stringify({ names: actual.length, sha256 }))
} finally {
  db.close()
}
