import assert from "node:assert/strict"
import { AuthenticationError, Database, NotFoundError } from "../../orm/typescript/dist/index.js"

const input = []
for await (const chunk of process.stdin) input.push(chunk)
const { url, token, database, forbiddenDatabase, foreignToken, name, id, total, limit } =
  JSON.parse(Buffer.concat(input))
const options = { url, token, database, timeout: 120 }
const db = new Database(options)
await assert.rejects(() => new Database({ ...options, token: "invalid-o01-token" }).tables(),
  error => error instanceof AuthenticationError && error.outcome === "not_applied")
if (forbiddenDatabase) {
  await assert.rejects(() => new Database({ ...options, database: forbiddenDatabase }).tables(),
    error => error instanceof AuthenticationError && error.outcome === "not_applied")
}
if (foreignToken) {
  await assert.rejects(() => new Database({ ...options, token: foreignToken }).tables(),
    error => error instanceof AuthenticationError && error.outcome === "not_applied")
}
if (total) {
  const table = await db.table(name)
  assert.equal(await table.count(), BigInt(total))
  assert.equal(await table.limit(limit).count(), BigInt(limit))
  assert.deepEqual(await table.get(BigInt(total - 1)), { id: BigInt(total - 1) })
} else {
  for (const table of await db.tables()) {
    assert.ok(table.name !== name && (await table.describe()).id !== id)
  }
  await assert.rejects(() => db.table(name),
    error => error instanceof NotFoundError && error.outcome === "not_applied")
  const receipt = await (await db.submit("table.get", { table_id: id, key: 1n })).wait({ timeout: 20 })
  assert.equal(receipt.state, "failed")
  assert.equal(receipt.error?.code, "not_found")
  assert.equal(receipt.error?.outcome, "not_applied")
}
