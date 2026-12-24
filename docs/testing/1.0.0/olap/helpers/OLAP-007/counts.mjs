// (4) of OLAP-007, through the TypeScript package. Prints one JSON object. A whole number of the answer is written
// as its digits and "n" when it arrived as a bigint, so that a number that lost digits shows.
//   node counts.mjs URL TOKEN sums|counts
import { Database, count, int, model } from "nabedra"

const [url, token, mode] = process.argv.slice(2)
const db = new Database(url, { token, mode: "olap", timeout: 600_000 })
const Big = model("big", { id: int(), g: int(), c: int() }, { key: "id" })
const table = db.table(Big)
const exact = value => typeof value === "bigint" ? `${value}n` : `${typeof value}:${value}`
const rows = found => found.map(row => Object.fromEntries(Object.entries(row).map(([name, value]) => [name, exact(value)])))
const out = {}
const shown = async query => {
  const lines = []
  const log = console.log
  console.log = (...parts) => lines.push(parts.join(" "))
  try { await query.show() } finally { console.log = log }
  return lines.join("\n")
}

if (mode === "sums") {
  const totals = table.select({ g: Big.g, total: Big.c.sum() })
  out.collect = rows(await totals.collect())
  out.iterate = []
  for await (const row of totals) out.iterate.push(...rows([row]))
  out.first = rows([await table.where(Big.g.eq(0)).select({ total: Big.c.sum().optional() }).first()])
  out.running = rows(await table.select({ id: Big.id, total: Big.c.sum().over({ per: Big.g, orderBy: Big.id }) }).collect())
  out.arrow = Buffer.from(await totals.toArrow()).toString("base64")
  out.show = await shown(totals)
} else {
  const counts = table.select({ count_rows: count(), count_column: Big.c.count(), count_distinct: Big.c.countDistinct() })
  out.count = exact(await table.count())
  out.collect = rows(await counts.collect())
  out.iterate = []
  for await (const row of counts) out.iterate.push(...rows([row]))
  out.first = rows([await counts.first()])
  out.over = rows(await table.select({ id: Big.id, count_over: count().over() }).collect())
  out.grouped = rows(await table.select({ g: Big.g, count_rows: count() }).collect())
  out.show = await shown(counts)
  out.save = exact(await table.where(Big.g.eq(0)).save("saved_by_typescript", "replace"))
  const loaded = await table.load("s3://t07bucket/files/big.csv")
  out.load = { files: exact(loaded.files), rows: exact(loaded.rows), badRows: exact(loaded.badRows) }
  out.export = exact(await table.export("s3://t07bucket/files/exported-typescript"))
}
console.log(JSON.stringify(out))
