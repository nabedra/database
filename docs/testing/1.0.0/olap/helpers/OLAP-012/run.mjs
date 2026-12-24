// run.mjs URL FILES_PREFIX SF files|tables OUT: the 22 questions of queries.ts, one after the other, into OUT.
import { writeFileSync } from "node:fs"
import { Database } from "nabedra"
import { QUERIES, names } from "./queries.js"

const [url, prefix, sf, source, out] = process.argv.slice(2)
const db = new Database(url, { mode: "olap", timeout: 900 })
const t = model => source === "files" ? db.read(`${prefix}/${names.get(model)}/*.parquet`, model) : db.table(model)

// The same text for a value as plain() of check.py gives.
const plain = value => value === null ? "" : String(value)

const found = {}
for (const [index, query] of QUERIES.entries()) {
  const began = performance.now()
  try {
    const rows = await query(t, Number(sf)).collect()
    const seconds = (performance.now() - began) / 1000
    found[index + 1] = { seconds, rows: rows.map(row => Object.fromEntries(Object.entries(row).map(([name, value]) => [name, plain(value)]))) }
  } catch (error) {
    found[index + 1] = { seconds: (performance.now() - began) / 1000, error: `${error.name}: ${error.message}`.slice(0, 1500) }
  }
  console.log(`q${index + 1} ${found[index + 1].error ?? found[index + 1].rows.length + " rows"}`)
}
writeFileSync(out, JSON.stringify(found))
