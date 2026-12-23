// Run by findings.py: node findings.mjs <built orm/typescript> <url> <token>
import { join } from "node:path"
import { pathToFileURL } from "node:url"

const [orm, url, token] = process.argv.slice(2)
const { Database, model, text, int, float, list, decimal, record } = await import(pathToFileURL(join(orm, "dist", "index.js")))
const db = new Database(url, { mode: "olap", token })

// F3: a Map, Set, Date or RegExp is stored as a record with every field empty.
const Shop = model("tsshop", { k: int(), at: record({ name: text().optional() }).optional() }, { key: "k" })
const shops = await db.createTable(Shop)
const values = { map: new Map([["name", "Main"]]), set: new Set(["Main"]), date: new Date(0), regexp: /Main/ }
let k = 0n
for (const [label, at] of Object.entries(values)) {
  try {
    await shops.insert({ k: ++k, at })
    console.log(`F3 insert at=<${label}>:`, (await shops.get(k)).at)
  } catch (error) {
    console.log(`F3 insert at=<${label}>: refused, ${error.message}`)
  }
}

// F4: no column name in the refusal.
try {
  model("tsprice", { k: int(), amount: decimal(39, 0) }, { key: "k" })
  console.log("F4 decimal(39, 0): accepted")
} catch (error) {
  console.log(`F4 decimal(39, 0): refused, ${error.message}`)
}

// F8: the same search in TypeScript, on the table that findings.py made.
const Tags = model("tags", { k: int(), n: list(int(8)), f: list(float(32)) }, { key: "k" })
for (const [label, condition] of [["list(int8).listContains(1)", t => t.n.listContains(1)],
                                  ["list(float32).listContains(0.5)", t => t.f.listContains(0.5)]]) {
  try {
    console.log(`F8 typescript ${label}:`, await db.table(Tags).where(condition).count())
  } catch (error) {
    console.log(`F8 typescript ${label}: refused, ${error.message}`)
  }
}
