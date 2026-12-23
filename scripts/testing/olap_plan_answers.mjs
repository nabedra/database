// olap_plan_answers.mjs URL queries|tpch: asks a server every question of the TypeScript ORM's tests, one after the other, and
// prints each answer as a line of JSON. olap_plans_against_duckdb.py compares them. Build the ORM and its tests first.
import { Database } from "../../orm/typescript/dist/index.js"

const [url, group] = process.argv.slice(2)
const file = { queries: "planQueries", tpch: "planTpch" }[group]
const questions = (await import(`../../orm/typescript/build/${file}.js`))[group]
const db = new Database(url, process.env.NABEDRA_TOKEN, { mode: "olap", timeout: 600 })

function plain(value) {
  if (typeof value === "bigint") return String(value)
  if (typeof value === "number") return Number.isFinite(value) ? value : String(value)
  if (value instanceof Uint8Array) return Buffer.from(value).toString("hex")
  if (Array.isArray(value)) return value.map(plain)
  if (value !== null && typeof value === "object") {
    return Object.fromEntries(Object.entries(value).map(([name, each]) => [name, plain(each)]))
  }
  return value
}

for (const [name, ask] of Object.entries(questions)) {
  if (/^(oltp|read |join files)/.test(name)) continue
  const began = performance.now()
  let answer
  try {
    const query = ask(db)
    const rows = await query.collect()
    const seconds = (performance.now() - began) / 1000
    answer = { rows: rows.map(row => Object.values(plain(row))), count: Number(await query.count()), seconds }
  } catch (error) {
    answer = { error: String(error?.message ?? error) }
  }
  process.stdout.write(JSON.stringify({ name, ...answer }) + "\n")
}
