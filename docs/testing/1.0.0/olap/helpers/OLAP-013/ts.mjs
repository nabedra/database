// The TypeScript side of the OLAP-013 check: node ts.mjs JOB.json
// Values travel between this file and check.py in the neutral form of values.py.
import { readFileSync, writeFileSync, openSync, writeSync, closeSync } from "node:fs"
import { join } from "node:path"
import { pathToFileURL } from "node:url"

const job = JSON.parse(readFileSync(process.argv[2], "utf8"))
const orm = await import(pathToFileURL(join(job.orm, "dist", "index.js")))
const { Database, model, text, int, float, bool, date, timestamp, bytes, decimal, list, record } = orm
const db = new Database(job.url, { mode: "olap", token: job.token, timeout: 600 })

const scalar = {
  text, bool, date, timestamp, bytes, int: () => int(), int32: () => int(32), int16: () => int(16), int8: () => int(8),
  float: () => float(), float32: () => float(32),
}

function column(spec) {
  if (typeof spec === "string") return scalar[spec]()
  if (spec.decimal) return decimal(...spec.decimal)
  if (spec.list !== undefined) return list(column(spec.list).optional())
  return record(Object.fromEntries(spec.record.map(([name, inner]) => [name, column(inner).optional()])))
}

function modelOf(table, columns) {
  return model(table, { k: int(), ...Object.fromEntries(columns.map(([name, spec]) => [name, column(spec).optional()])) }, { key: "k" })
}

function toTs(value, spec) {
  if (value === null) return null
  if (spec === "int") return BigInt(value)
  if (spec === "int32" || spec === "int16" || spec === "int8") return Number(value)
  if (spec === "float" || spec === "float32") return Buffer.from(value, "hex").readDoubleBE(0)
  if (spec === "bytes") return new Uint8Array(Buffer.from(value, "base64"))
  if (typeof spec === "string" || spec.decimal) return value
  if (spec.list !== undefined) return value.map(item => toTs(item, spec.list))
  return Object.fromEntries(spec.record.map(([name, inner], at) => [name, toTs(value[at], inner)]))
}

const unlike = value => `!${typeof value}:${String(value).slice(0, 60)}`

function fromTs(value, spec) {
  if (value === null) return null
  if (value === undefined) return "!undefined"
  if (spec === "int") return typeof value === "bigint" ? String(value) : unlike(value)
  if (spec === "int32" || spec === "int16" || spec === "int8") return Number.isInteger(value) ? String(value) : unlike(value)
  if (spec === "float" || spec === "float32") {
    if (typeof value !== "number") return unlike(value)
    if (Number.isNaN(value)) return "7ff8000000000000"
    const made = Buffer.alloc(8)
    made.writeDoubleBE(value)
    return made.toString("hex")
  }
  if (spec === "bool") return typeof value === "boolean" ? value : unlike(value)
  if (spec === "bytes") return value instanceof Uint8Array ? Buffer.from(value).toString("base64") : unlike(value)
  if (typeof spec === "string" || spec.decimal) return typeof value === "string" ? value : unlike(value)
  if (spec.list !== undefined) return Array.isArray(value) ? value.map(item => fromTs(item, spec.list)) : unlike(value)
  if (typeof value !== "object" || Object.keys(value).sort().join() !== spec.record.map(([n]) => n).sort().join()) return unlike(JSON.stringify(value, (_, v) => typeof v === "bigint" ? String(v) : v))
  return spec.record.map(([name, inner]) => fromTs(value[name], inner))
}

/** One column after another, so that no single text is too long for JavaScript. */
function dump(path, columns, rows) {
  const file = openSync(path, "w")
  const all = [["k", "int"], ...columns]
  writeSync(file, "{")
  all.forEach(([name, spec], at) => {
    writeSync(file, `${at ? "," : ""}${JSON.stringify(name)}:`)
    writeSync(file, JSON.stringify(rows.map(row => fromTs(row[name], spec))))
  })
  writeSync(file, "}")
  closeSync(file)
}

const byKey = (a, b) => a.k < b.k ? -1 : a.k > b.k ? 1 : 0

/** Bad values by name, for insert(). */
const bad = {
  map: () => new Map([["a", 1]]), set: () => new Set([1]), symbol: () => Symbol("x"), function: () => () => 1,
  object: () => ({ a: 1 }), list: () => [1], nan: () => NaN, fraction: () => 1.5, invalidDate: () => new Date("nope"),
  surrogate: () => "a\ud800", unsafe: () => 2 ** 60, date: () => new Date("2026-01-02T03:04:05Z"), number: () => 7,
  string: () => "seven", bigint: () => 7n, regexp: () => /a/, i8over: () => 128, i16over: () => 32768, i32over: () => 2147483648,
  i64over: () => 2n ** 63n, digits: () => "10000000.00", places: () => "1.005", day: () => "2026-02-30",
  nanos: () => "2026-01-01T00:00:00.000000001Z", local: () => "2026-01-01T25:00:00", infinity: () => "Infinity",
  bool: () => true,
}

/** Sends again, with a growing pause, what the server says it can't take now. */
const retried = {}
async function patient(work, refusals = ["OverloadedError", "StorageError"], budget = 120_000) {
  const started = Date.now()
  for (let pause = 500; ; pause = Math.min(pause * 2, 10_000)) {
    try {
      return await work()
    } catch (error) {
      const name = error.constructor.name
      if (!refusals.includes(name)) throw error
      const key = `${name}: ${String(error.message).slice(0, 80)}`
      retried[key] = (retried[key] ?? 0) + 1
      if (Date.now() - started > budget) throw error
      await new Promise(done => setTimeout(done, pause))
    }
  }
}
// A write that was refused as overloaded was not applied. Records are kept for 5 minutes.
const write = work => patient(work, ["OverloadedError"], 900_000)

const answers = {}
for (const task of job.tasks) {
  try {
    if (task.do === "create") {
      const data = JSON.parse(readFileSync(task.data, "utf8"))
      const table = await write(() => db.createTable(modelOf(task.table, task.columns)))
      const count = data.k.length
      let batch = []
      for (let row = 0; row < count; row++) {
        const made = { k: BigInt(data.k[row]) }
        for (const [name, spec] of task.columns) made[name] = toTs(data[name][row], spec)
        batch.push(made)
        if (batch.length === task.batch || row === count - 1) {
          await write(() => table.insertMany(batch))
          batch = []
        }
      }
      answers[task.id] = { inserted: count }
    } else if (task.do === "read") {
      const table = db.table(modelOf(task.table, task.columns))
      const rows = await patient(() => table.collect())
      rows.sort(byKey)
      dump(task.out, task.columns, rows)
      const sample = []
      const wanted = []
      for (let at = 0; at < rows.length; at += Math.max(1, Math.floor(rows.length / 30))) {
        sample.push(await patient(() => table.get(rows[at].k)))
        wanted.push(at)
      }
      dump(task.out + ".get", task.columns, sample)
      answers[task.id] = { rows: rows.length, sampled: wanted }
    } else if (task.do === "arrow") {
      const table = db.table(modelOf(task.table, task.columns))
      const made = await patient(() => table.toArrow())
      writeFileSync(task.out, made)
      answers[task.id] = { bytes: made.length }
    } else if (task.do === "model") {
      // Types that there are none of: what the model says.
      const columns = {
        decimal39: () => decimal(39, 0), decimalScale: () => decimal(5, 6), decimal0: () => decimal(0, 0),
        int128: () => int(128), int24: () => int(24), float16: () => float(16), listNothing: () => list(),
        listUndefined: () => list(undefined), recordNothing: () => record({}), recordUndefined: () => record({ a: undefined }),
        noType: () => ({}), jsType: () => Map,
      }
      try {
        const made = model(task.table, { k: int(), zz_bad: columns[task.case]() }, { key: "k" })
        await db.createTable(made)
        answers[task.id] = { refused: false }
      } catch (error) {
        answers[task.id] = { refused: true, error: error.constructor.name, message: String(error.message) }
      }
    } else if (task.do === "insert") {
      const table = db.table(modelOf(task.table, task.columns))
      const good = { k: 1_000_000n + BigInt(task.id) * 10n }
      const value = bad[task.case]()
      const wrong = { k: good.k + 1n, zz_bad: task.wrap === "list" ? [value] : task.wrap === "record" ? { a: value } : value }
      try {
        await table.insertMany([good, wrong])
        answers[task.id] = { refused: false, stored: fromTs((await table.get(wrong.k))?.zz_bad ?? null, task.columns[0][1]) }
      } catch (error) {
        answers[task.id] = { refused: true, error: error.constructor.name, message: String(error.message) }
      }
    }
  } catch (error) {
    answers[task.id] = { failed: `${error.constructor.name}: ${error.message}` }
  }
}
answers.retried = retried
writeFileSync(job.out, JSON.stringify(answers))
