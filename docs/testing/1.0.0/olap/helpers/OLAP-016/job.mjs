// job.py in TypeScript: one program of a user, which asks for one save() and says what it got.
// It takes the same argument, with "dist", the folder of the built ORM.
import { pathToFileURL } from "node:url"

const spec = JSON.parse(process.argv[2])
const { Database, model, int, decimal, text, date, count, when } = await import(pathToFileURL(spec.dist + "/index.js").href)

const Src = model("src", { id: int(), v: int(), price: decimal(12, 2), name: text(), day: date() })

function query(src, { kind, size }, rows) {
  const last = rows - 1
  const same = { total: Src.price, label: Src.name, day: Src.day }
  if (kind === "fail-zero") return src.select({ k: Src.id, n: Src.v.floordiv(Src.id.sub(last)), ...same })
  if (kind === "fail-key") return src.select({ k: when(Src.id.eq(last), 0).otherwise(Src.id.add(1000000000)), n: Src.v, ...same })
  if (kind === "fail-twice") return src.select({ k: Src.id.mod(1000), n: Src.v, ...same })
  if (size === rows) return src.select({ k: Src.id, n: Src.v, ...same })
  if (size === Math.floor(rows / 10)) return src.where(Src.id.mod(10).eq(4)).select({ k: Src.id, n: Src.v, ...same })
  const totals = { n: count(), total: Src.price.sum(), label: Src.name.max(), day: Src.day.min() }
  // A total without groups has no rows to add up when there are none, so the ORM wants this said.
  if (size === 1) return src.select({ k: Src.id.min().optional(), n: totals.n, total: totals.total.optional(), label: totals.label.optional(), day: totals.day.optional() })
  return src.select({ k: Src.id.mod(size), ...totals })
}

const say = line => process.stdout.write(line + "\n")
const failed = error => ({ ok: false, error: error?.constructor?.name, code: error?.code ?? null, message: String(error?.message).slice(0, 600) })

const db = new Database(spec.url, spec.token, { mode: "olap", timeout: spec.timeout })
const made = query(db.table(Src), spec.job, spec.rows)
say("ready")
await new Promise(resolve => process.stdin.once("data", resolve))
process.stdin.pause()
try {
  const rows = await made.save(spec.table, spec.mode, { job: spec.id })
  say(JSON.stringify({ ok: true, rows: Number(rows) }))
} catch (error) {
  say(JSON.stringify(failed(error)))
}
