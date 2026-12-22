// orm/contract/olap/plan-vectors.json over HTTP: each question sends its plan and reads its answer, and each mistake sends
// nothing and says its message on the line that has it.
import assert from "node:assert/strict"
import { readFileSync } from "node:fs"
import { test } from "node:test"

import { functionNames } from "../dist/expression.js"
import { QueryError } from "../dist/index.js"
import { Refuse, localServer, result, samples } from "./localServer.mjs"
import { cannotHappen, mistakes } from "../build/planMistakes.js"
import { queries } from "../build/planQueries.js"
import { tpch } from "../build/planTpch.js"

const contract = name => JSON.parse(readFileSync(new URL(`../../contract/olap/${name}`, import.meta.url), "utf8"))
const vectors = contract("plan-vectors.json")
const kinds = { text: "string", int: "bigint", float: "number", bool: "boolean", decimal: "string", date: "string", timestamp: "string" }

test("each question sends its plan and reads its answer", async t => {
  const cases = new Map(vectors.queries.map(each => [each.name, each]))
  let prefix = "", columns = []
  const { seen, database } = await localServer(t, (operation, { name }) => {
    if (operation !== "table.describe") return result(columns, columns.map(([, kind]) => samples(kind)))
    const found = vectors.tables[prefix + name]
    if (found === undefined) throw new Refuse(404, "not_found")
    return { id: found.id, name: found.name, columns: found.columns, key: found.key, format: "parquet" }
  })
  for (const [group, before] of [[queries, ""], [tpch, "tpch "]]) {
    prefix = before
    const databases = { olap: database("olap"), oltp: database("oltp") }
    for (const [name, ask] of Object.entries(group)) {
      const wanted = cases.get(before + name)
      assert.ok(wanted, `${name} is not in the vectors`)
      cases.delete(before + name)
      await t.test(wanted.name, async () => {
        columns = wanted.result
        const query = ask(databases[wanted.engine ?? "olap"])
        seen.length = 0
        const rows = await query.collect()
        const [operation, payload] = seen.pop()
        assert.equal(operation, "query.collect")
        assert.deepEqual(payload, { plan: wanted.plan })
        assert.ok(seen.every(([each]) => each === "table.describe"))
        assert.equal(rows.length, 2)
        rows.forEach((row, at) => {
          assert.deepEqual(Object.keys(row), columns.map(([column]) => column))
          for (const [column, kind] of columns) {
            if (kind.endsWith("?") && at === 1) assert.equal(row[column], null)
            else assert.equal(typeof row[column], kinds[kind.replace(/[?(<].*/, "")] ?? "object", `${column}, ${kind}`)
          }
        })
      })
    }
  }
  assert.deepEqual([...cases.keys()], [])
})

test("the ORM has every function of the contract and no other", () => {
  const functions = Object.entries(contract("functions.json")).filter(([title, group]) => Array.isArray(group) && title !== "columns")
    .flatMap(([, group]) => group.map(([name]) => name))
  assert.equal(functions.length, 119)
  assert.deepEqual([...functionNames].sort(), functions.sort())
})

test("each mistake is found before anything is sent, on the line that has it", async t => {
  const { seen, database } = await localServer(t, () => { throw new Refuse(500, "internal") })
  const databases = { olap: database("olap"), oltp: database("oltp") }
  const source = readFileSync(new URL("../build/planMistakes.js", import.meta.url), "utf8").split("\n")
  const starts = new Map(source.flatMap((line, index) => {
    const name = /^\s+(?:"([^"]+)"|(\w+)): db =>/.exec(line)
    return name === null ? [] : [[name[1] ?? name[2], index + 1]]
  }))
  const left = new Set(vectors.mistakes.filter(({ only }) => only !== "python").map(({ name }) => name))
  for (const [name, ask] of Object.entries(mistakes)) {
    const wanted = vectors.mistakes.find(each => each.name === name)
    assert.ok(wanted, `${name} is not in the vectors`)
    left.delete(name)
    await t.test(name, async () => {
      let error = null
      try { await ask(databases[wanted.engine ?? "olap"]) } catch (caught) { error = caught }
      const message = wanted.message.replace(/\{(\d)\}/g, (_, at) => wanted.names[Number(at)][1])
      assert.equal(error?.message, message)
      assert.ok(error instanceof QueryError)
      const [, first] = error.stack.slice(error.stack.indexOf(message) + message.length).split("\n")
      const line = Number(/planMistakes\.js:(\d+)/.exec(first)?.[1])
      const next = Math.min(...[...starts.values(), source.length].filter(each => each > starts.get(name)))
      assert.ok(line >= starts.get(name) && line < next, `${name}: ${first}`)
    })
  }
  for (const name of Object.keys(cannotHappen)) assert.ok(left.delete(name), `${name} is not in the vectors`)
  assert.deepEqual([...left], [])
  assert.deepEqual(seen, [])
})
