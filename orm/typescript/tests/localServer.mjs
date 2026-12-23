// A small server on this machine that records each request and gives prepared answers.
import { once } from "node:events"
import http from "node:http"

import { Database } from "../dist/index.js"

export const TABLE = "12345678-1234-4234-8234-123456789abc"
export const OTHER = "22345678-1234-4234-8234-123456789abc"

/** An answer with an error. */
export class Refuse extends Error {
  constructor(status, code, message = "refused", outcome = "not_applied") {
    super(code)
    this.status = status
    this.error = { code, message, outcome }
  }
}

const written = value => Buffer.from(JSON.stringify(value, (_, each) => typeof each === "bigint" ? JSON.rawJSON(String(each)) : each))

/** `answer(operation, payload)` gives the data, or throws Refuse. An Arrow answer is { arrow, next }. */
export async function localServer(t, answer) {
  const seen = []
  const server = http.createServer(async (request, response) => {
    const parts = []
    for await (const part of request) parts.push(part)
    const { operation, payload, request_id } = JSON.parse(Buffer.concat(parts).toString())
    seen.push([operation, payload])
    let status = 200, headers = { "content-type": "application/json" }, body
    try {
      const data = await answer(operation, payload)
      if (data?.arrow === undefined) body = written({ request_id, data })
      else {
        body = data.arrow
        headers = { "content-type": "application/vnd.apache.arrow.stream", ...(data.next == null ? {} : { "x-nabedra-next": data.next }) }
      }
    } catch (error) {
      if (!(error instanceof Refuse)) console.error(error)
      status = error.status ?? 500
      body = written({ request_id, error: error.error ?? { code: "internal", message: String(error), outcome: "not_applied" } })
    }
    response.writeHead(status, { ...headers, "content-length": String(body.length) }).end(body)
  })
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  t.after(async () => {
    server.closeAllConnections()
    server.close()
    await once(server, "close")
  })
  return { seen, database: (mode = "olap", options = {}) => new Database(`http://127.0.0.1:${server.address().port}`, "test", { mode, ...options }) }
}

export const table = (name, columns, key = "id", id = TABLE) => ({ id, name, columns, key, format: "parquet" })
export const result = (columns, values, next = null) => ({ columns, values, next })

const some = {
  text: ["ES", "Añó\n\"\\"], int: [9007199254740993n, -1n], small: [100, -1], float: [1.5, "NaN"], bool: [true, false], decimal: ["10.00", "-0.05"],
  date: ["2026-12-22", "0001-01-01"], bytes: ["AP8=", ""], timestamp: ["2026-12-22T10:00:00.000001Z", "1969-12-31T23:59:59.000000Z"],
}
/** Two values of a type as the server writes it. The second one is empty when the type can be. */
export function samples(kind) {
  const empty = kind.endsWith("?")
  const type = empty ? kind.slice(0, -1) : kind
  let found
  if (type.startsWith("list(")) found = [samples(type.slice(5, -1)), []]
  else if (type.startsWith("record{")) {
    const fields = []
    let depth = 0, start = 7
    for (let at = 7; at < type.length; at++) {
      if ("({".includes(type[at])) depth++
      if ((type[at] === "," && depth === 0) || at === type.length - 1) { fields.push(type.slice(start, at).trim().split(/\s*:\s*(.*)/)); start = at + 1 }
      if (")}".includes(type[at])) depth--
    }
    const parts = fields.map(([name, each]) => [name, samples(each)])
    found = [0, 1].map(at => Object.fromEntries(parts.map(([name, values]) => [name, values[at]])))
  } else found = some[/^int\d+$/.test(type) ? "small" : type.replace(/\(.*/, "").replace(/\d+$/, "")]
  return empty ? [found[0], null] : [...found]
}
