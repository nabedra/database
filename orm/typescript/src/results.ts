/** Results arrive by column. This turns them into rows, quickly and with every digit of every integer. */
import { ProtocolError } from "./errors.js"
import { familyOf, isFloat, isInteger, parseType, typeText, type Type } from "./kinds.js"
import { hasFields, isJsonObject, parseJson } from "./transport.js"

export interface ResultColumn { readonly name: string; readonly type: Type }
export type ResultRow = Record<string, unknown>
export interface Page { readonly rows: ResultRow[]; readonly next: string | null }

const envelope = /^\{"request_id":("[^"\\]*"),"data":\{"columns":/
const values = /^,"values":\[/
const ending = /^\],"next":(null|"(?:[^"\\]|\\.)*")\}\}\s*$/
const quote = 34, backslash = 92, open = 91, close = 93, brace = 123, unbrace = 125, comma = 44
const utf8 = new TextDecoder("utf-8", { fatal: true })

/** Where the JSON value that starts here ends. Quick over texts, and it never looks inside them. */
function valueEnd(text: string, start: number): number {
  let depth = 0
  for (let at = start; at < text.length; at++) {
    const code = text.charCodeAt(at)
    if (code === quote) {
      for (;;) {
        at = text.indexOf('"', at + 1)
        if (at < 0) return -1
        let before = at - 1
        while (text.charCodeAt(before) === backslash) before--
        if ((at - before) % 2 === 1) break
      }
    } else if (code === open || code === brace) depth++
    else if ((code === close || code === unbrace) && --depth === 0) return at + 1
  }
  return -1
}

/** The integers of a JSON list. JSON.parse alone would lose digits above 2^53. */
function integers(text: string): (bigint | null)[] {
  // 1.0, 1e3, true, "1" and [1] would all pass for integers below.
  if ([".", "e", "E", '"', "{"].some(other => text.includes(other)) || text.lastIndexOf("[") > 0) throw new SyntaxError("Expected integers")
  const parsed = JSON.parse(text) as unknown[]
  let exact = true
  for (let i = 0; i < parsed.length && exact; i++) {
    const value = parsed[i] as number | null
    if (value === null) continue
    if (Number.isSafeInteger(value)) parsed[i] = BigInt(value)
    else exact = false
  }
  if (exact) return parsed as (bigint | null)[]
  const tokens = text.slice(1, -1).split(",")
  for (let i = 0; i < tokens.length; i++) if (parsed[i] !== null) parsed[i] = BigInt(tokens[i])
  return parsed as (bigint | null)[]
}

/**
 * Read a result as the server writes it, one column at a time. Anything written another way, errors included, goes
 * through the slower and stricter parser.
 */
export function readResult(body: Buffer): unknown {
  const text = utf8.decode(body)
  const start = envelope.exec(text)
  if (start !== null) {
    const columnsEnd = valueEnd(text, start[0].length)
    const list = columnsEnd < 0 ? null : values.exec(text.slice(columnsEnd, columnsEnd + 16))
    if (list !== null) {
      const columns = JSON.parse(text.slice(start[0].length, columnsEnd)) as unknown
      const read: unknown[] = []
      let at = columnsEnd + list[0].length
      while (text.charCodeAt(at) === open) {
        const end = valueEnd(text, at)
        if (end < 0) break
        const type: unknown = Array.isArray(columns) ? (columns[read.length] as unknown[] | undefined)?.[1] : undefined
        const column = text.slice(at, end)
        read.push(typeof type === "string" && /^int\d*\??$/.test(type) ? integers(column)
          : typeof type === "string" && type.includes("int") ? parseJson(column, { integers: "bigint" }) : JSON.parse(column))
        at = end
        if (text.charCodeAt(at) !== comma) break
        at++
      }
      const last = ending.exec(text.slice(at))
      if (last !== null) {
        return { request_id: JSON.parse(start[1]), data: { columns, values: read, next: JSON.parse(last[1]) as unknown } }
      }
    }
  }
  return parseJson(text, { integers: "bigint" })
}

const dayText = /^\d{4}-\d{2}-\d{2}$/
const momentText = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$/
const decimalText = /^-?\d+(?:\.\d+)?$/
const specialFloats: Record<string, number> = { NaN, Infinity, "-Infinity": -Infinity }

/** How to turn a value of the wire into the one the type promises. Null when it already is. */
function decoder(type: Type): ((value: unknown) => unknown) | null {
  const wrong = (): never => { throw new ProtocolError(`Expected ${typeText(type)} values`) }
  if (isInteger(type)) {
    const limit = 2n ** BigInt(type.name === "int" ? 63 : Number(type.name.slice(3)) - 1)
    const fits = (value: unknown): value is bigint => typeof value === "bigint" && value < limit && value >= -limit
    return type.name === "int" ? value => fits(value) ? value : wrong() : value => fits(value) ? Number(value) : wrong()
  }
  if (isFloat(type)) {
    return value => typeof value === "number" ? value
      : typeof value === "bigint" ? Number(value)
      : typeof value === "string" && Object.hasOwn(specialFloats, value) ? specialFloats[value] : wrong()
  }
  const pattern = type.name === "date" ? dayText : type.name === "timestamp" ? momentText : type.name === "decimal" ? decimalText : null
  if (pattern !== null) return value => typeof value === "string" && pattern.test(value) ? value : wrong()
  switch (type.name) {
    case "text": return value => typeof value === "string" ? value : wrong()
    case "bool": return value => typeof value === "boolean" ? value : wrong()
    case "bytes": return value => typeof value === "string" ? new Uint8Array(Buffer.from(value, "base64")) : wrong()
    case "list": {
      const item = optional(type.item!)
      return value => Array.isArray(value) ? value.map(item) : wrong()
    }
    default: {
      const fields = type.fields!.map(([name, field]) => [name, optional(field)] as const)
      return value => isJsonObject(value) ? Object.fromEntries(fields.map(([name, read]) => [name, read(value[name] ?? null)])) : wrong()
    }
  }
}

function optional(type: Type): (value: unknown) => unknown {
  const read = decoder(type)!
  return value => {
    if (value !== null) return read(value)
    if (!type.empty) throw new ProtocolError("A column that can't be empty has an empty value")
    return null
  }
}

/** Check a part of a result against the types the query promises, and make its rows. */
export function decodePage(data: unknown, expected: readonly ResultColumn[]): Page {
  if (!hasFields(data, "columns", "values", "next") || (data.next !== null && (typeof data.next !== "string" || data.next === "")) || !Array.isArray(data.columns) || !Array.isArray(data.values)
      || data.columns.length !== expected.length || data.values.length !== expected.length) {
    throw new ProtocolError("Expected a result with the columns of the query")
  }
  const { columns, values: lists, next } = data as { columns: unknown[]; values: unknown[]; next: string | null }
  const count = expected.length === 0 ? 0 : Array.isArray(lists[0]) ? lists[0].length : -1
  const template: ResultRow = {}
  const decoded = expected.map(({ name, type }, index) => {
    const header = columns[index], list = lists[index]
    if (!Array.isArray(header) || header.length !== 2 || header[0] !== name || familyOf(parseType(header[1])) !== familyOf(type)) {
      throw new ProtocolError(`Expected the column ${name} as ${typeText(type)}`)
    }
    if (!Array.isArray(list) || list.length !== count) throw new ProtocolError("The columns of a result have different lengths")
    Object.defineProperty(template, name, { value: null, writable: true, enumerable: true, configurable: true })
    const read = decoder(type)!
    for (let row = 0; row < count; row++) {
      const value: unknown = list[row]
      if (value !== null) list[row] = read(value)
      else if (!type.empty) throw new ProtocolError(`${name} can't be empty, but the server sent an empty value`)
    }
    return list as unknown[]
  })
  const rows = new Array<ResultRow>(count)
  for (let row = 0; row < count; row++) rows[row] = { ...template }
  for (let index = 0; index < decoded.length; index++) {
    const { name } = expected[index], list = decoded[index]
    for (let row = 0; row < count; row++) rows[row][name] = list[row]
  }
  return { rows, next }
}

/** The rows as a table to look at. Numbers go to the right, long texts are cut. */
export function rowsAsText(columns: readonly ResultColumn[], rows: readonly ResultRow[], more: boolean): string {
  const cell = (value: unknown): string => {
    const text = value === null ? "" : value instanceof Uint8Array ? `${value.length} bytes`
      : typeof value === "object" ? JSON.stringify(value, (_, item: unknown) => typeof item === "bigint" ? String(item) : item)
      : String(value)
    const line = text.replace(/[\x00-\x1f\x7f-\x9f]/g, " ")
    return line.length > 40 ? line.slice(0, 39) + "…" : line
  }
  const cells = rows.map(row => columns.map(({ name }) => cell(row[name])))
  const widths = columns.map(({ name }, index) => Math.max(name.length, ...cells.map(row => row[index].length)))
  const right = columns.map(({ type }) => isInteger(type) || isFloat(type) || type.name === "decimal")
  const line = (parts: readonly string[]) =>
    parts.map((part, index) => right[index] ? part.padStart(widths[index]) : part.padEnd(widths[index])).join("  ").trimEnd()
  const lines = [line(columns.map(({ name }) => name)), widths.map(width => "-".repeat(width)).join("  "), ...cells.map(line)]
  if (rows.length === 0) lines.push("(no rows)")
  else if (more) lines.push("(more rows)")
  return lines.join("\n")
}

/** One row as an object of the wire, as table.get answers. */
export function decodeRow(data: unknown, columns: readonly ResultColumn[]): ResultRow {
  if (!isJsonObject(data)) throw new ProtocolError("Expected a row")
  return Object.fromEntries(columns.map(({ name, type }) => {
    // Another program may have added columns, and those are not in the model.
    if (!Object.hasOwn(data, name)) throw new ProtocolError("The server sent a row without all the columns of the table")
    return [name, optional(type)(data[name])]
  }))
}
