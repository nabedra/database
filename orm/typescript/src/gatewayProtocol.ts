import { hasFields, isJsonObject, parseJson, type JsonObject } from "./transport.js"

export const maxBody = 8 * 1024 * 1024
export const mutations = new Set([
  "table.create", "table.drop", "table.add_column", "table.drop_column", "table.insert", "table.insert_many", "table.update",
  "table.upsert", "table.delete", "table.load", "query.save",
])

const fieldsByOperation: ReadonlyMap<string, readonly string[]> = new Map([
  ["table.create", ["name", "columns", "key", "format"]],
  ["table.describe", ["name"]],
  ["table.describe_id", ["table_id"]],
  ["table.list", []],
  ["table.drop", ["table_id"]],
  ["table.add_column", ["table_id", "column"]],
  ["table.drop_column", ["table_id", "column"]],
  ["table.insert", ["table_id", "row"]],
  ["table.insert_many", ["table_id", "columns", "values"]],
  ["table.get", ["table_id", "key"]],
  ["table.update", ["table_id", "key", "values"]],
  ["table.upsert", ["table_id", "row"]],
  ["table.delete", ["table_id", "key"]],
  ["table.load", ["table_id", "files", "format", "bad_rows"]],
  ["files.describe", ["files", "format"]],
  ["table.export", ["table_id", "path"]],
  ["query.collect", ["plan"]],
  ["query.count", ["plan"]],
  ["query.explain", ["plan"]],
  ["query.save", ["plan", "name", "mode", "job"]],
])
const fieldsByStep: ReadonlyMap<unknown, readonly string[]> = new Map([
  ["where", ["all"]], ["select", ["columns"]], ["join", ["with", "on", "how"]], ["sort", ["by"]], ["limit", ["rows", "skip", "per"]],
  ["distinct", []], ["union", ["with"]], ["explode", ["column"]],
])

export type GatewayValue = string | number | bigint | boolean | null
  | readonly GatewayValue[] | GatewayRecord
export interface GatewayRecord {
  readonly [key: string]: GatewayValue
}

export function requireProtocol(ok: unknown): asserts ok {
  if (!ok) throw new TypeError("Invalid Nabedra Database protocol")
}

export function identity(value: unknown): string {
  requireProtocol(typeof value === "string" && /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}(?![\s\S])/.test(value))
  return value
}

function identifier(value: unknown): asserts value is string {
  requireProtocol(typeof value === "string" && /^[A-Za-z_][A-Za-z0-9_]{0,63}(?![\s\S])/.test(value))
}

export function fields(value: unknown, expected: readonly string[]): asserts value is JsonObject {
  requireProtocol(hasFields(value, expected))
}

function scalar(value: unknown): void {
  if (typeof value === "bigint") {
    requireProtocol(value >= -(1n << 63n) && value < 1n << 63n)
    return
  }
  requireProtocol(typeof value === "string" || typeof value === "boolean" || Number.isFinite(value))
}

function text(value: unknown): asserts value is string {
  requireProtocol(typeof value === "string" && value.length > 0 && value.length <= 65_536)
}

/** A value of a table. Lists and records hold others, and load() has limited how deep. */
function cell(value: unknown): void {
  if (Array.isArray(value)) value.forEach(cell)
  else if (isJsonObject(value)) row(value)
  else if (value !== null) scalar(value)
}

function row(value: unknown): void {
  requireProtocol(isJsonObject(value) && Object.keys(value).length <= 128)
  for (const [key, item] of Object.entries(value)) {
    identifier(key)
    cell(item)
  }
}

function names(value: unknown): asserts value is string[] {
  requireProtocol(Array.isArray(value) && value.length > 0 && value.length <= 128)
  value.forEach(identifier)
  requireProtocol(new Set(value).size === value.length)
}

function typed(value: unknown): asserts value is [string, string] {
  requireProtocol(Array.isArray(value) && value.length === 2)
  identifier(value[0])
  text(value[1])
}

function files(value: JsonObject, badRows: readonly unknown[]): void {
  text(value.files)
  requireProtocol(["parquet", "csv", "json"].includes(value.format as string) && badRows.includes(value.bad_rows))
}

/** Where a plan reads and its steps. The server checks the expressions. */
function source({ from, steps }: JsonObject): void {
  requireProtocol(isJsonObject(from))
  if (Object.hasOwn(from, "table")) {
    fields(from, ["table", "columns"])
    identity(from.table)
    names(from.columns)
  } else {
    fields(from, ["files", "format", "columns", "bad_rows"])
    files(from, ["stop", "skip", "keep"])
    requireProtocol(isJsonObject(from.columns))
  }
  requireProtocol(Array.isArray(steps) && steps.length <= 1024)
  for (const step of steps as unknown[]) {
    requireProtocol(isJsonObject(step))
    const { do: name, ...rest } = step
    const known = fieldsByStep.get(name)
    requireProtocol(known !== undefined && Object.keys(rest).every(key => known.includes(key)))
    if (known.includes("with")) {
      fields(rest.with, ["from", "steps"])
      source(rest.with)
    }
  }
}

export function operationPayload(name: unknown, value: unknown): asserts value is JsonObject {
  requireProtocol(typeof name === "string")
  if (name === "table.list_page") {
    requireProtocol(isJsonObject(value) && Object.keys(value).every(key => key === "limit" || key === "cursor"))
    const { limit, cursor } = value
    requireProtocol(limit === null || limit === undefined || typeof limit === "bigint" && limit >= 1n && limit <= 1000n)
    if (cursor !== null && cursor !== undefined) identity(cursor)
    return
  }
  if (name === "query.collect" && isJsonObject(value)) {
    if (Object.hasOwn(value, "next")) {
      fields(value, ["next"])
      text(value.next)
      return
    }
    if (Object.hasOwn(value, "format")) {
      requireProtocol(value.format === "arrow")
      const { format: _, ...rest } = value
      value = rest
    }
  }
  const expected = fieldsByOperation.get(name)
  requireProtocol(expected)
  fields(value, expected)
  if (Object.hasOwn(value, "table_id")) identity(value.table_id)
  if (Object.hasOwn(value, "name")) identifier(value.name)
  if (Object.hasOwn(value, "plan")) {
    fields(value.plan, ["version", "from", "steps"])
    requireProtocol(value.plan.version === 2n)
    source(value.plan)
  }
  if (Object.hasOwn(value, "row")) row(value.row)
  if (name === "table.create") {
    const { columns, key } = value
    requireProtocol(Array.isArray(columns))
    columns.forEach(typed)
    const found = columns.map(([column]) => column as unknown)
    names(found)
    requireProtocol(found.includes(key as string) && value.format === "parquet")
  } else if (name === "table.insert_many") {
    names(value.columns)
    const lists: unknown = value.values
    requireProtocol(Array.isArray(lists) && lists.length === value.columns.length && lists.every(list => Array.isArray(list)))
    const rows = (lists[0] as unknown[]).length
    requireProtocol(rows > 0 && rows <= 10_000 && lists.every(list => (list as unknown[]).length === rows))
    cell(lists)
  } else if (name === "table.add_column") {
    typed(value.column)
  } else if (name === "table.drop_column") {
    identifier(value.column)
  } else if (name === "query.save") {
    requireProtocol(["create", "append", "replace", "merge"].includes(value.mode as string))
    if (value.job !== null) text(value.job)
  } else if (name === "table.load") {
    files(value, ["stop", "skip"])
  } else if (name === "table.export") {
    text(value.path)
  } else if (name === "files.describe") {
    files(value, [undefined])
  } else if (Object.hasOwn(value, "key")) {
    requireProtocol(typeof value.key === "string" || typeof value.key === "bigint")
    scalar(value.key)
    if (Object.hasOwn(value, "values")) row(value.values)
  }
}

export function load(raw: Uint8Array): unknown {
  requireProtocol(raw instanceof Uint8Array && raw.byteLength <= maxBody)
  let depth = 0
  let quoted = false
  let escaped = false
  for (const byte of raw) {
    if (quoted) {
      if (escaped) escaped = false
      else if (byte === 92) escaped = true
      else if (byte === 34) quoted = false
    } else if (byte === 34) {
      quoted = true
    } else if (byte === 91 || byte === 123) {
      requireProtocol(++depth <= 96)
    } else if (byte === 93 || byte === 125) {
      --depth
    }
  }
  const value = parseJson(raw, { integers: "bigint" })
  checkStrings(value)
  return value
}

function checkStrings(value: unknown): void {
  if (typeof value === "string") {
    requireProtocol(value.isWellFormed())
  } else if (Array.isArray(value)) {
    for (const item of value) checkStrings(item)
  } else if (isJsonObject(value)) {
    for (const [key, item] of Object.entries(value)) {
      requireProtocol(key.isWellFormed())
      checkStrings(item)
    }
  }
}

export function freeze(value: unknown): GatewayValue {
  if (typeof value === "bigint") {
    const number = Number(value)
    return Number.isSafeInteger(number) ? number : value
  }
  if (Array.isArray(value)) return Object.freeze(value.map(freeze))
  if (isJsonObject(value)) {
    return Object.freeze(Object.fromEntries(Object.entries(value).map(([key, item]) => [key, freeze(item)])))
  }
  requireProtocol(value === null || typeof value === "string" || typeof value === "boolean" || typeof value === "number")
  return value
}
