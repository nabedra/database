import { ProtocolError, ValidationError } from "./errors.js"
import { hasFields, isJsonObject, type JsonObject, type Transport } from "./transport.js"
import { maxColumns, validateIdentifier, validateValue, type Scalar, type ScalarType, type Schema } from "./validation.js"

type Side = "left" | "right"
type QualifiedColumn = readonly [Side, string]
type Aggregate = readonly ["count"] | readonly ["sum", Side, string]

type JoinKeys = {
  leftOn: string
  rightOn: string
}

export type RawJoinOptions = JoinKeys & {
  leftColumns?: readonly string[]
  rightColumns?: readonly string[]
  groupBy?: never
  aggregates?: never
}

export type GroupedJoinOptions = JoinKeys & {
  groupBy: readonly QualifiedColumn[]
  aggregates: Readonly<Record<string, Aggregate>>
  leftColumns?: never
  rightColumns?: never
}

export type JoinOptions = RawJoinOptions | GroupedJoinOptions

export type JoinPair = [left: (Scalar | null)[], right: (Scalar | null)[]]
export interface JoinGroup {
  key: (Scalar | null)[]
  values: Record<string, bigint | null>
}

interface JoinTable {
  readonly id: string
  readonly schema: Schema
  readonly nullableColumns: readonly string[]
}

interface CheckedColumn {
  name: string
  type: ScalarType
  nullable: boolean
}

type Output =
  | { kind: "rows"; left: CheckedColumn[]; right: CheckedColumn[] }
  | { kind: "grouped"; columns: [Side, CheckedColumn][]; aggregates: [label: string, sum: QualifiedColumn | null][] }

type JoinResult = JoinPair[] | JoinGroup[]

function column(table: JoinTable, columnName: unknown): CheckedColumn {
  const name = validateIdentifier(columnName)
  const schema = table.schema
  if (!Object.hasOwn(schema, name)) throw new ValidationError("Unknown join column " + name)
  return { name, type: schema[name], nullable: table.nullableColumns.includes(name) }
}

function list(data: unknown, maximum: number, label: string): unknown[] {
  if (!Array.isArray(data) || data.length === 0 || data.length > maximum) {
    throw new ValidationError(label + " requires an ordered list of 1 to " + maximum + " entries")
  }
  return data
}

function projection(table: JoinTable, names: readonly string[] | undefined, label: string): CheckedColumn[] {
  const selected = names === undefined ? Object.keys(table.schema).sort() : list(names, maxColumns, label)
  return selected.map(name => column(table, name))
}

function values(data: unknown, columns: CheckedColumn[]): (Scalar | null)[] {
  if (!Array.isArray(data) || data.length !== columns.length) throw new ProtocolError("Invalid positional join values")
  return columns.map(({ name, type, nullable }, i) => data[i] === null && nullable ? null : validateValue(data[i], type, name))
}

type Input = { table_id: string; key: string }

/** An immutable native join request. Collect returns one complete bounded result. */
export class JoinQuery<Result extends JoinResult = JoinResult> {
  readonly #transport: Transport
  readonly #left: Input
  readonly #right: Input
  readonly #output: Output
  readonly #limit: number | bigint | null

  constructor(transport: Transport, left: Input, right: Input, output: Output, limit: number | bigint | null = null) {
    this.#transport = transport
    this.#left = left
    this.#right = right
    this.#output = output
    this.#limit = limit
    Object.freeze(this)
  }

  limit(n: number | bigint): JoinQuery<Result> {
    if (!(typeof n === "bigint" ? n >= 0n : Number.isSafeInteger(n) && n >= 0)) {
      throw new ValidationError("Join limit must be a nonnegative integer")
    }
    return new JoinQuery<Result>(this.#transport, this.#left, this.#right, this.#output, n)
  }

  collect(): Promise<Result> {
    const output = this.#output
    const encode: JsonObject = output.kind === "rows"
      ? { kind: "rows", left_columns: output.left.map(col => col.name), right_columns: output.right.map(col => col.name) }
      : { kind: "grouped", columns: output.columns.map(([side, col]) => ({ side, column: col.name })),
          aggregates: output.aggregates.map(([label, sum]) => sum === null
            ? { fn: "count", label } : { fn: "sum", label, column: { side: sum[0], column: sum[1] } }) }
    return this.#transport.join(
      { left: this.#left, right: this.#right, limit: this.#limit, output: encode },
      data => (output.kind === "rows" ? this.#rows(data, output) : this.#groups(data, output)) as Result,
    )
  }

  #results(data: unknown, field: string): unknown[] {
    if (!isJsonObject(data) || !hasFields(data, field) || !Array.isArray(data[field])) {
      throw new ProtocolError("Invalid join result envelope")
    }
    const rows = data[field]
    if (this.#limit !== null && rows.length > this.#limit) throw new ProtocolError("Join result exceeds its requested limit")
    return rows
  }

  #rows(data: unknown, output: Extract<Output, { kind: "rows" }>): JoinPair[] {
    return this.#results(data, "rows").map(pair => {
      if (!Array.isArray(pair) || pair.length !== 2) throw new ProtocolError("Invalid join pair")
      return [values(pair[0], output.left), values(pair[1], output.right)]
    })
  }

  #groups(data: unknown, output: Extract<Output, { kind: "grouped" }>): JoinGroup[] {
    const keys = output.columns.map(([, field]) => field)
    const labels = output.aggregates.map(([label]) => label)
    return this.#results(data, "groups").map(group => {
      if (!isJsonObject(group) || !hasFields(group, "key", "values")
          || !isJsonObject(group.values) || !hasFields(group.values, ...labels)) {
        throw new ProtocolError("Invalid grouped join result")
      }
      const source = group.values
      const entries = output.aggregates.map(([label, sum]) => {
        const value = source[label]
        if (sum !== null) return [label, value === null ? null : validateValue(value, BigInt, label) as bigint] as const
        if (typeof value !== "string" || !/^(?:0|[1-9][0-9]*)(?![\s\S])/.test(value)) {
          throw new ProtocolError("Expected an exact nonnegative join count")
        }
        return [label, BigInt(value)] as const
      })
      return { key: values(group.key, keys), values: Object.fromEntries(entries) }
    })
  }
}

export function buildJoin(transport: Transport, left: JoinTable, right: JoinTable, options: JoinOptions): JoinQuery {
  if (!isJsonObject(options)) throw new ValidationError("Expected join options")
  const leftKey = column(left, options.leftOn)
  const rightKey = column(right, options.rightOn)
  if (leftKey.type !== rightKey.type || leftKey.type === Number) {
    throw new ValidationError("Join keys require the same int64, bool or UTF-8 type")
  }
  const l = { table_id: left.id, key: leftKey.name }
  const r = { table_id: right.id, key: rightKey.name }
  if (options.groupBy === undefined && options.aggregates === undefined) {
    return new JoinQuery(transport, l, r, { kind: "rows",
      left: projection(left, options.leftColumns, "Left projection"),
      right: projection(right, options.rightColumns, "Right projection"),
    })
  }
  if (options.leftColumns !== undefined || options.rightColumns !== undefined) {
    throw new ValidationError("Grouped joins replace raw projections")
  }
  const qualified = (value: unknown): [Side, CheckedColumn] => {
    if (!Array.isArray(value) || value.length !== 2 || (value[0] !== "left" && value[0] !== "right")) {
      throw new ValidationError("Qualified column must specify left or right")
    }
    const [side, name] = value
    return [side, column(side === "left" ? left : right, name)]
  }
  const columns = list(options.groupBy, 4, "Grouping columns").map(qualified)
  if (!isJsonObject(options.aggregates)) throw new ValidationError("Expected labeled join aggregates")
  const entries = Object.entries(options.aggregates)
  const aggregates: [string, QualifiedColumn | null][] = list(entries, 64, "Join aggregates").map((_, index) => {
    const [name, value] = entries[index]
    const label = validateIdentifier(name)
    if (!Array.isArray(value)) throw new ValidationError("Invalid join aggregate")
    if (value.length === 1 && value[0] === "count") return [label, null]
    if (value.length === 3 && value[0] === "sum") {
      const [side, field] = qualified(value.slice(1))
      if (field.type !== BigInt) throw new ValidationError("Join SUM requires an int64 column")
      return [label, [side, field.name]]
    }
    throw new ValidationError("Join aggregates support COUNT(*) and SUM(int64)")
  })
  return new JoinQuery(transport, l, r, { kind: "grouped", columns, aggregates })
}
