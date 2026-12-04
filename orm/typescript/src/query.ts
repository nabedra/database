import type { RecordBatch } from "apache-arrow"
import {
  aggregateOwner, isAggregate, type Aggregate, type AggregateFunction, type AggregateMap, type AggregatesOf,
} from "./agg.js"
import { ProtocolError, ValidationError } from "./errors.js"
import {
  Expr, andExpressions, boundColumnName, checkColumnOwner, col, expressionToWire, type BoundColumn,
} from "./expr.js"
import {
  batchStream, streamSnapshot, type BatchStream, type StreamOptions, type StreamSnapshot,
} from "./stream.js"
import { tableTransport, type Table } from "./table.js"
import type { JsonObject } from "./transport.js"
import {
  decodeRow, isRecord, uint64Max, validateIdentifier, validateSchema, validateValue,
  type Column, type DefaultNullable, type Filters, type RowOf, type Scalar, type ScalarType, type Schema,
} from "./validation.js"

type QueryLimit = number | bigint
type ValueOf<S extends Schema, C> = C extends Column<S> ? ReturnType<S[C]> : Scalar
/** Value aggregates can return null when there are no non-null inputs. */
type AggregateValue<S extends Schema, A, N extends string, Single extends boolean> =
  A extends Aggregate<"count"> ? bigint
  : A extends Aggregate<infer F, infer C>
    ? (F extends "avg" ? number : ValueOf<S, C>) | (Single extends true ? null : C extends N ? null : never)
  : Scalar | null
type AggregateRowOf<S extends Schema, K extends Column<S>, A extends AggregateMap, N extends string> =
  Pick<RowOf<S, N>, K> & {
  -readonly [P in keyof A]: AggregateValue<S, A[P], N, [K] extends [never] ? true : false>
}
type QueryRow<S extends Schema, C extends Column<S>, K extends Column<S>, A extends AggregateMap | null, N extends string> =
  [A] extends [AggregateMap]
    ? { [P in keyof AggregateRowOf<S, K, A, N>]: AggregateRowOf<S, K, A, N>[P] }
    : Pick<RowOf<S, N>, C>
type OrderColumn<S extends Schema, A extends AggregateMap | null> =
  Column<S> | (A extends AggregateMap ? keyof A & string : never)

interface QueryState {
  readonly table: { id: string }
  readonly schema: Schema
  readonly nullableColumns: ReadonlySet<string>
  readonly selection: string[] | null
  readonly predicate: Expr | null
  readonly groupBy: readonly string[] | null
  readonly aggregates: readonly (readonly [string, Aggregate])[] | null
  readonly order: { column: string; desc: boolean; bound: boolean } | null
  readonly limit: QueryLimit | null
}

interface ResultColumn {
  readonly name: string
  readonly kind: ScalarType
  readonly nullable: boolean
  readonly isCount?: boolean
}

const states = new WeakMap<object, QueryState>()
const maxResultRows = 10_000
const maxGroupBy = 16
const maxAggregates = 64
const aggregateTypes: ReadonlyMap<AggregateFunction, readonly ScalarType[]> = new Map([
  ["count", [BigInt, Number, String, Boolean]],
  ["sum", [BigInt, Number]], ["avg", [BigInt, Number]],
  ["min", [BigInt, Number, String]], ["max", [BigInt, Number, String]],
])
const typeNames: ReadonlyMap<ScalarType, string> = new Map<ScalarType, string>([
  [BigInt, "bigint"], [Number, "number"], [String, "string"], [Boolean, "boolean"],
])

function decodeCount(value: unknown, allowNumeric = false): bigint {
  if (typeof value === "string" && /^(?:0|[1-9][0-9]*)(?![\s\S])/.test(value)) return BigInt(value)
  if (allowNumeric && typeof value === "bigint" && value >= 0n && value <= uint64Max) return value
  throw new ProtocolError("Expected an exact nonnegative count")
}

function stateOf(query: object): QueryState {
  const state = states.get(query)
  if (state === undefined) throw new TypeError("Expected a query")
  return state
}

function replace<
  S extends Schema, C extends Column<S>, K extends Column<S>, A extends AggregateMap | null, N extends string,
>(state: QueryState, changes: Partial<QueryState>): Query<S, C, K, A, N> {
  const query: Query<S, C, K, A, N> = Object.create(Query.prototype)
  states.set(query, { ...state, ...changes })
  Object.freeze(query)
  return query
}

function checkColumn(schema: Schema, column: string): void {
  validateIdentifier(column)
  if (!Object.hasOwn(schema, column)) throw new ValidationError(`Unknown column '${column}'`)
}

function queryColumnName(column: string | BoundColumn, state: QueryState): string {
  return typeof column === "string" ? column : boundColumnName(column, state.table)
}

/** Run the checks that span several builders. */
function checkQuery(state: QueryState): void {
  const { aggregates, groupBy, order } = state
  if (aggregates === null) {
    if (groupBy !== null) {
      throw new ValidationError("groupBy requires aggregate(); add an aggregate such as { orders: agg.count() }")
    }
    if (order !== null && !Object.hasOwn(state.schema, order.column)) {
      throw new ValidationError(`Unknown column '${order.column}'`)
    }
    return
  }
  if (state.selection !== null) {
    throw new ValidationError(
      "select cannot be combined with aggregate(); the result columns are the groupBy columns and the aggregate names",
    )
  }
  const keys = groupBy ?? []
  for (const [name] of aggregates) {
    if (keys.includes(name)) {
      throw new ValidationError(`Aggregate name '${name}' is also a groupBy column; choose another name`)
    }
  }
  if (order !== null && !keys.includes(order.column)) {
    if (order.bound) {
      throw new ValidationError(`Bound orderBy column '${order.column}' must be a groupBy column`)
    }
    if (!aggregates.some(([name]) => name === order.column)) {
      throw new ValidationError(`orderBy column '${order.column}' must be a groupBy column or an aggregate name`)
    }
  }
}

function toWire(state: QueryState): JsonObject {
  checkQuery(state)
  return {
    select: state.selection === null ? null : [...state.selection],
    filter: state.predicate === null ? null : expressionToWire(state.predicate, state.schema, state.table),
    group_by: state.groupBy === null ? null : [...state.groupBy],
    aggregates: state.aggregates === null
      ? null
      : state.aggregates.map(([name, aggregate]) => ({ name, fn: aggregate.fn, column: aggregate.column })),
    order_by: state.order === null ? null : { column: state.order.column, desc: state.order.desc },
    limit: state.limit,
  }
}

function projectedSchema(state: QueryState): Schema {
  if (state.selection === null) return state.schema
  return Object.fromEntries(state.selection.map((column) => [column, state.schema[column]]))
}

function streamSchema(state: QueryState): Schema {
  if (state.groupBy !== null || state.aggregates !== null) {
    throw new ValidationError("Aggregate queries cannot be streamed; use collect()")
  }
  return projectedSchema(state)
}

/** The result columns of an aggregate query, with their types and whether they can be null. */
function aggregateColumns(state: QueryState, aggregates: NonNullable<QueryState["aggregates"]>): ResultColumn[] {
  const keys = state.groupBy ?? []
  return [
    ...keys.map((name) => ({ name, kind: state.schema[name], nullable: state.nullableColumns.has(name) })),
    ...aggregates.map(([name, { fn, column }]) => ({
      name,
      kind: fn === "count" ? BigInt : fn === "avg" ? Number : state.schema[column!],
      nullable: fn !== "count" && (state.groupBy === null || state.nullableColumns.has(column!)),
      isCount: fn === "count",
    })),
  ]
}

function decodeResultRow(data: unknown, columns: readonly ResultColumn[]): Record<string, Scalar | null> {
  if (!isRecord(data) || Object.keys(data).length !== columns.length
    || columns.some(({ name }) => !Object.hasOwn(data, name))) {
    throw new ProtocolError("Row must contain exactly the result columns")
  }
  return Object.fromEntries(columns.map(({ name, kind, nullable, isCount }) => {
    const value = data[name]
    return [name, isCount ? decodeCount(value) : nullable && value === null ? null : validateValue(value, kind, name)]
  }))
}

/**
 * An immutable query. Each terminal operation observes a fresh snapshot.
 *
 * Builders can be called in any order and a repeated call replaces the previous setting. Checks that involve
 * several builders, such as groupBy without aggregate, run when a terminal method is called.
 */
export class Query<
  S extends Schema = Schema,
  C extends Column<S> = Column<S>,
  K extends Column<S> = never,
  A extends AggregateMap | null = null,
  N extends string = DefaultNullable<S>,
> {
  constructor(table: Pick<Table<S, Column<S>, N>, "id" | "key" | "schema" | "nullableColumns">) {
    states.set(this, {
      table,
      schema: validateSchema(table.schema, table.key),
      nullableColumns: new Set(table.nullableColumns),
      selection: null,
      predicate: null,
      groupBy: null,
      aggregates: null,
      order: null,
      limit: null,
    })
    Object.freeze(this)
  }

  /** Return only these columns. Not available together with aggregate(). */
  select<P extends Column<S>>(...columns: (P | BoundColumn<P>)[]): Query<S, P, K, A, N> {
    if (columns.length === 0) throw new ValidationError("Select requires at least one column")
    const state = stateOf(this)
    const names = columns.map(column => queryColumnName(column, state))
    for (const name of names) checkColumn(state.schema, name)
    if (new Set(names).size !== names.length) {
      throw new ValidationError("Selected columns must be unique")
    }
    return replace(state, { selection: names })
  }

  /** Keep rows matching expr and every column-value filter. Filters run before grouping. */
  where(expr: Expr | Filters<S> | null = null, filters: Filters<S> = {}): Query<S, C, K, A, N> {
    const state = stateOf(this)
    if (!isRecord(filters)) throw new ValidationError("Filters must be a mapping")
    const predicates = state.predicate === null ? [] : [state.predicate]
    if (expr instanceof Expr) {
      predicates.push(expr)
    } else if (expr !== null) {
      if (!isRecord(expr) || Object.keys(filters).length > 0) {
        throw new ValidationError("Filter must be an Expr or a mapping")
      }
      filters = expr
    }
    for (const [column, value] of Object.entries(filters)) predicates.push(col(column).eq(value as Scalar))
    const predicate = predicates.length > 1 ? andExpressions(predicates) : predicates[0] ?? null
    if (predicate !== null) expressionToWire(predicate, state.schema, state.table)
    return replace(state, { predicate })
  }

  /**
   * Group rows by 1 to 16 columns of any type. OLAP only; requires aggregate(). Each result row holds the
   * group's column values, then the aggregates.
   */
  groupBy<G extends Column<S>>(...columns: (G | BoundColumn<G>)[]): Query<S, C, G, A, N> {
    if (columns.length === 0) throw new ValidationError("groupBy requires at least one column")
    if (columns.length > maxGroupBy) throw new ValidationError(`groupBy accepts at most ${maxGroupBy} columns`)
    const state = stateOf(this)
    const names = columns.map(column => queryColumnName(column, state))
    for (const name of names) checkColumn(state.schema, name)
    if (new Set(names).size !== names.length) throw new ValidationError("groupBy columns must be unique")
    return replace(state, { groupBy: names })
  }

  /**
   * Compute 1 to 64 named aggregates, per group with groupBy(), else over all rows. OLAP only. Each key names
   * an output column: aggregate({ revenue: agg.sum("amount") }). sum and avg take bigint or number columns;
   * min and max also take string columns.
   */
  aggregate<M extends AggregatesOf<S>>(aggregates: M): Query<S, C, K, M, N> {
    const state = stateOf(this)
    if (!isRecord(aggregates)) {
      throw new ValidationError("Aggregates must be a mapping of output names to agg functions")
    }
    const entries = Object.entries(aggregates)
    if (entries.length === 0) {
      throw new ValidationError("aggregate requires at least one named aggregate, such as { orders: agg.count() }")
    }
    if (entries.length > maxAggregates) {
      throw new ValidationError(`aggregate accepts at most ${maxAggregates} aggregates`)
    }
    const checked: (readonly [string, Aggregate])[] = []
    for (const [name, aggregate] of entries) {
      validateIdentifier(name)
      if (!isAggregate(aggregate)) {
        throw new ValidationError(
          `Aggregate '${name}' must be built with agg.count(), agg.sum(), agg.avg(), agg.min() or agg.max()`,
        )
      }
      checkColumnOwner(aggregateOwner(aggregate), state.table)
      const { fn, column } = aggregate
      if (column !== null) {
        checkColumn(state.schema, column)
        const kind = state.schema[column]
        const allowed = aggregateTypes.get(fn)!
        if (!allowed.includes(kind)) {
          const names = allowed.map((type) => typeNames.get(type)!)
          const hint = kind === Boolean ? "; boolean columns support count() and grouping" : ""
          throw new ValidationError(
            `agg.${fn}() requires a ${names.slice(0, -1).join(", ")} or ${names.at(-1)} column, `
            + `but '${column}' is ${typeNames.get(kind)}${hint}`,
          )
        }
      }
      checked.push([name, aggregate])
    }
    return replace(state, { aggregates: checked })
  }

  /**
   * Sort by a column. With aggregate(), name a groupBy column or an aggregate name. The name is checked
   * against the query when a terminal method is called.
   */
  orderBy(column: OrderColumn<S, A> | BoundColumn<Column<S>>, desc = false): Query<S, C, K, A, N> {
    const state = stateOf(this)
    const name = validateIdentifier(queryColumnName(column, state))
    if (typeof desc !== "boolean") throw new ValidationError("Order desc must be an exact bool")
    return replace(state, { order: { column: name, desc, bound: typeof column !== "string" } })
  }

  /** Return at most n rows, or n groups with aggregate(). */
  limit(n: QueryLimit): Query<S, C, K, A, N> {
    if (!(typeof n === "bigint" ? n >= 0n : Number.isSafeInteger(n) && n >= 0)) {
      throw new ValidationError("Limit must be a nonnegative integer")
    }
    return replace(stateOf(this), { limit: n })
  }

  stream(options?: StreamOptions & { format?: "rows" }): BatchStream<Pick<RowOf<S, N>, C>[]>
  stream(options: StreamOptions & { format: "arrow" }): BatchStream<RecordBatch>
  stream(options: StreamOptions): BatchStream<Pick<RowOf<S, N>, C>[] | RecordBatch>
  /** Prepare a single-use OLAP batch iterator. Aggregate queries cannot be streamed; use collect(). */
  stream(options: StreamOptions = {}): BatchStream<Pick<RowOf<S, N>, C>[] | RecordBatch> {
    const state = stateOf(this)
    const schema = streamSchema(state)
    return batchStream<Pick<RowOf<S, N>, C>>(
      tableTransport(state.table), state.table.id, toWire(state), schema, state.nullableColumns,
      { ...options, limit: state.limit },
    )
  }

  /** Prepare a pinned snapshot of this query for disjoint shard streams. */
  streamSnapshot({ shards }: { shards: number }): StreamSnapshot {
    const state = stateOf(this)
    streamSchema(state)
    return streamSnapshot(tableTransport(state.table), state.table.id, toWire(state), shards)
  }

  /**
   * Fetch a fresh result, validating the exact result columns. With aggregate(), each row holds the groupBy
   * columns, then the aggregates, in request order.
   */
  collect(): Promise<QueryRow<S, C, K, A, N>[]> {
    const state = stateOf(this)
    const query = toWire(state)
    const { aggregates } = state
    const schema = projectedSchema(state)
    const columns = aggregates === null ? [] : aggregateColumns(state, aggregates)
    const decode = aggregates === null
      ? (row: unknown) => decodeRow(row, schema, state.nullableColumns)
      : (row: unknown) => decodeResultRow(row, columns)
    const singleRow = aggregates !== null && state.groupBy === null
    return tableTransport(state.table).request(
      "query.collect", { table_id: state.table.id, query }, (data) => {
        if (!Array.isArray(data)) throw new ProtocolError("Expected a row list")
        if (data.length > maxResultRows || (state.limit !== null && data.length > state.limit)) {
          throw new ProtocolError("Row result exceeds query or response row limit")
        }
        if (singleRow && data.length !== (state.limit !== null && BigInt(state.limit) === 0n ? 0 : 1)) {
          throw new ProtocolError("An aggregate without groupBy must return exactly one row")
        }
        return data.map(decode) as QueryRow<S, C, K, A, N>[]
      },
    )
  }

  /** Count a fresh snapshot after applying the explicit query limit. With aggregate(), count the groups. */
  count(): Promise<bigint> {
    const state = stateOf(this)
    const query = toWire(state)
    return tableTransport(state.table).request(
      "query.count", { table_id: state.table.id, query }, (data) => {
        const count = decodeCount(data, true)
        if (state.limit !== null && count > state.limit) throw new ProtocolError("Count exceeds the query limit")
        return count
      },
    )
  }

  /** Request the server's textual query plan, including any aggregate step. */
  explain(): Promise<string> {
    const state = stateOf(this)
    const query = toWire(state)
    return tableTransport(state.table).request(
      "query.explain", { table_id: state.table.id, query }, (data) => {
        if (typeof data !== "string") throw new ProtocolError("Expected query plan text")
        return data
      },
    )
  }
}
