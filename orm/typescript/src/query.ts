import type { RecordBatch } from "apache-arrow"
import { isAggregate, type Aggregate, type AggregateFunction } from "./agg.js"
import { ProtocolError, ValidationError } from "./errors.js"
import { Expr, andExpressions, col, expressionToWire } from "./expr.js"
import {
  batchStream, streamSnapshot, type BatchStream, type StreamOptions, type StreamSnapshot,
} from "./stream.js"
import { tableTransport, type Table } from "./table.js"
import type { JsonObject } from "./transport.js"
import {
  decodeRow, isRecord, validateIdentifier, validateSchema, validateValue,
  type Column, type Filters, type RowOf, type Scalar, type ScalarType, type Schema,
} from "./validation.js"

type QueryLimit = number | bigint
type AggregateMap = Record<string, Aggregate>
type ColumnsOfType<S extends Schema, T> =
  string extends Column<S> ? string : { [P in Column<S>]-?: S[P] extends T ? P : never }[Column<S>]
/** Aggregates whose columns exist in S and have a type the function accepts. */
type AggregatesOf<S extends Schema> = Record<string,
  | Aggregate<"count", null>
  | Aggregate<"sum" | "avg", ColumnsOfType<S, BigIntConstructor | NumberConstructor>>
  | Aggregate<"min" | "max", ColumnsOfType<S, BigIntConstructor | NumberConstructor | StringConstructor>>>
type ValueOf<S extends Schema, C> = C extends Column<S> ? ReturnType<S[C]> : Scalar
/** avg, min and max are null only in the single row of a query without groupBy over no rows. */
type AggregateValue<S extends Schema, A, Single extends boolean> =
  A extends Aggregate<"count", null> ? bigint
  : A extends Aggregate<"sum", infer C> ? ValueOf<S, C>
  : A extends Aggregate<"avg", string> ? number | (Single extends true ? null : never)
  : A extends Aggregate<AggregateFunction, infer C> ? ValueOf<S, C> | (Single extends true ? null : never)
  : Scalar | null
type AggregateRowOf<S extends Schema, K extends Column<S>, A extends AggregateMap> = {
  -readonly [P in K]: ReturnType<S[P]>
} & {
  -readonly [N in keyof A]: AggregateValue<S, A[N], [K] extends [never] ? true : false>
}
type QueryRow<S extends Schema, C extends Column<S>, K extends Column<S>, A extends AggregateMap | null> =
  [A] extends [AggregateMap] ? { [P in keyof AggregateRowOf<S, K, A>]: AggregateRowOf<S, K, A>[P] } : Pick<RowOf<S>, C>
type OrderColumn<S extends Schema, A extends AggregateMap | null> =
  Column<S> | (A extends AggregateMap ? keyof A & string : never)

interface QueryState {
  readonly table: { id: string }
  readonly schema: Schema
  readonly selection: string[] | null
  readonly predicate: Expr | null
  readonly groupBy: readonly string[] | null
  readonly aggregates: readonly (readonly [string, Aggregate])[] | null
  readonly order: { column: string; desc: boolean } | null
  readonly limit: QueryLimit | null
}

interface ResultColumn {
  readonly name: string
  readonly kind: ScalarType
  readonly nullable: boolean
}

const states = new WeakMap<object, QueryState>()
const maxResultRows = 10_000
const maxGroupBy = 16
const maxAggregates = 64
const aggregateTypes: ReadonlyMap<AggregateFunction, readonly ScalarType[]> = new Map([
  ["sum", [BigInt, Number]], ["avg", [BigInt, Number]],
  ["min", [BigInt, Number, String]], ["max", [BigInt, Number, String]],
])
const typeNames: ReadonlyMap<ScalarType, string> = new Map<ScalarType, string>([
  [BigInt, "bigint"], [Number, "number"], [String, "string"], [Boolean, "boolean"],
])

function stateOf(query: object): QueryState {
  const state = states.get(query)
  if (state === undefined) throw new TypeError("Expected a query")
  return state
}

function replace<
  S extends Schema, C extends Column<S>, K extends Column<S>, A extends AggregateMap | null,
>(state: QueryState, changes: Partial<QueryState>): Query<S, C, K, A> {
  const query: Query<S, C, K, A> = Object.create(Query.prototype)
  states.set(query, { ...state, ...changes })
  Object.freeze(query)
  return query
}

function checkColumn(schema: Schema, column: string): void {
  validateIdentifier(column)
  if (!Object.hasOwn(schema, column)) throw new ValidationError(`Unknown column '${column}'`)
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
  if (order !== null && !keys.includes(order.column) && !aggregates.some(([name]) => name === order.column)) {
    throw new ValidationError(`orderBy column '${order.column}' must be a groupBy column or an aggregate name`)
  }
}

function toWire(state: QueryState): JsonObject {
  checkQuery(state)
  return {
    select: state.selection === null ? null : [...state.selection],
    filter: state.predicate === null ? null : expressionToWire(state.predicate, state.schema),
    group_by: state.groupBy === null ? null : [...state.groupBy],
    aggregates: state.aggregates === null
      ? null
      : state.aggregates.map(([name, aggregate]) => ({ name, fn: aggregate.fn, column: aggregate.column })),
    order_by: state.order === null ? null : { ...state.order },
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
    ...keys.map((name) => ({ name, kind: state.schema[name], nullable: false })),
    ...aggregates.map(([name, { fn, column }]) => ({
      name,
      kind: fn === "count" ? BigInt : fn === "avg" ? Number : state.schema[column!],
      // Only the single row of a query without groupBy can lack avg, min and max.
      nullable: state.groupBy === null && fn !== "count" && fn !== "sum",
    })),
  ]
}

function decodeResultRow(data: unknown, columns: readonly ResultColumn[]): Record<string, Scalar | null> {
  if (!isRecord(data) || Object.keys(data).length !== columns.length
    || columns.some(({ name }) => !Object.hasOwn(data, name))) {
    throw new ProtocolError("Row must contain exactly the result columns")
  }
  return Object.fromEntries(columns.map(({ name, kind, nullable }) => [
    name, nullable && data[name] === null ? null : validateValue(data[name], kind, name),
  ]))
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
> {
  constructor(table: Pick<Table<S>, "id" | "key" | "schema">) {
    states.set(this, {
      table,
      schema: validateSchema(table.schema, table.key),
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
  select<P extends Column<S>>(...columns: P[]): Query<S, P, K, A> {
    if (columns.length === 0) throw new ValidationError("Select requires at least one column")
    const state = stateOf(this)
    for (const column of columns) checkColumn(state.schema, column)
    if (new Set(columns).size !== columns.length) {
      throw new ValidationError("Selected columns must be unique")
    }
    return replace(state, { selection: columns })
  }

  /** Keep rows matching expr and every column-value filter. Filters run before grouping. */
  where(expr: Expr | Filters<S> | null = null, filters: Filters<S> = {}): Query<S, C, K, A> {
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
    if (predicate !== null) expressionToWire(predicate, state.schema)
    return replace(state, { predicate })
  }

  /**
   * Group rows by 1 to 16 columns of any type. OLAP only; requires aggregate(). Each result row holds the
   * group's column values, then the aggregates.
   */
  groupBy<G extends Column<S>>(...columns: G[]): Query<S, C, G, A> {
    if (columns.length === 0) throw new ValidationError("groupBy requires at least one column")
    if (columns.length > maxGroupBy) throw new ValidationError(`groupBy accepts at most ${maxGroupBy} columns`)
    const state = stateOf(this)
    for (const column of columns) checkColumn(state.schema, column)
    if (new Set(columns).size !== columns.length) throw new ValidationError("groupBy columns must be unique")
    return replace(state, { groupBy: [...columns] })
  }

  /**
   * Compute 1 to 64 named aggregates, per group with groupBy(), else over all rows. OLAP only. Each key names
   * an output column: aggregate({ revenue: agg.sum("amount") }). sum and avg take bigint or number columns;
   * min and max also take string columns.
   */
  aggregate<M extends AggregatesOf<S>>(aggregates: M): Query<S, C, K, M> {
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
      const { fn, column } = aggregate
      if (column !== null) {
        checkColumn(state.schema, column)
        const kind = state.schema[column]
        const allowed = aggregateTypes.get(fn)!
        if (!allowed.includes(kind)) {
          const names = allowed.map((type) => typeNames.get(type)!)
          const hint = kind === Boolean ? "; boolean columns can only be groupBy columns" : ""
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
  orderBy(column: OrderColumn<S, A>, desc = false): Query<S, C, K, A> {
    const state = stateOf(this)
    validateIdentifier(column)
    if (typeof desc !== "boolean") throw new ValidationError("Order desc must be an exact bool")
    return replace(state, { order: { column, desc } })
  }

  /** Return at most n rows, or n groups with aggregate(). */
  limit(n: QueryLimit): Query<S, C, K, A> {
    if (!(typeof n === "bigint" ? n >= 0n : Number.isSafeInteger(n) && n >= 0)) {
      throw new ValidationError("Limit must be a nonnegative integer")
    }
    return replace(stateOf(this), { limit: n })
  }

  stream(options?: StreamOptions & { format?: "rows" }): BatchStream<Pick<RowOf<S>, C>[]>
  stream(options: StreamOptions & { format: "arrow" }): BatchStream<RecordBatch>
  stream(options: StreamOptions): BatchStream<Pick<RowOf<S>, C>[] | RecordBatch>
  /** Prepare a single-use OLAP batch iterator. Aggregate queries cannot be streamed; use collect(). */
  stream(options: StreamOptions = {}): BatchStream<Pick<RowOf<S>, C>[] | RecordBatch> {
    const state = stateOf(this)
    const schema = streamSchema(state)
    return batchStream<Pick<RowOf<S>, C>>(
      tableTransport(state.table), state.table.id, toWire(state), schema,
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
  collect(): Promise<QueryRow<S, C, K, A>[]> {
    const state = stateOf(this)
    const query = toWire(state)
    const { aggregates } = state
    const schema = projectedSchema(state)
    const columns = aggregates === null ? [] : aggregateColumns(state, aggregates)
    const decode = aggregates === null
      ? (row: unknown) => decodeRow(row, schema)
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
        return data.map(decode) as QueryRow<S, C, K, A>[]
      },
    )
  }

  /** Count a fresh snapshot after applying the explicit query limit. With aggregate(), count the groups. */
  count(): Promise<number> {
    const state = stateOf(this)
    const query = toWire(state)
    return tableTransport(state.table).request(
      "query.count", { table_id: state.table.id, query }, (data) => {
        if (typeof data !== "bigint" || data < 0n || data > Number.MAX_SAFE_INTEGER
          || (state.limit !== null && data > state.limit)) {
          throw new ProtocolError("Count must be a nonnegative integer within the query limit")
        }
        return Number(data)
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
