import { validateIdentifier, type Column, type Schema } from "./validation.js"

/** The aggregate functions of an OLAP query. */
export type AggregateFunction = "count" | "sum" | "avg" | "min" | "max"
// Internal to the package: nabedra/agg re-exports only the public names.
export type AggregateMap = Record<string, Aggregate>
type ColumnsOfType<S extends Schema, T> =
  string extends Column<S> ? string : { [P in Column<S>]-?: S[P] extends T ? P : never }[Column<S>]
/** Aggregates whose columns exist in S and have a type the function accepts. */
export type AggregatesOf<S extends Schema> = Record<string,
  | Aggregate<"count", Column<S> | null>
  | Aggregate<"sum" | "avg", ColumnsOfType<S, BigIntConstructor | NumberConstructor>>
  | Aggregate<"min" | "max", ColumnsOfType<S, BigIntConstructor | NumberConstructor | StringConstructor>>>

const built = new WeakSet<object>()
const owners = new WeakMap<Aggregate, object>()

/**
 * One immutable aggregate: a function and the column it reads. Build it with agg.count(), agg.sum(),
 * agg.avg(), agg.min() or agg.max(), and name it with a key of Query.aggregate(). column is null for COUNT(*).
 */
export class Aggregate<F extends AggregateFunction = AggregateFunction, C extends string | null = string | null> {
  declare readonly fn: F
  declare readonly column: C

  constructor() {
    throw new TypeError("Build aggregates with agg.count(), agg.sum(), agg.avg(), agg.min() or agg.max()")
  }
}

function build<F extends AggregateFunction, C extends string | null>(
  fn: F, column: C, owner?: object,
): Aggregate<F, C> {
  const aggregate: Aggregate<F, C> = Object.create(Aggregate.prototype)
  Object.defineProperties(aggregate, {
    fn: { value: fn, enumerable: true },
    column: { value: column, enumerable: true },
  })
  Object.freeze(aggregate)
  built.add(aggregate)
  if (owner !== undefined) owners.set(aggregate, owner)
  return aggregate
}

export function boundAggregate<F extends AggregateFunction, C extends string>(
  fn: F, column: C, owner: object,
): Aggregate<F, C> {
  return build(fn, column, owner)
}

export function aggregateOwner(aggregate: Aggregate): object | undefined {
  return owners.get(aggregate)
}

/** Whether value was built by one of the agg functions. */
export function isAggregate(value: unknown): value is Aggregate {
  return typeof value === "object" && value !== null && built.has(value)
}

/** Count all rows or the non-null values in a column. The result is a bigint. */
export function count(column?: undefined): Aggregate<"count", null>
export function count<C extends string | null>(column: C): Aggregate<"count", C>
export function count(column: string | null = null): Aggregate<"count"> {
  return build("count", column === null ? null : validateIdentifier(column))
}

/**
 * Add up a bigint or number column. The result keeps the column type. A bigint (int64) sum that leaves the
 * int64 range fails with LimitExceededError.
 */
export function sum<C extends string>(column: C): Aggregate<"sum", C> {
  return build("sum", validateIdentifier(column) as C)
}

/** Average a bigint or number column. The result is a number. */
export function avg<C extends string>(column: C): Aggregate<"avg", C> {
  return build("avg", validateIdentifier(column) as C)
}

/** Take the smallest value of a bigint, number or string column. Strings compare by code point. */
export function min<C extends string>(column: C): Aggregate<"min", C> {
  return build("min", validateIdentifier(column) as C)
}

/** Take the largest value of a bigint, number or string column. Strings compare by code point. */
export function max<C extends string>(column: C): Aggregate<"max", C> {
  return build("max", validateIdentifier(column) as C)
}
