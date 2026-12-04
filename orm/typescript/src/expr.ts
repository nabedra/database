import { boundAggregate, type Aggregate, type AggregateFunction } from "./agg.js"
import { ValidationError } from "./errors.js"
import type { JsonObject } from "./transport.js"
import {
  scalarToWire, validateIdentifier, validateValue,
  type Column, type Scalar, type ScalarType, type Schema,
} from "./validation.js"

type Comparison = "eq" | "ne" | "gt" | "ge" | "lt" | "le"
type NullPredicate = "is_null" | "is_not_null"
type Logical = "and" | "or"
type ColumnReference = { column: string; owner?: object }
type Node =
  | ({ op: "column" } & ColumnReference)
  | ({ op: Comparison; value: Scalar } & ColumnReference)
  | ({ op: "is_null" } & ColumnReference)
  | ({ op: "is_not_null" } & ColumnReference)
  | { op: Logical; args: readonly Node[] }
  | { op: "not"; arg: Node }

const nodes = new WeakMap<Expr, Node>()
const scalarTypes: ReadonlyMap<string, ScalarType> = new Map<string, ScalarType>([
  ["string", String], ["bigint", BigInt], ["number", Number], ["boolean", Boolean],
])
const maxDepth = 32

function fromNode(node: Node): Expr {
  const expression: Expr = Object.create(Expr.prototype)
  nodes.set(expression, node)
  Object.freeze(expression)
  return expression
}

function compare(expression: Expr, op: Comparison, value: unknown): Expr {
  if (value instanceof Expr || typeof value === "function") {
    throw new TypeError("Compare columns to scalar values")
  }
  const node = nodes.get(expression)
  if (node?.op !== "column") throw new TypeError("Only a col() reference can be compared to a scalar")
  const kind = scalarTypes.get(typeof value)
  if (kind === undefined) throw new ValidationError("Unsupported scalar type")
  return fromNode({ ...node, op, value: validateValue(value, kind, node.column) })
}

function combine(op: Logical, expressions: readonly Expr[]): Expr {
  const args = expressions.map((expression) => {
    const node = nodes.get(expression)
    if (node === undefined) throw new TypeError("Logical operators require another Expr")
    return node
  })
  return fromNode({ op, args })
}

function nullPredicate(expression: Expr, op: NullPredicate): Expr {
  const node = nodes.get(expression)
  if (node?.op !== "column") throw new TypeError("Null predicates require a col() reference")
  return fromNode({ ...node, op })
}

/** An immutable scalar comparison or logical predicate. Create one with col(). */
export class Expr<V extends Scalar = Scalar> {
  constructor() {
    throw new TypeError("Construct expressions with col() and comparison methods")
  }

  eq(value: V): Expr { return compare(this, "eq", value) }
  ne(value: V): Expr { return compare(this, "ne", value) }
  gt(value: [V] extends [boolean] ? never : V): Expr { return compare(this, "gt", value) }
  ge(value: [V] extends [boolean] ? never : V): Expr { return compare(this, "ge", value) }
  lt(value: [V] extends [boolean] ? never : V): Expr { return compare(this, "lt", value) }
  le(value: [V] extends [boolean] ? never : V): Expr { return compare(this, "le", value) }

  isNull(): Expr { return nullPredicate(this, "is_null") }
  isNotNull(): Expr { return nullPredicate(this, "is_not_null") }

  and(other: Expr): Expr { return combine("and", [this, other]) }
  or(other: Expr): Expr { return combine("or", [this, other]) }
  not(): Expr { return fromNode({ op: "not", arg: nodes.get(this)! }) }
}

type Numeric = bigint | number
type Ordered = Numeric | string

/** A column reference from a table's descriptor. */
export class BoundColumn<C extends string = string, V extends Scalar = Scalar> extends Expr<V> {
  protected declare readonly name: C

  count(): Aggregate<"count", C> { return columnAggregate("count", this) }
  sum(this: BoundColumn<C, Numeric>): Aggregate<"sum", C> { return columnAggregate("sum", this) }
  avg(this: BoundColumn<C, Numeric>): Aggregate<"avg", C> { return columnAggregate("avg", this) }
  min(this: BoundColumn<C, Ordered>): Aggregate<"min", C> { return columnAggregate("min", this) }
  max(this: BoundColumn<C, Ordered>): Aggregate<"max", C> { return columnAggregate("max", this) }
}

function columnAggregate<F extends AggregateFunction, C extends string>(
  fn: F, column: BoundColumn<C>,
): Aggregate<F, C> {
  const node = nodes.get(column)
  if (node?.op !== "column" || node.owner === undefined) throw new TypeError("Expected a bound column")
  return boundAggregate(fn, node.column as C, node.owner)
}

/** The column namespace for a table's schema. */
export type TableColumns<S extends Schema> = { readonly [C in Column<S>]: BoundColumn<C, ReturnType<S[C]>> }

export function tableColumns<S extends Schema>(schema: S, owner: object): TableColumns<S> {
  const columns = Object.create(null) as Record<string, BoundColumn>
  for (const name of Object.keys(schema)) {
    const column: BoundColumn = Object.create(BoundColumn.prototype)
    nodes.set(column, { op: "column", column: name, owner })
    Object.freeze(column)
    columns[name] = column
  }
  return Object.freeze(columns) as TableColumns<S>
}

export function boundColumnName(column: BoundColumn, owner: object): string {
  const node = nodes.get(column)
  if (node?.op !== "column" || node.owner === undefined) throw new ValidationError("Expected a bound column")
  checkColumnOwner(node.owner, owner)
  return node.column
}

export function checkColumnOwner(boundOwner: object | undefined, owner: object): void {
  if (boundOwner !== undefined && boundOwner !== owner) {
    throw new ValidationError("Column belongs to a different table handle")
  }
}

export function col(name: string): Expr {
  return fromNode({ op: "column", column: validateIdentifier(name) })
}

export function andExpressions(expressions: readonly Expr[]): Expr {
  return combine("and", expressions)
}

export function expressionToWire(expression: Expr, schema: Schema, owner: object): JsonObject {
  const node = nodes.get(expression)
  if (node === undefined) throw new ValidationError("Malformed predicate")
  return predicateToWire(node, schema, owner, 1)
}

function predicateToWire(node: Node, schema: Schema, owner: object, depth: number): JsonObject {
  if (depth > maxDepth) throw new ValidationError(`Predicate nesting exceeds ${maxDepth}`)
  switch (node.op) {
    case "column":
      throw new ValidationError("A filter must be a complete comparison or logical predicate")
    case "and":
    case "or":
      return { op: node.op, args: node.args.map((child) => predicateToWire(child, schema, owner, depth + 1)) }
    case "not":
      return { op: node.op, arg: predicateToWire(node.arg, schema, owner, depth + 1) }
    default: {
      const { op, column } = node
      checkColumnOwner(node.owner, owner)
      if (!Object.hasOwn(schema, column)) throw new ValidationError(`Unknown column '${column}'`)
      if (op === "is_null" || op === "is_not_null") return { op, column }
      const kind = schema[column]
      const value = validateValue(node.value, kind, column)
      if (kind === Boolean && op !== "eq" && op !== "ne") {
        throw new ValidationError("Boolean columns support only eq and ne")
      }
      return { op, column, value: scalarToWire(value) }
    }
  }
}
