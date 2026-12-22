/** The types of the same interface in TypeScript. See sketch.py for what each name does. */

/** What JavaScript can't hold exactly comes as text: decimals, dates and timestamps. */
interface Values { text: string; int: bigint; float: number; decimal: string; bool: boolean; date: string; timestamp: string }
interface Inputs {
  text: string; int: bigint | number; float: number; decimal: string | number | bigint; bool: boolean
  date: string | Date; timestamp: string | Date
}
type Kind = keyof Values
type Numeric = "int" | "float" | "decimal"
type Mixed<A extends Kind, B extends Kind> = A extends B ? A : "decimal" extends A | B ? "decimal" : "float"
type Unit = "year" | "quarter" | "month" | "week" | "day"

/** Anything that has a value for each row or group. */
export interface Expression { readonly expression: true; desc(): Expression }
interface Typed<K extends Kind, Empty extends null> extends Expression { readonly kind: K; readonly empty: () => Empty }

/** Empty is null when the value can be missing, else never. */
export interface Column<K extends Kind, Empty extends null = never> extends Typed<K, Empty> {
  eq(other: Inputs[K] | Column<K, null>): Condition
  ne(other: Inputs[K] | Column<K, null>): Condition
  lt(other: Inputs[K] | Column<K, null>): Condition
  le(other: Inputs[K] | Column<K, null>): Condition
  gt(other: Inputs[K] | Column<K, null>): Condition
  ge(other: Inputs[K] | Column<K, null>): Condition
  between(low: Inputs[K], high: Inputs[K]): Condition
  isIn(values: readonly Inputs[K][]): Condition
  isNull(): Condition
  fillNull(value: Inputs[K] | Column<K>): Column<K>
  optional(): Column<K, null>
  min(): Column<K, Empty>
  max(): Column<K, Empty>
  count(): Column<"int">
  countDistinct(options?: { error: number }): Column<"int">
  over(options?: { per?: Expression | readonly Expression[]; orderBy?: Expression; last?: number | { days: number } }): Column<K, Empty>

  // Only on the kinds they make sense for. On another kind the call doesn't compile.
  add: K extends Numeric ? <B extends Numeric = K, E extends null = never>(other: Inputs[K] | Column<B, E>) => Column<Mixed<K, B>, Empty | E> : never
  sub: K extends Numeric ? <B extends Numeric = K, E extends null = never>(other: Inputs[K] | Column<B, E>) => Column<Mixed<K, B>, Empty | E> : never
  mul: K extends Numeric ? <B extends Numeric = K, E extends null = never>(other: Inputs[K] | Column<B, E>) => Column<Mixed<K, B>, Empty | E> : never
  div: K extends Numeric ? <B extends Numeric = K, E extends null = never>(other: Inputs[K] | Column<B, E>) => Column<"decimal" extends K | B ? "decimal" : "float", Empty | E> : never
  sum: K extends Numeric ? () => Column<K, Empty> : never
  avg: K extends Numeric ? () => Column<K extends "decimal" ? "decimal" : "float", Empty> : never
  percentile: K extends Numeric ? (at: number) => Column<K, Empty> : never
  contains: K extends "text" ? (text: string) => Condition : never
  startsWith: K extends "text" ? (text: string) => Condition : never
  endsWith: K extends "text" ? (text: string) => Condition : never
  matches: K extends "text" ? (pattern: RegExp) => Condition : never
  slice: K extends "text" ? (start: number, length: number) => Column<"text", Empty> : never
  trunc: K extends "date" | "timestamp" ? (unit: Unit) => Column<"date", Empty> : never
  year: K extends "date" | "timestamp" ? () => Column<"int", Empty> : never
}
export interface Condition extends Column<"bool"> { and(other: Condition): Condition; or(other: Condition): Condition; not(): Condition }

type AnyColumn = Typed<Kind, null>
type Shape = Readonly<Record<string, AnyColumn>>
type ValueOf<C> = C extends Typed<infer K, infer Empty> ? Values[K] | Empty : never
export type RowOf<S> = { [P in keyof S as S[P] extends AnyColumn ? P : never]: ValueOf<S[P]> }
type InputOf<C> = C extends Typed<infer K, infer Empty> ? Inputs[K] | Empty : never
type Optional<S> = { [P in keyof S]: S[P] extends Typed<Kind, never> ? never : P }[keyof S]
export type NewRow<S> = { [P in Exclude<keyof S, Optional<S>>]: InputOf<S[P]> } & { [P in Optional<S>]?: InputOf<S[P]> }
type Flat<T> = { [P in keyof T]: T[P] }

/** Each step returns a new query. Nothing runs until you ask for rows. */
export interface Query<S extends Shape> extends AsyncIterable<Flat<RowOf<S>>> {
  where(...conditions: (Condition | ((step: S) => Condition))[]): Query<S>
  select<T extends Shape>(shape: T | ((step: S) => T)): Query<T>
  withColumns<T extends Shape>(added: T | ((step: S) => T)): Query<Flat<Omit<S, keyof T> & T>>
  join<O extends Shape>(other: Query<O>, on: Condition | (keyof S & keyof O & string), how: "semi" | "anti"): Query<S>
  join<O extends Shape>(other: Query<O>, on: Condition | (keyof S & keyof O & string), how?: "inner" | "left" | "right" | "full"): Query<Flat<S & O>>
  orderBy(...keys: (Expression | ((step: S) => Expression))[]): Query<S>
  limit(n: number, options?: { per: Expression | ((step: S) => Expression) }): Query<S>
  distinct(): Query<S>
  union(other: Query<S>): Query<S>
  collect(): Promise<Flat<RowOf<S>>[]>
  first(): Promise<Flat<RowOf<S>> | null>
  count(): Promise<bigint>
}
export interface Table<S extends Shape> extends Query<S> { insert(...rows: Flat<NewRow<S>>[]): Promise<void> }
export interface Database {
  table<S extends Shape>(model: S): Table<S>
  read<S extends Shape>(path: string, model: S): Query<S>
  read(path: string): Promise<Query<Shape>>
}

interface Options { default?: null; index?: boolean; unique?: boolean }
export declare function text(options?: Options): Column<"text">
export declare function int(options?: Options): Column<"int">
export declare function float(options?: Options): Column<"float">
export declare function decimal(digits?: number, scale?: number): Column<"decimal">
export declare function bool(options?: Options): Column<"bool">
export declare function date(options?: Options): Column<"date">
export declare function timestamp(options?: Options): Column<"timestamp">
export declare function model<S extends Shape>(table: string, columns: S, options?: { key: keyof S & string }): S
export declare function shape<S extends Shape>(columns: S): S
export declare function alias<S extends Shape>(model: S): S
export declare function count(): Column<"int">
export declare function rank(): Column<"int">
interface When<K extends Kind> extends Column<K, null> {
  when(condition: Condition, value: Inputs[K] | Column<K>): When<K>
  otherwise(value: Inputs[K] | Column<K>): Column<K>
}
export declare function when<K extends Kind>(condition: Condition, value: Column<K>): When<K>
export declare function when(condition: Condition, value: string): When<"text">
export declare function when(condition: Condition, value: number): When<"float">
export declare function when(condition: Condition, value: bigint): When<"int">
