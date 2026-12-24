/** What an editor and tsc know about a column. The functions themselves are in expression.ts. */
import type { InputOf, Kind, LiteralOf, Moment, Numeric, SmallInt, ValueLiteral, ValueOf } from "./kinds.js"

declare const kind: unique symbol
/** Anything with a value of this kind for each row or group. */
export interface Typed<out K extends Kind | null> { readonly [kind]: K }
/** The key of an order: a column, or `column.desc()`. */
export interface Ordering { readonly order: "asc" | "desc" }
export type Condition = Typed<"bool" | null>
/** What withColumns() takes: anything but totals, which join rows into one. */
export type RowShape = { readonly [name: string]: Typed<Kind | null> & { readonly over?: never } }
export type Shape = { readonly [name: string]: Typed<Kind | null> }

export type KindOf<C> = C extends Typed<infer K> ? K : never
export type Flat<T> = T extends infer O ? { [P in keyof O]: O[P] } : never
/** The columns of a step, without what only their calculation had. */
export type Columns<S> = Flat<{ readonly [P in keyof S]: Column<KindOf<S[P]>> }>
/** A row of a result. */
export type RowOf<S> = { -readonly [P in keyof S]: ValueOf<KindOf<S[P]>> }
/** A row to insert. What can be empty can be left out. */
export type NewRow<S> = Flat<
  { [P in keyof S as null extends KindOf<S[P]> ? never : P]: InputOf<KindOf<S[P]>> }
  & { [P in keyof S as null extends KindOf<S[P]> ? P : never]?: InputOf<KindOf<S[P]>> }
>

type Null<K> = Extract<K, null>
type AsKind<K> = K extends Kind ? K : never
type Full<K> = Exclude<K, null>
type Whole = "int" | SmallInt
type Floating = "float" | "float32"
/** The kinds that go with K. Integers go with decimals and with floats, and those two don't mix. */
type Family<K> = K extends Whole ? Numeric : K extends "decimal" ? "decimal" | Whole : K extends Floating ? Floating | Whole : EitherEmpty<K>
/** How many lists and records inside one another the next two types look through. More would be endless to tsc. */
type Depth = 0 | 1 | 2 | 3
type Less = [0, 0, 1, 2]
/** The same lists and records, whether or not what is in them can be empty. */
type EitherEmpty<K, D extends Depth = 3> = D extends 0 ? K
  : K extends { readonly list: infer I } ? { readonly list: EitherEmpty<Full<I>, Less[D]> | null }
  : K extends { readonly record: infer R } ? { readonly record: { readonly [P in keyof R]: EitherEmpty<Full<R[P]>, Less[D]> | null } } : K
/** The list or the record that holds both: what can be empty in one can be empty in it. */
type Holding<A, B, D extends Depth = 3> = D extends 0 ? A | B
  : [A, B] extends [{ readonly list: infer I }, { readonly list: infer J }] ? { readonly list: Holding<Full<I>, Full<J>, Less[D]> | Null<I> | Null<J> }
  : [A, B] extends [{ readonly record: infer R }, { readonly record: infer S }]
    ? { readonly record: { readonly [P in keyof R]: P extends keyof S ? Holding<Full<R[P]>, Full<S[P]>, Less[D]> | Null<R[P]> | Null<S[P]> : R[P] } }
  : A
/** A value or a column that can be compared with a column of kind K. */
type Same<K, N extends null> = LiteralOf<Full<K>> | Typed<AsKind<Family<Full<K>>> | N>
type Text<N extends null> = string | Typed<"text" | N>
type WholeValue<N extends null> = number | bigint | Typed<Whole | N>

/** A number of the program is an int when it is whole. When only the program knows it, it is either. */
type KindOfNumber<V extends number> = number extends V ? "int" | "float" : `${V}` extends `${bigint}` ? "int" : "float"
/** The kind of a value on its own. */
export type KindOfValue<V> = V extends string ? "text" : V extends bigint ? "int" : V extends number ? KindOfNumber<V>
  : V extends boolean ? "bool" : V extends Date ? "timestamp" : V extends Uint8Array ? "bytes" : never
/** The kind of a column, or of a value that takes the kind of the column of kind K it meets. */
type KindBeside<K, V> = V extends Typed<infer B> ? B
  : V extends number | bigint | string
    ? K extends "decimal" ? "decimal" : K extends Whole ? V extends string ? "decimal" : WholeOr<K, KindOfValue<V>> : K
  : K
/** A whole number takes the size of the ints it meets. A fraction stays a float. */
type WholeOr<K, V> = V extends "int" ? K : V
/** The kind that holds both of two numbers. */
type Wider<A, B> = A extends unknown ? B extends unknown
  ? "decimal" extends A | B ? "decimal"
  : [A | B] extends ["float32"] ? "float32"
  : Extract<A | B, Floating> extends never
    ? "int" extends A | B ? "int" : "int32" extends A | B ? "int32" : "int16" extends A | B ? "int16" : "int8"
  : "float" : never : never
type Beside<K, V> = K extends Numeric ? Wider<K, Full<KindBeside<K, V>>> : Holding<K, Full<KindBeside<K, V>>>
type Summed<K> = K extends Whole ? "int" : K extends Floating ? "float" : K
type Averaged<K> = K extends "decimal" ? "decimal" : "float"
type Divided<K, B> = K extends unknown ? B extends unknown ? "decimal" extends K | B ? "decimal" : K | B extends "float32" ? "float32" : "float" : never : never
/** What a number can be calculated with. Beside an int, a text such as "1.21" is an exact decimal. */
type Operand<K> = (K extends "decimal" ? number | bigint | string : K extends Whole ? number | bigint | `${number}` : number | bigint)
  | Typed<AsKind<Family<K>> | null>
type NullOf<V> = V extends Typed<infer B> ? Null<B> : never

/** The columns that union() can put under those of S. */
export type Alike<S> = { readonly [P in keyof S]: Typed<AsKind<Family<Full<KindOf<S[P]>>>> | null> }
export type United<S, T extends Alike<S>> = Flat<
  { readonly [P in keyof S]: Column<AsKind<Beside<Full<KindOf<S[P]>>, T[P]>> | Null<KindOf<S[P]>> | NullOf<T[P]>> }
>

export interface Conversion { errors: "null" }
/** Empty values go last. */
export interface OrderOptions { nullsFirst?: boolean }
export type Keys = Typed<Kind | null> | readonly Typed<Kind | null>[]
export type OrderKeys = Typed<Kind | null> | Ordering | readonly (Typed<Kind | null> | Ordering)[]
export type Last = number | { days?: number; hours?: number; minutes?: number; seconds?: number }
export interface InOrder {
  /** Compute separately for each value of these. */
  per?: Keys
  /** Go from the first row in this order to this one. */
  orderBy: OrderKeys
  /** Only the last rows, this one included, or the last days, hours, minutes or seconds. */
  last?: Last
}
export type OverOptions = InOrder | { per?: Keys; orderBy?: OrderKeys; last?: undefined }

/** A total. In select() the columns that aren't totals are its groups. */
export type Total<K extends Kind | null> = Column<K> & {
  /** Compute over the other rows and keep every row. `over()` is the whole result. */
  over(options?: OverOptions): Column<K>
}
/** A place among other rows, which needs an order. */
export interface Ordered<K extends Kind | null> {
  over(options: InOrder): Column<K>
}

interface EveryKind<K extends Kind | null> extends Typed<K> {
  /** Equal. Nothing equals an empty value: use isNull() for that. */
  eq<N extends null = never>(other: Same<K, N>): Column<"bool" | Null<K> | N>
  ne<N extends null = never>(other: Same<K, N>): Column<"bool" | Null<K> | N>
  /** Less than. */
  lt<N extends null = never>(other: Same<K, N>): Column<"bool" | Null<K> | N>
  /** Less than or equal. */
  le<N extends null = never>(other: Same<K, N>): Column<"bool" | Null<K> | N>
  /** Greater than. */
  gt<N extends null = never>(other: Same<K, N>): Column<"bool" | Null<K> | N>
  /** Greater than or equal. */
  ge<N extends null = never>(other: Same<K, N>): Column<"bool" | Null<K> | N>
  /** From low to high, both included. */
  between<N extends null = never>(low: Same<K, N>, high: Same<K, N>): Column<"bool" | Null<K> | N>
  isIn(values: readonly LiteralOf<Full<K>>[] | ReadonlySet<LiteralOf<Full<K>>>): Column<"bool" | Null<K>>
  isNull(): Column<"bool">
  /** Equal, and two empty values are equal too. */
  sameAs(other: Same<K, null>): Column<"bool">

  /** Accept that this column can be empty in the result. */
  optional(): Column<K | null>
  /** Use this value where the column is empty. */
  fillNull<const V extends Same<K, null>>(value: V): Column<AsKind<Beside<Full<K>, V>> | NullOf<V>>
  /** Empty where the column has this value, such as nullIf(0) before a division. */
  nullIf(value: Same<K, null>): Column<K | null>

  asc(options?: OrderOptions): Ordering
  desc(options?: OrderOptions): Ordering

  /** How many are not empty. */
  count(): Total<"int">
  /** How many different values, or different groups of values with more columns. `{ error: 0.01 }` is quicker and within 1%. */
  countDistinct(...more: (Typed<Kind | null> | { error: number })[]): Total<"int">
  min(): Total<K>
  max(): Total<K>
  /** The value in the row where the other column is smallest. */
  minBy<B extends Kind | null>(other: Typed<B>): Total<K | Null<B>>
  /** The value in the row where the other column is largest. */
  maxBy<B extends Kind | null>(other: Typed<B>): Total<K | Null<B>>
  /** All values that aren't empty, in one list. */
  toList(): Total<{ readonly list: AsKind<Full<K>> }>

  /** The value one row before, or more, in the order of over(). Empty when there is no such row. */
  previous(rows?: number): Ordered<K | null>
  previous(rows: number, otherwise: Same<K, never>): Ordered<K>
  /** The value one row after, or more, in the order of over(). Empty when there is no such row. */
  next(rows?: number): Ordered<K | null>
  next(rows: number, otherwise: Same<K, never>): Ordered<K>
  /** The value of the first row in the order of over(). */
  first(): Ordered<K>
  /** The value of the last row so far in the order of over(). */
  last(): Ordered<K>

  /** As text. Bytes are read as UTF-8, with U+FFFD for what isn't text. */
  toText(): Column<"text" | Null<K>>
  /** A text that isn't a number is an error. With `{ errors: "null" }` it is empty instead. */
  toInt(): Column<"int" | Null<K>>
  toInt(options: Conversion): Column<"int" | null>
  toFloat(): Column<"float" | Null<K>>
  toFloat(options: Conversion): Column<"float" | null>
  toDecimal(digits: number, scale: number): Column<"decimal" | Null<K>>
  toDecimal(digits: number, scale: number, options: Conversion): Column<"decimal" | null>
  toBool(): Column<"bool" | Null<K>>
  toBool(options: Conversion): Column<"bool" | null>
}

type Calculation<K extends Kind | null> =
  <const V extends Operand<Full<K>>>(other: V) => Column<AsKind<Beside<Full<K>, V>> | Null<K> | NullOf<V>>
type FloatOf<K> = Column<"float" | Null<K>>

interface NumberKind<K extends Kind | null> {
  add: Calculation<K>
  sub: Calculation<K>
  mul: Calculation<K>
  /** Divide. A decimal stays decimal, the rest is a float. Dividing by zero is an error: `nullIf(0)` avoids it. */
  div<const V extends Operand<Full<K>>>(other: V): Column<Divided<Full<K>, Full<KindBeside<Full<K>, V>>> | Null<K> | NullOf<V>>
  /** The remainder. */
  mod: Calculation<K>
  neg(): Column<K>
  abs(): Column<K>
  /** To this many decimals, 0 without it. A half goes away from zero. A decimal keeps that many digits after the point. */
  round(digits?: number): Column<K>
  floor(): Column<"int" | Null<K>>
  ceil(): Column<"int" | Null<K>>
  sqrt(): FloatOf<K>
  pow<N extends null = never>(power: number | Typed<Numeric | N>): Column<"float" | Null<K> | N>
  exp(): FloatOf<K>
  /** The natural logarithm. Empty for 0 and less. */
  ln(): Column<"float" | null>
  log10(): Column<"float" | null>
  log2(): Column<"float" | null>
  /** -1, 0 or 1. */
  sign(): Column<"int" | Null<K>>
  sin(): FloatOf<K>
  cos(): FloatOf<K>
  tan(): FloatOf<K>
  atan2<N extends null = never>(x: number | Typed<Numeric | N>): Column<"float" | Null<K> | N>

  sum(): Total<AsKind<Summed<Full<K>>> | Null<K>>
  avg(): Total<Averaged<Full<K>> | Null<K>>
  /** `percentile(0.5)` is the median. `{ error: 0.01 }` is quicker and within 1%. */
  percentile(at: number, options?: { error: number }): Total<Averaged<Full<K>> | Null<K>>
  /** How far the values are from their mean. Empty with fewer than two values. */
  stddev(): Total<"float" | null>
  /** The square of stddev(). Empty with fewer than two values. */
  variance(): Total<"float" | null>
  /** From -1 to 1. Empty with fewer than two pairs. */
  correlation(other: Typed<Numeric | null>): Total<"float" | null>
}
interface WholeKind<K extends Kind | null> extends NumberKind<K> {
  /** Divide and drop the rest. */
  floordiv<const V extends number | bigint | Typed<Whole | null>>(other: V): Column<AsKind<Beside<Full<K>, V>> | Null<K> | NullOf<V>>
  /** The moment this many seconds after 1970. */
  toTimestamp(): Column<"timestamp" | Null<K>>
}

interface TextKind<K extends Kind | null> {
  lower(): Column<K>
  upper(): Column<K>
  /** The First Letter Of Each Word In Capitals. */
  title(): Column<K>
  trim(): Column<K>
  trimStart(): Column<K>
  trimEnd(): Column<K>
  /** How many characters. */
  length(): Column<"int" | Null<K>>
  contains<N extends null = never>(text: Text<N>): Column<"bool" | Null<K> | N>
  startsWith<N extends null = never>(text: Text<N>): Column<"bool" | Null<K> | N>
  endsWith<N extends null = never>(text: Text<N>): Column<"bool" | Null<K> | N>
  /** Where the text is, from 0. -1 when it isn't there. */
  find<N extends null = never>(text: Text<N>): Column<"int" | Null<K> | N>
  matches(pattern: RegExp | string): Column<"bool" | Null<K>>
  /** The part that matches, or the group with this number. Empty when nothing does. */
  extract(pattern: RegExp | string, group?: number): Column<"text" | null>
  /** Replace a text everywhere. */
  replace<N extends null = never>(text: Text<N>, by: Text<N>): Column<K | N>
  /** Replace everything that matches. */
  replaceMatches(pattern: RegExp | string, by: string): Column<K>
  /** Characters from start, counted from 0. */
  slice<N extends null = never>(start: WholeValue<N>, length?: WholeValue<N>): Column<K | N>
  split<N extends null = never>(separator: Text<N>): Column<{ readonly list: "text" } | Null<K> | N>
  /** Filled at the start up to this length, with spaces or with another text. */
  padStart<N extends null = never>(length: WholeValue<N>, fill?: Text<N>): Column<K | N>
  /** Filled at the end up to this length. */
  padEnd<N extends null = never>(length: WholeValue<N>, fill?: Text<N>): Column<K | N>
  repeat<N extends null = never>(times: WholeValue<N>): Column<K | N>
  reverse(): Column<K>
  /** 64 hexadecimal digits. */
  sha256(): Column<K>
  /** `toDate("dd/MM/yyyy")` for texts that aren't like 2026-12-22. */
  toDate(pattern?: string): Column<"date" | Null<K>>
  toDate(options: Conversion): Column<"date" | null>
  toDate(pattern: string, options: Conversion): Column<"date" | null>
  /** `toTimestamp("dd/MM/yyyy HH:mm")` for texts that aren't like 2026-12-22T10:00:00Z. */
  toTimestamp(pattern?: string): Column<"timestamp" | Null<K>>
  toTimestamp(options: Conversion): Column<"timestamp" | null>
  toTimestamp(pattern: string, options: Conversion): Column<"timestamp" | null>
}

type IntOf<K> = Column<"int" | Null<K>>
interface DateKind<K extends Kind | null> {
  /** The first day of the year, quarter, month or week the moment is in. */
  trunc(unit: "year" | "quarter" | "month" | "week" | "day"): Column<"date" | Null<K>>
  year(): IntOf<K>
  quarter(): IntOf<K>
  /** 1 to 12. */
  month(): IntOf<K>
  /** The ISO week. */
  week(): IntOf<K>
  day(): IntOf<K>
  /** Monday is 1. */
  weekday(): IntOf<K>
  dayOfYear(): IntOf<K>
  addDays<N extends null = never>(days: WholeValue<N>): Column<K | N>
  addMonths<N extends null = never>(months: WholeValue<N>): Column<K | N>
  daysUntil<N extends null = never>(other: string | Date | Typed<Moment | N>): Column<"int" | Null<K> | N>
  /** Whole months. */
  monthsUntil<N extends null = never>(other: string | Date | Typed<Moment | N>): Column<"int" | Null<K> | N>
  lastDay(): Column<"date" | Null<K>>
  /** As text, such as `format("yyyy-MM")`. */
  format(pattern: string): Column<"text" | Null<K>>
}
interface DayKind<K extends Kind | null> extends DateKind<K> {
  toTimestamp(): Column<"timestamp" | Null<K>>
}
interface TimeKind<K extends Kind | null> extends DateKind<K> {
  truncTime(unit: "hour" | "minute" | "second"): Column<K>
  hour(): IntOf<K>
  minute(): IntOf<K>
  second(): IntOf<K>
  addSeconds<N extends null = never>(seconds: WholeValue<N>): Column<K | N>
  secondsUntil<N extends null = never>(other: string | Date | Typed<"timestamp" | N>): Column<"int" | Null<K> | N>
  /** What the clock on the wall shows there, such as `inZone("Europe/Madrid")`. */
  inZone(zone: string): Column<K>
  toDate(): Column<"date" | Null<K>>
}

interface BoolKind<K extends Kind | null> {
  and<N extends null = never>(other: Typed<"bool" | N>): Column<"bool" | Null<K> | N>
  or<N extends null = never>(other: Typed<"bool" | N>): Column<"bool" | Null<K> | N>
  not(): Column<K>
  /** Whether it is true in some row. */
  any(): Total<K>
  /** Whether it is true in every row. */
  all(): Total<K>
}

interface ListOf<K extends Kind | null, I extends Kind | null> {
  listLength(): Column<"int" | Null<K>>
  /** Whether an item is this value. Empty when none is and one of them is empty. */
  listContains<N extends null = never>(value: LiteralOf<Full<I>> | Typed<AsKind<Family<Full<I>>> | N>): Column<"bool" | Null<K> | Null<I> | N>
  /** The item in this place, from 0, or empty. */
  listGet(place: number | bigint | Typed<Whole | null>): Column<I | null>
}
interface RecordOf<K extends Kind | null, R extends { readonly [field: string]: Kind | null }> {
  field<F extends keyof R & string>(name: F): Column<R[F] | Null<K>>
}
interface OtherKind<K> { readonly [kind]: K }

/** A column of a model, or a calculation with columns. */
export type Column<K extends Kind | null> = EveryKind<K> & (
  [K] extends ["text" | null] ? TextKind<K>
  : [K] extends ["int" | SmallInt | null] ? WholeKind<K>
  : [K] extends [Numeric | null] ? NumberKind<K>
  : [K] extends ["bool" | null] ? BoolKind<K>
  : [K] extends ["date" | null] ? DayKind<K>
  : [K] extends ["timestamp" | null] ? TimeKind<K>
  : [Full<K>] extends [{ readonly list: infer I extends Kind | null }] ? ListOf<K, I>
  : [Full<K>] extends [{ readonly record: infer R extends { readonly [field: string]: Kind | null } }] ? RecordOf<K, R>
  : OtherKind<K>
)

/** when(a, 1).when(b, 2).otherwise(3). Without otherwise() the rest is empty. */
export type When<K extends Kind | null> = Column<K | null> & {
  /** The next case. The first one that is true counts. */
  when<const V extends CaseOf<Full<K>>>(condition: Condition, value: V): When<AsKind<Beside<Full<K>, V>> | Null<K> | NullOf<V>>
  /** The value where no case is true. */
  otherwise<const V extends CaseOf<Full<K>>>(value: V): Column<AsKind<Beside<Full<K>, V>> | Null<K> | NullOf<V>>
}
type CaseOf<K> = LiteralOf<K> | (K extends Whole ? `${number}` : never) | Typed<AsKind<Family<K>> | null>
export type WhenFunction = <const V extends ValueLiteral | Typed<Kind | null>>(
  condition: Condition, value: V) => When<V extends Typed<infer K> ? K : KindOfValue<V>>

type Widest<K, T extends readonly unknown[]> = T extends readonly [infer V, ...infer Rest] ? Widest<Beside<K, V>, Rest> : K
type AllCanBeEmpty<T extends readonly unknown[]> =
  false extends { [I in keyof T]: T[I] extends Typed<infer K> ? null extends K ? true : false : false }[number] ? never : null
/** Skips empty values, so the result is empty only when all are. */
export type Extreme = <K extends Kind | null, const T extends readonly [Same<K, null>, ...Same<K, null>[]]>(
  first: Typed<K>, ...others: T) => Column<AsKind<Widest<Full<K>, T>> | (null extends K ? AllCanBeEmpty<T> : never)>
