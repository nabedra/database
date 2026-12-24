/** Columns and calculations while the program runs. Each is immutable, knows its type, and refuses a mistake at once. */
import type { Column, Extreme, KindOfValue, OrderOptions, Ordered, Ordering, Total, Typed, WhenFunction } from "./column.js"
import {
  arithmetic, averageType, decimalType, familyOf, inWords, isInteger, isNumeric, literal, roundedType, scalar, shown, sumType, widest,
  withEmpty,
  type Family, type Kind, type Type, type ValueLiteral,
} from "./kinds.js"
import { closest, explainMissing, quoted, refuse, suggest } from "./mistakes.js"
import type { Step, TableDescription } from "./plan.js"

/** A model, a shape or an alias: what makes `Order.id` and `Customer.id` different columns. */
export interface Owner {
  readonly label: string
  readonly table: string | null
  readonly key: string | null
  readonly columns: readonly (readonly [string, Type])[]
  /** How a shape calculates its columns. */
  readonly definitions: ReadonlyMap<string, Expression> | null
  /** The table itself, when it was found by name or ID and not by a model. */
  readonly pinned?: TableDescription
}

/** Why a column can be empty: the end of the sentence that says so. Null when it can't. */
export type Why = "" | " when the join finds no row" | " when there are no rows" | null

type Node =
  | { readonly is: "name"; readonly owner: Owner; readonly name: string }
  | { readonly is: "here"; readonly step: Step; readonly index: number; readonly name: string }
  /** A type of a model. With `wrong`, there is no such type, and whoever gives it a name says why. */
  | { readonly is: "declared"; readonly wrong: string | null }
  | { readonly is: "value"; readonly value: unknown; readonly wire: readonly unknown[] }
  | {
    readonly is: "call"; readonly fn: string; readonly args: readonly Expression[]
    /** What is no column: a unit, a pattern. The options, which can be left out, go last and together. */
    readonly plain: readonly unknown[]; readonly options: Options | null
  }
  | { readonly is: "over"; readonly of: Expression; readonly window: Window }
  | { readonly is: "optional"; readonly of: Expression }
type Options = Readonly<Record<string, unknown>>
interface Window {
  readonly per: readonly Expression[]
  readonly order: readonly SortKey[]
  readonly last: { readonly rows: number } | { readonly seconds: number } | null
}

/** What a calculation has inside: a total, a look at other rows, or a value of the row itself. */
const hasTotal = 1, hasWindow = 2, hasRow = 4

export class Expression {
  constructor(readonly node: Node, readonly type: Type, readonly parts: number) {}

  get isTotal(): boolean { return (this.parts & hasTotal) !== 0 }
  /** Whether it can differ from row to row, which a calculation with values alone can't. */
  get isOfRow(): boolean { return (this.parts & hasRow) !== 0 }
  get isWindow(): boolean { return (this.parts & hasWindow) !== 0 }

  asc(options?: OrderOptions): SortKey { return new SortKey("asc", this, options) }
  desc(options?: OrderOptions): SortKey { return new SortKey("desc", this, options) }

  optional(): Expression {
    return new Expression({ is: "optional", of: this }, withEmpty(this.type, true), this.parts)
  }

  over(options?: unknown): Expression {
    const { node } = this
    const kind = node.is === "call" ? functions[node.fn].total : ""
    if (kind === "") refuse(".over() goes right after a total or a rank. Write column.sum().over(...).")
    return new Expression({ is: "over", of: this, window: checkWindow(options, (node as { fn: string }).fn) }, this.type, hasWindow | hasRow)
  }

  when(condition: unknown, value: unknown): Expression {
    return make("when", [...this.#cases(), condition, value])
  }

  otherwise(value: unknown): Expression {
    if (value === null) refuse("Without otherwise() the rest is empty already. Leave it out.")
    return make("when", [...this.#cases(), value])
  }

  #cases(): readonly Expression[] {
    const { node } = this
    if (node.is !== "call" || node.fn !== "when" || node.args.length % 2 !== 0) {
      return refuse("otherwise() and a second when() go after when(condition, value).")
    }
    return node.args
  }
}

/** `column.desc()`, for orderBy() and over(). */
export class SortKey implements Ordering {
  readonly nullsFirst: boolean

  constructor(readonly order: "asc" | "desc", readonly by: Expression, options: OrderOptions = {}) {
    const { nullsFirst = false, ...others } = options
    if (typeof nullsFirst !== "boolean" || Object.keys(others).length > 0) {
      refuse(`${order}() takes { nullsFirst: true }, and nothing else. Write ${order}({ nullsFirst: true }).`)
    }
    this.nullsFirst = nullsFirst
  }
}

export function camel(name: string): string {
  return name.replace(/_([a-z0-9])/g, (_, letter: string) => letter.toUpperCase())
}

/** How a message names it. */
export function label(value: unknown): string {
  if (!(value instanceof Expression)) return shown(value)
  const { node } = value
  switch (node.is) {
    case "name": case "here": return quoted(node.name)
    case "value": return shown(node.value)
    case "declared": return "a column that is in no model"
    case "optional": return label(node.of)
    case "over": return inside(label(node.of))
    default: {
      if (node.args.length === 0) return node.fn === "count_rows" ? "count()" : `${camel(node.fn)}()`
      const column = node.args.find(arg => arg.node.is !== "value")
      return column === undefined ? "the calculation" : inside(label(column))
    }
  }
}
const inside = (name: string): string => name.startsWith('"') ? `the calculation on ${name}` : name

// ---- What each function takes and gives. The names are those of orm/contract/olap/functions.json. ---------------------

type Need = "number" | "int" | "text" | "bool" | "date" | "timestamp" | "list" | "record" | "any" | "readable" | "instant"
  /** The same type as the others, or an item of the list before. */
  | "like" | "item"
type Rule = "same" | "widest" | "arithmetic" | "round" | "sum" | "average" | "item" | "list" | "digits" | "field"
interface Spec {
  /** One for each argument. With `many`, the last one is for the rest too. */
  readonly needs: readonly Need[]
  readonly result: Type | Rule
  /** When the result is empty. */
  readonly empty: "any" | "never" | "always" | "last" | "all" | "when" | "field" | "item"
  readonly total: "" | "total" | "rank"
}

const text = scalar("text"), int = scalar("int"), float = scalar("float"), bool = scalar("bool")
const day = scalar("date"), instant = scalar("timestamp")
const functions: Record<string, Spec> = {}
function define(names: string, needs: string, result: Type | Rule = "same", empty: Spec["empty"] = "any", total: Spec["total"] = ""): void {
  const spec: Spec = { needs: needs.split(" ") as Need[], result, empty, total }
  for (const name of names.split(" ")) functions[name] = spec
}
define("add sub mul div mod", "like like", "arithmetic")
define("floordiv", "int int", "arithmetic")
define("neg abs", "number")
define("round", "number", "round")
define("floor ceil sign", "number", int)
define("sqrt exp sin cos tan", "number", float)
define("ln log10 log2", "number", float, "always")
define("pow atan2", "number number", float)
define("eq ne lt le gt ge is_in", "like like", bool)
define("between", "like like like", bool)
define("is_null", "any", bool, "never")
define("same_as", "like like", bool, "never")
define("greatest least", "like like", "widest", "all")
define("and or", "bool bool", bool)
define("not", "bool", bool)
define("when", "like", "widest", "when")
define("fill_null", "like like", "widest", "last")
define("null_if", "like like", "same", "always")
define("lower upper title trim trim_start trim_end reverse sha256", "text")
define("length", "text", int)
define("contains starts_with ends_with", "text text", bool)
define("find", "text text", int)
define("matches", "text", bool)
define("extract", "text", text, "always")
define("replace", "text text text")
define("replace_matches concat", "text", text)
define("slice", "text int int")
define("split", "text text", { name: "list", item: text, empty: false })
define("pad_start pad_end", "text int text")
define("repeat", "text int")
define("trunc last_day", "date", day)
define("trunc_time in_zone", "timestamp")
define("year quarter month week day weekday day_of_year", "date", int)
define("hour minute second", "timestamp", int)
define("add_days add_months", "date int")
define("add_seconds", "timestamp int")
define("days_until months_until", "date date", int)
define("seconds_until", "timestamp timestamp", int)
define("format", "date", text)
define("to_text", "any", text)
define("to_int", "any", int)
define("to_float", "any", float)
define("to_decimal", "any", "digits")
define("to_bool", "any", bool)
define("to_date", "readable", day)
define("to_timestamp", "instant", instant)
define("list_length", "list", int)
define("list_contains", "list item", bool, "item")
define("list_get", "list int", "item", "always")
define("field", "record", "field", "field")
define("count_rows", "any", int, "never", "total")
define("count count_distinct", "any", int, "never", "total")
define("sum", "number", "sum", "any", "total")
define("avg percentile", "number", "average", "any", "total")
define("min max", "any", "same", "any", "total")
define("stddev variance", "number", float, "always", "total")
define("correlation", "number number", float, "always", "total")
define("any all", "bool", "same", "any", "total")
define("min_by max_by", "any any", "same", "any", "total")
define("to_list", "any", "list", "never", "total")
define("row_number rank dense_rank buckets", "any", int, "never", "rank")
define("previous next", "any", "same", "always", "rank")
define("first last", "any", "same", "any", "rank")

/** The wire name of every function a query can use. */
export const functionNames: readonly string[] = Object.keys(functions)

const everything: readonly Family[] = ["text", "int", "float", "decimal", "bool", "date", "timestamp", "bytes", "list", "record"]
const accepts: Record<Exclude<Need, "like" | "item">, { readonly words: string; readonly families: readonly Family[]; readonly example: string }> = {
  number: { words: "a number", families: ["int", "float", "decimal"], example: "10" },
  int: { words: "an int", families: ["int"], example: "10" },
  text: { words: "text", families: ["text"], example: '"..."' },
  bool: { words: "a condition", families: ["bool"], example: "a comparison, such as column.gt(0)" },
  date: { words: "a date or a timestamp", families: ["date", "timestamp"], example: '"2026-01-31"' },
  timestamp: { words: "a timestamp", families: ["timestamp"], example: '"2026-01-31T10:00:00Z"' },
  list: { words: "a list", families: ["list"], example: "a column" },
  record: { words: "a record", families: ["record"], example: "a column" },
  any: { words: "a column", families: everything, example: "a column" },
  readable: { words: "text or a timestamp", families: ["text", "timestamp", "date"], example: "a column" },
  instant: { words: "text, a date or an int", families: ["text", "date", "int", "timestamp"], example: "a column" },
}

/** The type of the result, without whether it can be empty. */
function resultOf(spec: Spec, fn: string, types: readonly Type[], plain: readonly unknown[], options: Options | null): Type {
  const { result } = spec
  // A default can have more digits than the column.
  const instead = options?.default
  if (instead instanceof Expression) return widest(types[0], instead.type)!
  switch (result) {
    case "same": return withEmpty(types[0], false)
    case "round": return roundedType(types[0], Number(options?.digits ?? 0))
    case "widest": {
      const values = fn === "when" ? types.filter((_, index) => isCaseValue(index, types.length)) : types
      return values.reduce((found, type) => widest(found, type)!, withEmpty(values[0], false))
    }
    case "arithmetic": return arithmetic(fn, types[0], types[1])
    case "sum": return sumType(types[0])
    case "average": return averageType(types[0])
    case "item": return withEmpty(types[0].item!, false)
    case "list": return { name: "list", item: withEmpty(types[0], false), empty: false }
    case "digits": return decimalType(plain[0] as number, plain[1] as number)
    case "field": return withEmpty(fieldOf(types[0], plain[0])!, false)
    default: return result
  }
}
const fieldOf = (record: Type, name: unknown): Type | undefined => record.fields!.find(([field]) => field === name)?.[1]
/** when(condition, value, condition, value, otherwise) */
const isCaseValue = (index: number, count: number): boolean => index % 2 === 1 || index === count - 1

/** Why the result can be empty, from why the arguments can. The rules are in orm/contract/olap/PLAN.md. */
function whyOf(spec: Spec, types: readonly Type[], reasons: readonly Why[], plain: readonly unknown[], options: Options | null): Why {
  if (options !== null) {
    if (options.errors === "null") return ""
    if (options.default !== undefined) return reasons[0]
  }
  const first = (list: readonly Why[]): Why => list.find(reason => reason !== null) ?? null
  switch (spec.empty) {
    case "never": return null
    case "always": return ""
    case "last": return reasons[reasons.length - 1]
    case "all": return reasons.includes(null) ? null : reasons[0]
    case "when": return reasons.length % 2 === 0 ? "" : first(reasons.filter((_, index) => isCaseValue(index, reasons.length)))
    // An empty item could be the one that isn't found.
    case "item": return first(reasons) ?? (types[0].item!.empty ? "" : null)
    case "field": return reasons[0] ?? (fieldOf(types[0], plain[0])!.empty ? "" : null)
    default: return first(reasons)
  }
}

// ---- Making a calculation, and saying what is wrong with it ------------------------------------------------------------

/** A column or a calculation. A value takes the type of what it meets, so it is no column yet. */
const isColumn = (value: unknown): value is Expression => value instanceof Expression && value.node.is !== "value"
const valueOf = (value: unknown): unknown => value instanceof Expression && value.node.is === "value" ? value.node.value : value

function asValue(value: unknown, near: Type | null): Expression | null {
  const found = literal(valueOf(value), near)
  return found === null ? null : new Expression({ is: "value", value: valueOf(value), wire: found.wire }, found.type, 0)
}

function make(fn: string, given: readonly unknown[], plain: readonly unknown[] = [], options: Options | null = null): Expression {
  const spec = functions[fn]
  let parts = 0
  for (const each of given) {
    if (!(each instanceof Expression)) {
      if (each instanceof SortKey) refuse(".desc() and .asc() go last, in orderBy(). Write orderBy(column.sum().desc()).")
      if (each === undefined) refuse(`${called(fn)} got undefined instead of a value. Is the name of the variable right?`)
      continue
    }
    if (each.node.is === "declared") refuse(`${called(fn)} needs a column of a model, such as orders.id, and this one has no name yet.`)
    if (isUnfinished(each)) refuse(unfinished(each))
    parts |= each.parts
  }
  if (fn === "add" || fn === "sub") checkMoved(fn, given)
  const args = spec.needs[0] === "like" ? alike(fn, given) : needed(fn, spec, given)
  if (spec.total !== "") {
    if ((parts & (hasTotal | hasWindow)) !== 0) {
      refuse(`${camel(fn)}() is a total of ${(parts & hasTotal) !== 0 ? "a total" : "an over()"}, which takes two steps. `
        + "Put the first one in select(), and this one in the next select().")
    }
    parts = spec.total === "total" ? hasTotal : hasRow
  } else if ((parts & hasTotal) !== 0 && (parts & hasRow) !== 0) {
    refuse("This mixes a total with a column of each row. Write column.sum().over() to have the total next to each row.")
  }
  const types = args.map(arg => arg.type)
  const says = whyOf(spec, types, types.map(type => type.empty ? "" : null), plain, options)
  return new Expression({ is: "call", fn, args, plain, options }, withEmpty(resultOf(spec, fn, types, plain, options), says !== null), parts)
}

const called = (fn: string): string => `${camel(fn)}()`

/** Arguments that each need their own type. */
function needed(fn: string, spec: Spec, given: readonly unknown[]): Expression[] {
  return given.map((value, index) => {
    const need = spec.needs[Math.min(index, spec.needs.length - 1)] as Exclude<Need, "like">
    if (need === "item") return itemOf(given[0] as Expression, value)
    if (isColumn(value)) return accepts[need].families.includes(familyOf(value.type)) ? value : wrongKind(fn, need, value)
    if (value === null) refuse(`${called(fn)} needs ${accepts[need].words}, not null. Leave it out, or use isNull() to look for empty values.`)
    const near = fn === "floordiv" ? given.find((each): each is Expression => isColumn(each) && isInteger(each.type))?.type ?? null : wantedBy[need] ?? null
    const found = need === "date" ? asDay(value) : asValue(value, near)
    if (found !== null && accepts[need].families.includes(familyOf(found.type))) return fitting(fn, found, near)
    return refuse(`${called(fn)} needs ${accepts[need].words}, not ${label(value)}. Write ${accepts[need].example}.`)
  })
}
const wantedBy: Partial<Record<Need, Type>> = { text, bool, timestamp: instant }
/** "2026-12-31" is a date, and with an hour it is a timestamp. */
const asDay = (value: unknown): Expression | null => asValue(value, day) ?? asValue(value, instant)

function itemOf(list: Expression, value: unknown): Expression {
  const item = list.type.item!, name = `An item of ${label(list)}`
  if (isColumn(value)) return widest(item, value.type) === null ? apart("list_contains", name, item, value) : value
  return asValue(value, item) ?? refuse(`${name} is ${inWords(item)}, so it can't be compared with ${label(value)}. ${instead(value, item)}`)
}

// Where a value becomes part of the answer. Elsewhere it is only compared, and a large one does no harm.
const keeps = new Set(["add", "sub", "mul", "mod", "floordiv", "greatest", "least", "when", "fill_null"])
/** The answer has the type of the column, so a value must fit in it. */
function fitting(fn: string, value: Expression, near: Type | null): Expression {
  if (near !== null && isInteger(near) && near.name !== "int" && value.type.name === "int" && keeps.has(fn)) {
    refuse(`${label(value)} doesn't fit in an int of ${near.name.slice(3)} bits. Convert the column with .toInt().`)
  }
  return value
}

/** Arguments that go together. A value takes the type of the columns it meets, and alone the values decide together. */
function alike(fn: string, given: readonly unknown[]): Expression[] {
  const cases = fn === "when"
  let near: Type | null = null, first: unknown
  for (let index = 0; index < given.length; index++) {
    const value = given[index]
    if (cases && !isCaseValue(index, given.length)) {
      if (!isColumn(value) || value.type.name !== "bool") {
        refuse(`when() needs a condition first, and ${label(value)} is ${isColumn(value) ? inWords(value.type) : "a value"}. Write when(column.gt(0), value).`)
      }
    } else if (isColumn(value)) {
      const wide: Type | null = near === null ? value.type : widest(near, value.type)
      if (wide === null) return apart(fn, label(first), near!, value)
      if (near === null) first = value
      near = wide
    }
  }
  if (near === null) {
    for (let index = 0; index < given.length; index++) {
      if (cases && !isCaseValue(index, given.length)) continue
      const found = asValue(given[index], near)
      if (found === null) return oddValue(fn, given[0], near!, given[index])
      near = near === null ? found.type : widest(near, found.type) ?? found.type
    }
  }
  const args = given.map((value, index) => {
    if (isColumn(value)) return value
    if (value === null) refuse("Nothing equals an empty value. Write column.isNull().")
    return fitting(fn, asValue(value, near) ?? oddValue(fn, first ?? given[0], near!, value), near)
  })
  if (functions[fn].result === "arithmetic") for (const arg of args) if (!isNumeric(arg.type)) wrongKind(fn, "number", arg)
  return args
}

const conversions: Partial<Record<Family, string>> = {
  text: ".toText()", int: ".toInt()", float: ".toFloat()", decimal: ".toDecimal(12, 2)", date: ".toDate()", timestamp: ".toTimestamp()",
  bool: ".toBool()",
}

/** Two columns whose types don't go together. */
function apart(fn: string, first: string, left: Type, second: Expression): never {
  const a = familyOf(left), b = familyOf(second.type), name = label(second)
  if (isNumeric(left) && isNumeric(second.type)) {
    return refuse(`${first} is ${inWords(left)} and ${name} is ${inWords(second.type)}, and mixing them loses digits. `
      + "Convert one with .toDecimal(12, 2) or .toFloat().")
  }
  if (functions[fn].result === "arithmetic") {
    return isNumeric(left) ? wrongKind(fn, "number", second) : wrongNeed(fn, "number", first, left)
  }
  const advice = conversions[a] !== undefined && conversions[b] !== undefined ? `Convert ${name} with ${conversions[a]}.` : "Compare columns of one type."
  const verb = fn === "when" ? "be the values of one when()" : fn === "fill_null" ? "fill one column" : "be compared"
  return refuse(`${first} is ${inWords(left)} and ${name} is ${inWords(second.type)}, so they can't ${verb}. ${advice}`)
}

/** A value that doesn't go with the type of the column it meets. */
function oddValue(fn: string, column: unknown, near: Type, value: unknown): never {
  if (functions[fn].result === "arithmetic" && !isNumeric(near)) return wrongNeed(fn, "number", label(column), near)
  if (fn === "when") return refuse(`when() gives ${inWords(near)} in one case and ${label(value)} in another. ${instead(value, near)}`)
  const verb = functions[fn].result === "arithmetic" ? "worked out" : fn === "fill_null" ? "filled" : "compared"
  return refuse(`${label(column)} is ${inWords(near)}, so it can't be ${verb} with ${label(value)}. ${instead(value, near)}`)
}

const wrongKind = (fn: string, need: Exclude<Need, "like" | "item">, column: Expression): never =>
  wrongNeed(fn, need, label(column), column.type)

function wrongNeed(fn: string, need: Exclude<Need, "like" | "item">, name: string, type: Type): never {
  if (fn === "add" && type.name === "text") return refuse(`+ adds numbers, and ${name} is text. Write concat(a, b) to join texts.`)
  return refuse(`${called(fn)} needs ${accepts[need].words}, and ${name} is ${inWords(type)}. ${advice(need, familyOf(type))}`)
}

function advice(need: Need, family: Family): string {
  const number = family === "int" || family === "float" || family === "decimal"
  const moment = family === "date" || family === "timestamp"
  switch (need) {
    case "number":
      return moment ? "Take a part of it first, such as .year()." : family === "bool" ? "Write .toInt() first."
        : family === "text" ? "Write .toDecimal(12, 2) or .toFloat() first."
        : family === "list" ? "Take one item or the length first, .listGet(0) or .listLength()." : "Pick a column that is a number."
    case "bool": return `Compare it with something, such as ${number ? "column.gt(0)" : "column.eq(value)"}.`
    case "list": return family === "text" ? 'Write .split(",") first.' : "Pick a column that is a list."
    case "record": return "Pick a column that is a record."
    case "int": return number || family === "text" ? "Write .toInt() first." : "Pick a column that is an int."
    case "text": return "Write .toText() first."
    default:
      if (family !== "text" && family !== "int" && !moment) return "Pick a column that is a date."
      return need === "timestamp" || family === "int" ? "Write .toTimestamp() first." : need === "date" ? "Write .toDate() first." : "Write .toText() first."
  }
}

/** The value written in the type of the column, when there is a way. */
function instead(value: unknown, type: Type): string {
  const plain = valueOf(value), written = String(plain)
  const number = /^-?\d+(\.\d+)?$/.test(written)
  switch (familyOf(type)) {
    case "text": return typeof plain === "object" ? 'Write a text, such as "ES".' : `Write ${quoted(written)}.`
    case "decimal": return number ? `Write "${written}".` : 'Write a decimal, such as "10.00".'
    case "int": return /^-?\d+$/.test(written) ? `Write ${written}.` : "Write a whole number, such as 10."
    case "float": return number ? `Write ${written}.` : "Write a number, such as 0.5."
    case "bool": return "Write true or false."
    case "date": case "timestamp": {
      const found = /^(\d{4})(-\d\d-\d\d)?/.exec(written)
      const date = found === null ? "2026-01-31" : found[1] + (found[2] ?? "-01-01")
      return `Write "${date}${type.name === "date" ? "" : "T00:00:00Z"}".`
    }
    default: return `Use a column that is ${inWords(type)}.`
  }
}

/** A date plus a number, or minus another date. */
function checkMoved(fn: string, given: readonly unknown[]): void {
  const dates = given.map(value => isColumn(value) && (value.type.name === "date" || value.type.name === "timestamp"))
  const at = dates.indexOf(true)
  if (at < 0) return
  const other = valueOf(given[1 - at])
  if (fn === "sub" && (dates[1 - at] || typeof other === "string" || other instanceof Date)) {
    refuse("Dates aren't subtracted here. Write start.daysUntil(end).")
  }
  refuse(`${label(given[at])} is ${inWords((given[at] as Expression).type)}, and a number could be days or months. Write .addDays(1) or .addMonths(1).`)
}

/** rank(), previous() and the others that are no column before over(). */
export const isUnfinished = (value: Expression): boolean => value.node.is === "call" && functions[value.node.fn].total === "rank"
export function unfinished(value: Expression): string {
  const { fn, args, plain } = value.node as { fn: string; args: readonly Expression[]; plain: readonly unknown[] }
  const written = `${args.length > 0 ? "column." : ""}${camel(fn)}(${plain.join(", ")})`
  return `${called(fn)} needs to know which rows it looks at. Write ${written}.over({ orderBy: column }).`
}

// ---- What a step accepts ---------------------------------------------------------------------------------------------

/** A condition that looks at one row, for where() and join(). */
export function checkCondition(value: unknown, step: string): Expression {
  if (!(value instanceof Expression)) {
    if (typeof value === "boolean" || value === undefined) {
      return refuse(`${step} got ${String(value)}, not a condition. JavaScript worked it out by itself: write column.eq(value), not column === value.`)
    }
    return refuse(`${step} takes conditions, not ${typeof value === "string" ? "text" : shown(value)}. Write it with columns, such as s => s.country.eq("ES").`)
  }
  if (value.isTotal || value.isWindow || isUnfinished(value)) {
    refuse(`${step} looks at one row at a time. Put the total or rank in select() first, then use its name in where().`)
  }
  if (value.type.name !== "bool") {
    const family = familyOf(value.type)
    const hint = isNumeric(value.type) ? "column.gt(0)" : family === "list" || family === "record" || family === "bytes" ? "column.isNull()" : "column.eq(value)"
    refuse(`${step} needs a condition, and ${label(value)} is ${inWords(value.type)}. Write a comparison, such as ${hint}.`)
  }
  return value
}

export function checkColumn(value: unknown, step: string, example: string): Expression {
  if (value instanceof Expression) {
    return value.node.is === "declared" ? refuse(`${step} got a type without a name. Give it one in model() or shape().`) : value
  }
  if (value instanceof SortKey) return refuse(`${step} doesn't sort. Write orderBy(column.${value.order}()) after it.`)
  if (typeof value === "string" && /^[A-Za-z_]\w*$/.test(value)) return refuse(`${step} takes columns, not text. Write s => s.${value}.`)
  return refuse(`${step} takes columns, not ${typeof value === "string" ? "text" : shown(value)}. Write ${example}.`)
}

/** A column of each row, for what sorts or divides them. */
export function checkRow(value: unknown, step: string, example: string): Expression {
  const column = checkColumn(value, step, example)
  if (column.isTotal || column.isWindow || isUnfinished(column)) {
    refuse(`${step} can't use a total or a rank directly. Put it in select() first, then use its name.`)
  }
  return column
}

export function checkOrder(value: unknown, step: string): SortKey {
  const key = value instanceof SortKey ? value : new SortKey("asc", checkRow(value, step, "orderBy(s => s.price.desc())"))
  checkRow(key.by, step, "")
  return key
}

function checkWindow(options: unknown, fn: string): Window {
  if (options === undefined) options = {}
  if (typeof options !== "object" || options === null || options instanceof Expression || options instanceof SortKey || Array.isArray(options)) {
    return refuse("over() takes its options by name. Write over({ per: column, orderBy: column }).")
  }
  const { per, orderBy, last, ...others } = options as Record<string, unknown>
  for (const name of Object.keys(others)) refuse(`over() has no option ${quoted(name)}. ${suggest(name, ["per", "orderBy", "last"])}`)
  const list = (value: unknown): unknown[] => value === undefined ? [] : Array.isArray(value) ? value : [value]
  const groups = list(per).map(key => checkRow(key, "over()", "over({ per: column })"))
  const order = list(orderBy).map(key => checkOrder(key, "over()"))
  if (functions[fn].total === "rank" && order.length === 0) refuse(`${called(fn)} needs an order. Write .over({ orderBy: column }).`)
  if (last === undefined) return { per: groups, order, last: null }
  if (order.length === 0) refuse("last needs an order: the last rows of what? Write .over({ orderBy: column, last: 7 }).")
  if (functions[fn].total === "rank" && fn !== "first" && fn !== "last") refuse(`${called(fn)} looks at one row, so last changes nothing. Leave last out.`)
  if (typeof last === "number" && Number.isSafeInteger(last) && last > 0) return { per: groups, order, last: { rows: last } }
  const units: Record<string, number> = { days: 86_400, hours: 3_600, minutes: 60, seconds: 1 }
  let seconds = 0
  if (typeof last !== "object" || last === null) return refuse(`last needs a number of rows from 1, or a time such as { days: 7 }, not ${shown(last)}. Write last: 7.`)
  for (const [unit, amount] of Object.entries(last)) {
    if (!Object.hasOwn(units, unit)) refuse(`last has no unit ${quoted(unit)}. ${suggest(unit, Object.keys(units))}`)
    seconds += units[unit] * (amount as number)
  }
  if (!Number.isSafeInteger(seconds) || seconds <= 0) refuse("last needs at least one whole second. Write last: { days: 7 }.")
  if (order.length !== 1 || (order[0].by.type.name !== "date" && order[0].by.type.name !== "timestamp")) {
    refuse("last: { days } needs an order by one date or timestamp. Write last: 7 for the last 7 rows.")
  }
  return { per: groups, order, last: { seconds } }
}

// ---- Options ---------------------------------------------------------------------------------------------------------

function wholeOption(value: unknown, method: string, low: number): number {
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= low) return value
  return refuse(`${method}() needs a whole number from ${low}, not ${shown(value)}. Write ${method}(${Math.max(low, 1)}).`)
}

/** The option `{ errors: "null" }` of the conversions. */
function errorOption(options: unknown, method: string): Options | null {
  if (options === undefined) return null
  if (typeof options === "object" && options !== null && (options as Options).errors === "null") return { errors: "null" }
  return refuse(`${method}() takes { errors: "null" }, which gives an empty value for what can't be converted, not ${shown(options)}. Leave it out to stop at the first error.`)
}

/** The option `{ error: 0.01 }` of the totals that can be approximate. */
function precision(options: unknown, method: string, before = ""): Options | null {
  if (options === undefined) return null
  const error = (options as Options | null)?.error
  if (typeof error === "number" && error > 0 && error < 1) return { error }
  return refuse(`error is a part of 1, not ${shown(error)}. Write ${method}(${before}{ error: 0.01 }) for 1%.`)
}

/** A pattern as the server reads it. The flags i, m and s go in front. */
function patternText(pattern: unknown, method: string): string {
  if (typeof pattern === "string") return pattern
  if (!(pattern instanceof RegExp)) return refuse(`${method}() needs a pattern such as /special.*requests/, not ${label(pattern)}.`)
  const { source, flags } = pattern
  if (/\\[1-9]|\(\?<?[=!]|\\k</.test(source)) {
    refuse(`${method}() can't look ahead, look behind or refer to a group, as ${String(pattern)} does. Write it as two conditions.`)
  }
  const kept = [...flags].filter(flag => "ims".includes(flag)).sort().join("")
  return (kept === "" ? "" : `(?${kept})`) + source.replaceAll("\\/", "/")
}

function textOption(value: unknown, method: string): string {
  return typeof value === "string" ? value : refuse(`${method}() needs a text here, not ${label(value)}. Write "...".`)
}

function datePattern(pattern: unknown, method: string): string {
  const written = textOption(pattern, method)
  return written.includes("%") ? refuse(`${method}() has no % signs in its patterns. Write "yyyy-MM-dd HH:mm:ss".`) : written
}

function unitOption(unit: unknown, method: string, units: readonly string[]): string {
  return typeof unit === "string" && units.includes(unit) ? unit : refuse(`${method}() has no unit ${shown(unit)}. ${suggest(unit, units)}`)
}
const dateUnits = ["year", "quarter", "month", "week", "day"], timeUnits = ["hour", "minute", "second"]

/** Why there is no decimal with these digits, or null when there is one. */
export function wrongDigits(digits: unknown, scale: unknown, method: string): string | null {
  const fits = Number.isInteger(digits) && Number.isInteger(scale) && (digits as number) >= 1 && (digits as number) <= 38
    && (scale as number) >= 0 && (scale as number) <= (digits as number)
  return fits ? null
    : `A decimal has 1 to 38 digits, and its scale is part of them. ${shown(digits)} and ${shown(scale)} don't fit. Write ${method}(12, 2).`
}
function checkDigits(digits: unknown, scale: unknown, method: string): [number, number] {
  const wrong = wrongDigits(digits, scale, method)
  return wrong === null ? [digits as number, scale as number] : refuse(wrong)
}

/** toDate("dd/MM/yyyy", { errors: "null" }), with either one left out. */
function readWith(self: Expression, fn: string, pattern: unknown, options: unknown): Expression {
  if (typeof pattern === "object" && options === undefined) [pattern, options] = [undefined, pattern]
  const errors = errorOption(options, camel(fn))
  return make(fn, [self], [], pattern === undefined ? errors : { pattern: datePattern(pattern, camel(fn)), ...errors })
}

function neighbour(self: Expression, fn: string, rows: unknown, otherwise: unknown): Expression {
  const offset = wholeOption(rows, fn, 1)
  const options: Record<string, unknown> = offset === 1 ? {} : { offset }
  if (otherwise !== undefined) options.default = alike("fill_null", [self, otherwise])[1]
  return make(fn, [self], [], Object.keys(options).length === 0 ? null : options)
}

function compared(self: Expression, fn: string, other: unknown): Expression {
  if (other === null) refuse(`Nothing equals an empty value. Write ${fn === "ne" ? "column.isNull().not()" : "column.isNull()"}.`)
  return make(fn, [self, other])
}

function padded(self: Expression, fn: string, length: unknown, fill: unknown = " "): Expression {
  return make(fn, [self, length, fill])
}

/** The methods that do more than give their arguments to the function with their name. */
const methods: Record<string, (this: Expression, ...args: never[]) => unknown> = {
  is_in(values: Iterable<unknown>) {
    if (values instanceof Expression) refuse('isIn() needs a list of values. To look in another table write join(other, ..., "semi").')
    if (typeof values === "string" || values instanceof Uint8Array || values === null
        || typeof (values as Iterable<unknown> | undefined)?.[Symbol.iterator] !== "function") {
      return refuse(`isIn() needs a list. Write isIn([${shown(values)}]).`)
    }
    const found = [...values]
    if (found.includes(null)) refuse("isIn() never finds an empty value. Write column.isIn([...]).or(column.isNull()).")
    if (found.length === 0) refuse("isIn() needs at least one value. Leave the condition out when there is none.")
    const column = found.find(isColumn)
    if (column !== undefined) refuse(`isIn() takes values, not columns. Write column.eq(other) for ${label(column)}.`)
    return make("is_in", [this, ...found])
  },
  fill_null(value: unknown) {
    if (value === null) refuse("fillNull() needs a value that isn't empty. Write .optional() to accept empty values.")
    return make("fill_null", [this, value])
  },
  between(low: unknown, high: unknown) {
    if (low === null || high === null) refuse("between() needs two values that aren't empty. Write column.ge(low) or column.le(high).")
    return make("between", [this, low, high])
  },
  round(digits: unknown = 0) {
    const places = wholeOption(digits, "round", -38)
    return make("round", [this], [], places === 0 ? null : { digits: places })
  },
  matches(pattern: unknown) { return make("matches", [this], [patternText(pattern, "matches")]) },
  extract(pattern: unknown, group?: unknown) {
    const options = group === undefined ? null : { group: wholeOption(group, "extract", 0) }
    return make("extract", [this], [patternText(pattern, "extract")], options)
  },
  replace_matches(pattern: unknown, by: unknown) {
    return make("replace_matches", [this], [patternText(pattern, "replaceMatches"), textOption(by, "replaceMatches")])
  },
  slice(start: unknown, length?: unknown) {
    for (const value of [start, length]) {
      if ((typeof value === "number" || typeof value === "bigint") && value < 0) {
        refuse(`slice() counts from 0, not ${value}. For the last characters write column.reverse().slice(0, 3).reverse().`)
      }
    }
    return make("slice", length === undefined ? [this, start] : [this, start, length])
  },
  pad_start(length: unknown, fill?: unknown) { return padded(this, "pad_start", length, fill) },
  pad_end(length: unknown, fill?: unknown) { return padded(this, "pad_end", length, fill) },
  trunc(unit: unknown) {
    if (timeUnits.includes(unit as string)) refuse(`trunc() gives a date, which has no ${String(unit)}. Write .truncTime(${quoted(unit)}).`)
    return make("trunc", [this], [unitOption(unit, "trunc", dateUnits)])
  },
  trunc_time(unit: unknown) {
    if (dateUnits.includes(unit as string)) refuse(`truncTime() gives the start of an hour, minute or second. Write .trunc(${quoted(unit)}).`)
    return make("trunc_time", [this], [unitOption(unit, "truncTime", timeUnits)])
  },
  format(pattern: unknown) { return make("format", [this], [datePattern(pattern, "format")]) },
  in_zone(zone: unknown) { return make("in_zone", [this], [textOption(zone, "inZone")]) },
  to_int(options?: unknown) { return make("to_int", [this], [], errorOption(options, "toInt")) },
  to_float(options?: unknown) { return make("to_float", [this], [], errorOption(options, "toFloat")) },
  to_bool(options?: unknown) { return make("to_bool", [this], [], errorOption(options, "toBool")) },
  to_decimal(digits: unknown, scale: unknown, options?: unknown) {
    return make("to_decimal", [this], checkDigits(digits, scale, "toDecimal"), errorOption(options, "toDecimal"))
  },
  to_date(pattern?: unknown, options?: unknown) { return readWith(this, "to_date", pattern, options) },
  to_timestamp(pattern?: unknown, options?: unknown) { return readWith(this, "to_timestamp", pattern, options) },
  list_get(place: unknown) {
    if (typeof place === "number" && place < 0) {
      refuse(`listGet() counts from 0, not ${place}. For the last item write column.listGet(column.listLength().sub(1)).`)
    }
    return make("list_get", [this, place])
  },
  field(name: unknown) {
    if (this.type.fields === undefined) return wrongKind("field", "record", this)
    if (fieldOf(this.type, name) === undefined) {
      refuse(`${label(this)} has no field ${shown(name)}. ${suggest(name, this.type.fields.map(([field]) => field))}`)
    }
    return make("field", [this], [name])
  },
  count_distinct(...more: unknown[]) {
    const last = more.at(-1)
    const options = last === undefined || last instanceof Expression ? undefined : more.pop()
    return make("count_distinct", [this, ...more.map(column => checkRow(column, "countDistinct()", "a column"))], [], precision(options, "countDistinct"))
  },
  percentile(at: unknown, options?: unknown) {
    if (typeof at !== "number" || !(at >= 0 && at <= 1)) {
      refuse(`percentile() takes a part from 0 to 1, not ${shown(at)}. Write percentile(${typeof at === "number" && at > 1 && at <= 100 ? at / 100 : 0.5}).`)
    }
    return make("percentile", [this], [at], precision(options, "percentile", "0.5, "))
  },
  previous(rows: unknown = 1, otherwise?: unknown) { return neighbour(this, "previous", rows, otherwise) },
  next(rows: unknown = 1, otherwise?: unknown) { return neighbour(this, "next", rows, otherwise) },
}
for (const fn of ["eq", "ne", "lt", "le", "gt", "ge"]) methods[fn] = function (other: unknown) { return compared(this, fn, other) }
for (const fn of ["min_by", "max_by", "correlation"]) {
  methods[fn] = function (other: unknown) { return make(fn, [this, checkRow(other, called(fn), "a column")]) }
}

const notMethods = new Set(["count_rows", "when", "concat", "greatest", "least", "row_number", "rank", "dense_rank", "buckets"])
const methodNames = ["asc", "desc", "optional", "over"]
for (const [fn, spec] of Object.entries(functions)) {
  if (notMethods.has(fn)) continue
  const name = camel(fn), wanted = spec.needs.length - 1
  methodNames.push(name)
  const value = methods[fn] ?? function (this: Expression, ...given: unknown[]) {
    if (given.length !== wanted) {
      refuse(`${name}() takes ${wanted === 0 ? "nothing" : wanted === 1 ? "one value" : `${wanted} values`}, not ${given.length}. Write column.${name}(${"value, ".repeat(wanted).slice(0, -2)}).`)
    }
    return make(fn, [this, ...given])
  }
  Object.defineProperty(Expression.prototype, name, { value, writable: true, configurable: true })
}

// What PySpark, pandas and SQL call our functions. The answer completes "x() is ... here."
const cast = ".toInt(), .toFloat(), .toDecimal(12, 2), .toText() or .toDate()"
const foreign: Record<string, string> = {
  alias: "select({ newName: column })", as: "select({ newName: column })", name: "select({ newName: column })", isin: ".isIn([...])",
  isnull: ".isNull()", isna: ".isNull()", isNotNull: "column.isNull().not()", notnull: "column.isNull().not()",
  notna: "column.isNull().not()", fillna: ".fillNull(value)", coalesce: ".fillNull(value)", nullif: ".nullIf(value)",
  eqNullSafe: ".sameAs(other)", rlike: ".matches(pattern)", like: ".contains(text) or .matches(pattern)", ilike: ".lower().contains(text)",
  startswith: ".startsWith(text)", endswith: ".endsWith(text)", substr: ".slice(start, length)", substring: ".slice(start, length)",
  getItem: ".listGet(0)", getField: '.field("name")', initcap: ".title()", ltrim: ".trimStart()", rtrim: ".trimEnd()", strip: ".trim()",
  lpad: ".padStart(length)", rpad: ".padEnd(length)", len: ".length()", size: ".listLength()", locate: ".find(text)", instr: ".find(text)",
  regexp_extract: ".extract(pattern)", regexp_replace: ".replaceMatches(pattern, text)", array_contains: ".listContains(value)", cast,
  astype: cast, mean: ".avg()", median: ".percentile(0.5)", quantile: ".percentile(0.5)", percentile_approx: ".percentile(0.5, { error: 0.01 })",
  std: ".stddev()", var: ".variance()", corr: ".correlation(other)", nunique: ".countDistinct()",
  approx_count_distinct: ".countDistinct({ error: 0.01 })", collect_list: ".toList()", lag: ".previous()", shift: ".previous()", lead: ".next()",
  date_add: ".addDays(1)", date_sub: ".addDays(-1)", datediff: "start.daysUntil(end)", date_format: '.format("yyyy-MM-dd")',
  strftime: '.format("yyyy-MM-dd")', date_trunc: '.trunc("month")', dayofweek: ".weekday()", weekofyear: ".week()", dayofyear: ".dayOfYear()",
  signum: ".sign()", negative: ".neg()", log: ".ln()", plus: ".add(other)", minus: ".sub(other)", multiply: ".mul(other)", divide: ".div(other)",
  equals: ".eq(other)", neq: ".ne(other)", gte: ".ge(other)", lte: ".le(other)", asc_nulls_first: '.asc({ nullsFirst: true })',
  desc_nulls_first: '.desc({ nullsFirst: true })', asc_nulls_last: ".asc()", desc_nulls_last: ".desc()",
}
Object.setPrototypeOf(Expression.prototype, explainMissing(Object.prototype, (_, name) => {
  if (Object.hasOwn(foreign, name)) refuse(`${name}() is ${foreign[name]} here.`)
  const found = closest(name, methodNames)
  refuse(`A column has no ${name}(). ${found === null ? "The functions are in the README." : `Did you mean ${found}()?`}`)
}))

// ---- Functions that aren't methods -------------------------------------------------------------------------------------

/** How many rows. */
export const count = ((column?: unknown) => column === undefined ? make("count_rows", [])
  : refuse("count() counts rows. Write column.count() for how many are not empty.")) as unknown as () => Total<"int">

/** when(a, 1).when(b, 2).otherwise(3). Without otherwise() the rest is empty. */
export const when = ((condition: unknown, value: unknown) => value === null
  ? refuse("when() needs a value that isn't empty in at least one case. Write when(condition, value).")
  : make("when", [condition, value])) as unknown as WhenFunction

/** A value where a column goes: `value(1).sub(Order.discount)`. It takes the type of the column it meets. */
export const value = ((plain: unknown) => asValue(plain, null)) as unknown as <const V extends ValueLiteral>(value: V) => Column<KindOfValue<V>>

type TextPart = string | Typed<"text" | null>
type NullIn<T extends readonly unknown[]> = null extends { [I in keyof T]: T[I] extends Typed<infer K> ? K : never }[number] ? null : never
/** Texts one after another. */
export const concat = ((...parts: unknown[]) => parts.length === 0 ? refuse('concat() needs a text. Write concat(column, ", ", other).')
  : make("concat", parts)) as unknown as <const T extends readonly TextPart[]>(...parts: T) => Column<"text" | NullIn<T>>

const several = (fn: string): Extreme => ((...given: unknown[]) => given.length < 2
  ? refuse(`${fn}() compares two values or more. Write ${fn}(column, other).`) : make(fn, given)) as unknown as Extreme
/** The largest of several values of a row. */
export const greatest = several("greatest")
/** The smallest of several values of a row. */
export const least = several("least")

const place = (fn: string): () => Ordered<"int"> => (() => make(fn, [])) as unknown as () => Ordered<"int">
/** 1, 2, 3 in the order of over(). */
export const rowNumber = place("row_number")
/** The place in the order of over(). Equal rows share it, and the next place is left out: 1, 1, 3. */
export const rank = place("rank")
/** The place in the order of over(). Equal rows share it, and no place is left out: 1, 1, 2. */
export const denseRank = place("dense_rank")
/** Which of n groups of the same size, in the order of over(). buckets(4) gives quarters. */
export const buckets = ((groups: unknown) => make("buckets", [], [wholeOption(groups, "buckets", 1)])) as unknown as (groups: number) => Ordered<"int">

// ---- From a calculation to the wire --------------------------------------------------------------------------------------

export interface Bound {
  readonly wire: readonly unknown[]
  readonly type: Type
  readonly why: Why
}

/**
 * The expression as the server reads it, with its type in this step and why it can be empty. The step can know more than
 * the expression: a join makes columns empty, and an answer without groups can have no rows.
 */
export function bind(value: Expression, step: Step, grouped = true): Bound {
  const { node } = value
  switch (node.is) {
    case "name": return column(step, step.find(node.owner, node.name))
    case "here":
      if (node.step !== step) refuse(`${quoted(node.name)} is of another step. Take it from the argument of this one: s => s.${node.name}.`)
      return column(step, node.index)
    case "value": return { wire: node.wire, type: value.type, why: null }
    case "optional": return bind(node.of, step, grouped)
    case "over": {
      const { wire, type, why } = bind(node.of, step)
      const { per, order, last } = node.window
      const options: Record<string, unknown> = {}
      if (per.length > 0) options.per = per.map(key => bind(key, step).wire)
      if (order.length > 0) options.order = order.map(key => orderWire(key, step))
      if (last !== null) options.last = last
      return { wire: ["over", wire, options], type, why }
    }
    case "call": {
      const { fn, args, plain } = node
      const spec = functions[fn]
      const wire: unknown[] = [fn], types: Type[] = [], reasons: Why[] = []
      for (const arg of args) {
        const bound = bind(arg, step, grouped)
        wire.push(bound.wire)
        types.push(bound.type)
        reasons.push(bound.why)
      }
      wire.push(...plain)
      let { options } = node
      let why = whyOf(spec, types, reasons, plain, options)
      if (options !== null) {
        if (options.default !== undefined) options = { ...options, default: bind(options.default as Expression, step).wire }
        wire.push(options)
      }
      if (why === null && !grouped && spec.total === "total" && spec.empty !== "never") why = " when there are no rows"
      return { wire, type: withEmpty(resultOf(spec, fn, types, plain, node.options), why !== null), why }
    }
    default: return refuse("This is a type without a name. Give it one in model() or shape().")
  }
}

function column(step: Step, index: number): Bound {
  const { type, why } = step.columns[index]
  return { wire: ["col", index], type, why }
}

export function orderWire(key: SortKey, step: Step): readonly unknown[] {
  const wire = [key.order, bind(key.by, step).wire]
  return key.nullsFirst ? [...wire, "first"] : wire
}

const oltpFunctions = new Set(["eq", "ne", "lt", "le", "gt", "ge", "between", "is_in", "is_null", "and", "or", "not"])
/** The first function in a condition that an OLTP table doesn't have, or null. */
export function beyondOltp(value: Expression): string | null {
  const { node } = value
  if (node.is === "optional") return beyondOltp(node.of)
  if (node.is !== "call") return null
  if (!oltpFunctions.has(node.fn)) return called(node.fn)
  for (const arg of node.args) {
    const found = beyondOltp(arg)
    if (found !== null) return found
  }
  return null
}
/** A column as it is, without a calculation. */
export const isPlainColumn = (value: Expression): boolean =>
  value.node.is === "name" || value.node.is === "here" || (value.node.is === "optional" && isPlainColumn(value.node.of))

// ---- Models ----------------------------------------------------------------------------------------------------------------

const owners = new WeakMap<object, Owner>()

export function ownerOf(model: unknown): Owner | undefined {
  return typeof model === "object" && model !== null ? owners.get(model) : undefined
}

/** The object with a column for each name, which says so when a name isn't there. */
export function modelObject(owner: Owner): Record<string, Expression> {
  const model = Object.create(explainMissing(null, (_, name) => {
    refuse(`${owner.label} has no column ${quoted(name)}. ${suggest(name, owner.columns.map(([each]) => each))}`)
  })) as Record<string, Expression>
  for (const [name, type] of owner.columns) {
    model[name] = new Expression({ is: "name", owner, name }, type, hasRow)
  }
  owners.set(model, owner)
  return Object.freeze(model)
}

export function hereColumn(step: Step, index: number, name: string, type: Type): Expression {
  return new Expression({ is: "here", step, index, name }, type, hasRow)
}

/** A column maker's result, before a model gives it a name. */
export function declared<K extends Kind>(type: Type, wrong: string | null = null): Column<K> {
  return new Expression({ is: "declared", wrong }, type, 0) as unknown as Column<K>
}
/** What a maker such as `text().optional()` declares, or null when it is a column or a calculation. */
export function declaration(value: unknown): { readonly type: Type; readonly wrong: string | null } | null {
  if (!(value instanceof Expression)) return null
  const node = value.node.is === "optional" ? value.node.of.node : value.node
  return node.is === "declared" ? { type: value.type, wrong: node.wrong } : null
}
/** The type that a maker declares for this column, or null when it is a column or a calculation. */
export function declaredType(value: unknown, name: string): Type | null {
  const found = declaration(value)
  if (found === null) return null
  return found.wrong === null ? found.type : refuse(`The type of ${quoted(name)} isn't possible. ${found.wrong}`)
}

export function shapeEntries(shape: unknown, step: string, example: string): [string, unknown][] {
  if (typeof shape !== "object" || shape === null || Array.isArray(shape) || shape instanceof Expression) {
    const name = shape instanceof Expression && (shape.node.is === "name" || shape.node.is === "here") ? shape.node.name : null
    return refuse(`${step} takes an object with a name for each column. Write ${name === null ? example : example.replace(/\{.*\}/, `{ ${name}: column }`)}.`)
  }
  const entries = Object.entries(shape)
  if (entries.length === 0) refuse(`${step} needs at least one column. Write ${example}.`)
  return entries
}

