/** The types a column can have: what the editor sees, how they are written on the wire, and their values. */
import { ProtocolError } from "./errors.js"
import { quoted, refuse } from "./mistakes.js"
import { floatToken } from "./transport.js"

export type SmallInt = "int32" | "int16" | "int8"
export type Numeric = "int" | SmallInt | "float" | "float32" | "decimal"
export type Moment = "date" | "timestamp"
/** What a column holds. A column that can be empty also has null: `Column<"text" | null>`. */
export type Kind = "text" | Numeric | "bool" | Moment | "bytes" | ListKind | RecordKind
export interface ListKind { readonly list: Kind | null }
export interface RecordKind { readonly record: { readonly [field: string]: Kind | null } }

interface Values {
  text: string
  int: bigint; int32: number; int16: number; int8: number
  float: number; float32: number; decimal: string
  bool: boolean; date: string; timestamp: string; bytes: Uint8Array
}
interface Literals {
  text: string
  int: bigint | number; int32: bigint | number; int16: bigint | number; int8: bigint | number
  float: number | bigint; float32: number | bigint; decimal: string | number | bigint
  bool: boolean; date: string | Date; timestamp: string | Date; bytes: Uint8Array
}

/** The value of a column in a result. Decimals, dates and timestamps are text, because JavaScript can't hold them exactly. */
export type ValueOf<K> = K extends null ? null
  : K extends keyof Values ? Values[K]
  : K extends { readonly list: infer I } ? ValueOf<I>[]
  : K extends { readonly record: infer R } ? { -readonly [F in keyof R]: ValueOf<R[F]> }
  : never
/** Any value a column can have in a result. */
export type Value = string | number | bigint | boolean | Uint8Array | null | Value[] | { [field: string]: Value }
/** A value on its own, as in `value(1)` and `when(condition, "big")`. */
export type ValueLiteral = string | number | bigint | boolean | Date | Uint8Array
/** What can be compared with a column or combined with it. */
export type LiteralOf<K> = K extends keyof Literals ? Literals[K] : never
/** What can be inserted into a column. */
export type InputOf<K> = K extends null ? null
  : K extends keyof Literals ? Literals[K]
  : K extends { readonly list: infer I } ? readonly InputOf<I>[]
  : K extends { readonly record: infer R } ? RecordInput<R>
  : never
type RecordInput<R> = { readonly [F in keyof R as null extends R[F] ? never : F]: InputOf<R[F]> }
  & { readonly [F in keyof R as null extends R[F] ? F : never]?: InputOf<R[F]> }

export type ScalarName = Extract<Kind, string>

/** A type while the program runs. A decimal always has its digits and its scale. */
export interface Type {
  readonly name: ScalarName | "list" | "record"
  /** Whether a value can be missing. */
  readonly empty: boolean
  readonly digits?: number
  readonly scale?: number
  readonly item?: Type
  readonly fields?: readonly (readonly [string, Type])[]
}

const scalarNames: ReadonlySet<string> = new Set<ScalarName>([
  "text", "int", "int32", "int16", "int8", "float", "float32", "decimal", "bool", "date", "timestamp", "bytes",
])
const integerBits = new Map<string, bigint>([["int", 63n], ["int32", 31n], ["int16", 15n], ["int8", 7n]])
const identifier = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/
const day = /^(\d{4})-(\d{2})-(\d{2})$/
const moment = /^(\d{4}-\d{2}-\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?(Z|[+-]\d{2}:\d{2})?)?$/
const decimalText = /^([+-]?)(\d+)(?:\.(\d*))?$/

export const isInteger = (type: Type): boolean => integerBits.has(type.name)
export const isFloat = (type: Type): boolean => type.name === "float" || type.name === "float32"
export const isNumeric = (type: Type): boolean => isInteger(type) || isFloat(type) || type.name === "decimal"

const plain = new Map<string, readonly [Type, Type]>(
  [...scalarNames].map(name => [name, [
    Object.freeze({ name: name as ScalarName, empty: false }), Object.freeze({ name: name as ScalarName, empty: true }),
  ]]),
)

/** A type without digits, items or fields. They are shared, so building a query makes none. */
export function scalar(name: ScalarName, empty = false): Type {
  return plain.get(name)![empty ? 1 : 0]
}

export function withEmpty(type: Type, empty: boolean): Type {
  if (type.empty === empty) return type
  return type.digits === undefined && type.item === undefined && type.fields === undefined
    ? scalar(type.name as ScalarName, empty) : { ...type, empty }
}

/** The type as the server writes it, such as `decimal(12,2)?`. */
export function typeText(type: Type): string {
  let text: string = type.name
  if (type.digits !== undefined) text += `(${type.digits},${type.scale})`
  else if (type.item !== undefined) text += `(${typeText(type.item)})`
  else if (type.fields !== undefined) text += `{${type.fields.map(([name, field]) => `${name}: ${typeText(field)}`).join(", ")}}`
  return type.empty ? text + "?" : text
}

/** Read a type the server wrote. */
export function parseType(text: unknown): Type {
  if (typeof text !== "string") throw new ProtocolError("Expected the type of a column")
  let position = 0
  const fail = (): never => { throw new ProtocolError(`Unknown column type ${quoted(text)}`) }
  const token = (pattern: RegExp): string => {
    pattern.lastIndex = position
    const found = pattern.exec(text)?.[0] ?? fail()
    position += found.length
    return found
  }
  const read = (depth: number): Type => {
    if (depth > 32) fail()
    const name = token(/ *[a-z][a-z0-9]*/y).trim()
    let type: Type
    if (name === "list") {
      token(/ *\(/y)
      type = { name, item: read(depth + 1), empty: false }
      token(/ *\)/y)
    } else if (name === "record") {
      const fields: [string, Type][] = []
      token(/ *\{/y)
      do {
        const field = token(/ *[A-Za-z_][A-Za-z0-9_]{0,63}/y).trim()
        token(/ *:/y)
        fields.push([field, read(depth + 1)])
      } while (token(/ *[,}]/y).trim() === ",")
      type = { name, fields, empty: false }
    } else if (!scalarNames.has(name)) {
      return fail()
    } else if (name === "decimal" && text[position] === "(") {
      const [digits, scale] = token(/\(\d{1,2}, *\d{1,2}\)/y).slice(1, -1).split(",").map(Number)
      if (digits < 1 || digits > maxDigits || scale > digits) fail()
      type = { name, digits, scale, empty: false }
    } else if (name === "decimal") {
      return fail()
    } else {
      type = scalar(name as ScalarName)
    }
    if (text[position] !== "?") return type
    position++
    return withEmpty(type, true)
  }
  const type = read(0)
  return position === text.length ? type : fail()
}

/** Whether two types are the same, apart from being empty. */
export function sameType(left: Type, right: Type): boolean {
  return typeText(withEmpty(left, false)) === typeText(withEmpty(right, false))
}

export type Family = "text" | "int" | "float" | "decimal" | "bool" | "date" | "timestamp" | "bytes" | "list" | "record"
/** The type without its size. */
export function familyOf(type: Type): Family {
  return isInteger(type) ? "int" : isFloat(type) ? "float" : type.name as Family
}
const words: Record<Family, string> = {
  text: "text", int: "an int", float: "a float", decimal: "a decimal", bool: "a bool", date: "a date", timestamp: "a timestamp",
  bytes: "bytes", list: "a list", record: "a record",
}
export const inWords = (type: Type): string => words[familyOf(type)]

const maxDigits = 38
const integerSizes: readonly ScalarName[] = ["int8", "int16", "int32", "int"]
const integerDigits: Record<string, number> = { int: 20, int32: 10, int16: 5, int8: 3 }

export function decimalType(digits: number, scale: number): Type {
  return { name: "decimal", digits, scale, empty: false }
}
/** The decimal of a calculation. Past 38 digits the scale gives way first, down to 6. */
function fitted(digits: number, scale: number): Type {
  return digits <= maxDigits ? decimalType(digits, scale)
    : decimalType(maxDigits, Math.max(maxDigits - (digits - scale), Math.min(scale, 6)))
}
const digitsOf = (type: Type): readonly [whole: number, scale: number] =>
  type.name === "decimal" ? [type.digits! - type.scale!, type.scale!] : [integerDigits[type.name], 0]
const largerInteger = (left: Type, right: Type): Type =>
  scalar(integerSizes[Math.max(integerSizes.indexOf(left.name as ScalarName), integerSizes.indexOf(right.name as ScalarName))])
const float = scalar("float")

/** The decimal that holds several. Past 38 digits the ones before the point stay. */
function bounded(whole: number, scale: number): Type {
  const kept = Math.min(scale, maxDigits - whole)
  return decimalType(whole + kept, kept)
}

/** Two types of one shape, where an item can be empty if it can in one of them, or null. */
function eitherEmpty(left: Type, right: Type): Type | null {
  const empty = left.empty || right.empty
  if (left.item !== undefined && right.item !== undefined) {
    const item = eitherEmpty(left.item, right.item)
    return item === null ? null : { name: "list", item, empty }
  }
  if (left.fields === undefined || right.fields === undefined) return sameType(left, right) ? withEmpty(left, empty) : null
  if (left.fields.length !== right.fields.length) return null
  const fields: [string, Type][] = []
  for (const [index, [name, field]] of left.fields.entries()) {
    const other = right.fields[index]
    const wide = name === other[0] ? eitherEmpty(field, other[1]) : null
    if (wide === null) return null
    fields.push([name, wide])
  }
  return { name: "record", fields, empty }
}

/** The type that holds both, or null. Integers mix with decimals and floats, and those two don't mix. */
export function widest(left: Type, right: Type): Type | null {
  if (isNumeric(left) && isNumeric(right)) {
    if (isInteger(left) && isInteger(right)) return largerInteger(left, right)
    if (isFloat(left) || isFloat(right)) {
      return left.name === "decimal" || right.name === "decimal" ? null : left.name === right.name ? withEmpty(left, false) : float
    }
    const [wholeLeft, scaleLeft] = digitsOf(left), [wholeRight, scaleRight] = digitsOf(right)
    return bounded(Math.max(wholeLeft, wholeRight), Math.max(scaleLeft, scaleRight))
  }
  return eitherEmpty(withEmpty(left, false), withEmpty(right, false))
}

/** What round() gives. A decimal keeps those digits after the point, and rounding up can add one before it. */
export function roundedType(type: Type, places: number): Type {
  if (type.name !== "decimal") return withEmpty(type, false)
  const whole = type.digits! - type.scale! + 1
  if (places < 0) return decimalType(Math.min(Math.max(whole, 1 - places), maxDigits), 0)
  const scale = Math.min(places, type.scale!)
  return decimalType(Math.min(whole + scale, maxDigits), scale)
}

/** The type of a calculation with two numbers that can mix. The rules for decimals are PySpark's. */
export function arithmetic(fn: string, left: Type, right: Type): Type {
  if (isInteger(left) && isInteger(right)) return fn === "div" ? float : largerInteger(left, right)
  if (isFloat(left) || isFloat(right)) return left.name === right.name ? withEmpty(left, false) : float
  const [wholeLeft, scaleLeft] = digitsOf(left), [wholeRight, scaleRight] = digitsOf(right)
  const scale = Math.max(scaleLeft, scaleRight)
  switch (fn) {
    case "mul": return fitted(wholeLeft + scaleLeft + wholeRight + scaleRight + 1, scaleLeft + scaleRight)
    case "div": {
      const divided = Math.max(6, scaleLeft + wholeRight + scaleRight + 1)
      return fitted(wholeLeft + scaleRight + divided, divided)
    }
    case "mod": return fitted(Math.min(wholeLeft, wholeRight) + scale, scale)
    default: return fitted(Math.max(wholeLeft, wholeRight) + scale + 1, scale)
  }
}
export function sumType(type: Type): Type {
  return type.name === "decimal" ? decimalType(maxDigits, type.scale!) : isInteger(type) ? scalar("int") : float
}
export function averageType(type: Type): Type {
  return type.name === "decimal" ? decimalType(Math.min(type.digits! + 4, maxDigits), Math.min(type.scale! + 4, maxDigits)) : float
}

export function checkName(name: unknown, what: string): string {
  if (typeof name === "string" && identifier.test(name) && name !== "__proto__") return name
  return refuse(`${quoted(name)} can't be the name of ${what}. Use letters, digits and _, starting with a letter, up to 64.`)
}

/** A value as a message shows it. The same in every language. */
export function shown(value: unknown): string {
  if (typeof value === "string") return quoted(value.length > 60 ? value.slice(0, 57) + "..." : value)
  if (value instanceof Date) return Number.isNaN(value.getTime()) ? "an invalid Date" : value.toISOString()
  if (value instanceof RegExp) return String(value)
  if (value instanceof Uint8Array) return "bytes"
  if (typeof value === "function") return "a function"
  if (typeof value === "object" && value !== null) return Array.isArray(value) ? "a list" : "an object"
  return String(value)
}

function realDay(text: string): boolean {
  const parts = day.exec(text)
  if (parts === null) return false
  const [, year, month, date] = parts.map(Number)
  const lengths = [31, year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0) ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
  return year > 0 && month >= 1 && month <= 12 && date >= 1 && date <= lengths[month - 1]
}

function dayText(value: unknown): string | null {
  if (value instanceof Date) {
    const milliseconds = value.getTime()
    return Number.isNaN(milliseconds) || milliseconds % 86_400_000 !== 0 ? null : value.toISOString().slice(0, 10)
  }
  return typeof value === "string" && realDay(value) ? value : null
}

function momentText(value: unknown): string | null {
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) || !/^\d{4}-/.test(value.toISOString()) ? null : value.toISOString().slice(0, -1) + "000Z"
  }
  const parts = typeof value === "string" ? moment.exec(value) : null
  if (parts === null || !realDay(parts[1])) return null
  const [, date, hour = "00", minute = "00", second = "00", fraction = "", zone = "Z"] = parts
  if (Number(hour) > 23 || Number(minute) > 59 || Number(second) > 59) return null
  if (zone === "Z") return `${date}T${hour}:${minute}:${second}.${fraction.padEnd(6, "0")}Z`
  const at = new Date(`${date}T${hour}:${minute}:${second}${zone}`)
  return Number.isNaN(at.getTime()) || !/^\d{4}-/.test(at.toISOString()) ? null
    : `${at.toISOString().slice(0, 19)}.${fraction.padEnd(6, "0")}Z`
}

/** An exact decimal as plain digits, or null. A number means the digits JavaScript prints for it. */
function decimalDigits(value: unknown): string | null {
  if (typeof value === "bigint") return `${value}`
  let text = value
  if (typeof value === "number") {
    if (!Number.isFinite(value)) return null
    text = Object.is(value, -0) ? "0" : String(value)
    const scientific = /^(-?)(\d)(?:\.(\d+))?e([+-]\d+)$/.exec(text as string)
    if (scientific !== null) {
      const [, sign, whole, fraction = "", power] = scientific
      const exponent = Number(power)
      text = exponent < 0
        ? `${sign}0.${"0".repeat(-exponent - 1)}${whole}${fraction}`
        : `${sign}${whole}${fraction.padEnd(exponent, "0")}`
    }
  }
  const parts = typeof text === "string" ? decimalText.exec(text) : null
  if (parts === null) return null
  const [, sign, whole, fraction = ""] = parts
  const digits = whole.replace(/^0+(?=\d)/, "")
  return `${sign === "-" ? "-" : ""}${digits}${fraction === "" ? "" : "." + fraction}`
}

/** Whether a decimal fits its digits and scale without losing any. */
function fits(text: string, digits: number, scale: number): boolean {
  const [whole, fraction = ""] = text.replace("-", "").split(".")
  return fraction.replace(/0+$/, "").length <= scale && whole.replace(/^0+/, "").length <= digits - scale
}

const examples: Record<Type["name"], string> = {
  text: '"ES"', int: "24", int32: "24", int16: "24", int8: "24", float: "0.5", float32: "0.5", decimal: '"10.00"',
  bool: "true", date: '"2026-12-22"', timestamp: '"2026-12-22T10:00:00Z"', bytes: "new Uint8Array([1, 2])",
  list: "[…]", record: "{…}",
}

/** What to write for a value of this type. */
export function example(type: Type): string {
  return examples[type.name]
}

/**
 * The value as the wire has it, or undefined when it isn't one of this type.
 * Integers stay bigint, so the JSON has every digit. A float is written as one: -0 keeps its sign, and a
 * large whole number isn't taken for an integer.
 */
export function encodeValue(value: unknown, type: Type): unknown {
  const bits = integerBits.get(type.name)
  if (bits !== undefined) {
    if (typeof value !== "bigint" && !Number.isSafeInteger(value)) return undefined
    const whole = BigInt(value as bigint | number)
    return whole >= -(1n << bits) && whole < 1n << bits ? whole : undefined
  }
  switch (type.name) {
    case "text": return typeof value === "string" && value.isWellFormed() ? value : undefined
    case "bool": return typeof value === "boolean" ? value : undefined
    case "float": case "float32":
      return typeof value === "bigint" ? floatToken(Number(value)) : typeof value !== "number" ? undefined : Number.isFinite(value) ? floatToken(value) : String(value)
    case "decimal": {
      const text = decimalDigits(value)
      return text === null || (type.digits !== undefined && !fits(text, type.digits, type.scale!)) ? undefined : text
    }
    case "date": return dayText(value) ?? undefined
    case "timestamp": return momentText(value) ?? undefined
    case "bytes":
      return value instanceof Uint8Array
        ? Buffer.from(value.buffer, value.byteOffset, value.byteLength).toString("base64") : undefined
    case "list": {
      if (!Array.isArray(value)) return undefined
      const items = value.map(item => encodeOptional(item, type.item!))
      return items.includes(undefined) ? undefined : items
    }
    default: {
      if (!isRecord(value)) return undefined
      const record = value
      if (Object.keys(record).some(name => !type.fields!.some(([field]) => field === name))) return undefined
      const fields = type.fields!.map(([name, field]) => [name, encodeOptional(record[name], field)] as const)
      return fields.some(([, field]) => field === undefined) ? undefined : Object.fromEntries(fields)
    }
  }
}

/** Whether a value has fields. A Map, a Set, a Date or a RegExp is an object too, and holds nothing in fields. */
export function isRecord(value: unknown): value is Record<string, unknown> {
  return Object.prototype.toString.call(value) === "[object Object]"
}

/** The first field that a record inside a value has and its type doesn't: where it is, its name and the known ones. */
export function oddField(name: string, value: unknown, type: Type): [where: string, field: string, known: string[]] | null {
  if (type.item !== undefined && Array.isArray(value)) {
    for (const item of value) {
      const found = oddField(`an item of ${name}`, item, type.item)
      if (found !== null) return found
    }
  } else if (type.fields !== undefined && isRecord(value)) {
    const known = type.fields.map(([field]) => field)
    const odd = Object.keys(value).find(field => !known.includes(field))
    if (odd !== undefined) return [name, odd, known]
    for (const [field, inner] of type.fields) {
      const found = oddField(`${name}.${field}`, value[field], inner)
      if (found !== null) return found
    }
  }
  return null
}

export function encodeOptional(value: unknown, type: Type): unknown {
  return value === null || value === undefined ? (type.empty ? null : undefined) : encodeValue(value, type)
}

export interface Literal { readonly wire: readonly unknown[]; readonly type: Type }
const text = scalar("text"), int = scalar("int"), bool = scalar("bool"), date = scalar("date"), timestamp = scalar("timestamp")
const bytes = scalar("bytes")

function decimalLiteral(digits: string): Literal {
  const [whole, fraction = ""] = digits.replace("-", "").split(".")
  const count = whole.replace(/^0+/, "").length + fraction.length
  if (count > maxDigits) refuse(`${digits} has ${count} digits, and a decimal holds ${maxDigits}. Write a shorter number.`)
  return { wire: ["decimal", digits], type: decimalType(Math.max(count, 1), fraction.length) }
}

/**
 * A value of the program as the wire has it, in the type of the column it meets. Null when they don't go together.
 * Next to a number, a text such as "1.21" is a decimal, because JavaScript has no other way to write one exactly.
 */
export function literal(value: unknown, near: Type | null): Literal | null {
  const wanted = near === null ? null : familyOf(near)
  switch (typeof value) {
    case "boolean": return wanted === null || wanted === "bool" ? { wire: ["bool", value], type: bool } : null
    case "bigint": case "number": {
      if (wanted === "decimal") {
        const digits = decimalDigits(value)
        return digits === null ? refuse(`A decimal column can't hold ${value}. Write a number.`) : decimalLiteral(digits)
      }
      if (wanted !== null && wanted !== "int" && wanted !== "float") return null
      if (wanted !== "float" && (typeof value === "bigint" || Number.isInteger(value))) {
        if (typeof value === "number" && !Number.isSafeInteger(value)) {
          return refuse(`${value} is too large for a number of JavaScript, which has already changed its digits. Write 9007199254740993n, with the n.`)
        }
        const whole = BigInt(value)
        if (whole < -(1n << 63n) || whole >= 1n << 63n) refuse(`${whole} doesn't fit in an int of 64 bits. Use a decimal column.`)
        // A number too large for a small int keeps 64 bits here. Whoever asks decides if that is a mistake.
        const bits = near === null ? undefined : integerBits.get(near.name)
        const small = bits !== undefined && whole >= -(1n << bits) && whole < 1n << bits
        return { wire: ["int", String(whole)], type: small ? withEmpty(near!, false) : int }
      }
      const number = Number(value)
      return { wire: ["float", Number.isFinite(number) ? number : String(number)], type: wanted === "float" ? withEmpty(near!, false) : float }
    }
    case "string": {
      if (wanted === null || wanted === "text") {
        return value.isWellFormed() ? { wire: ["text", value], type: text } : refuse("This text has half a character in it, which can't be sent. Clean it first with value.toWellFormed().")
      }
      const found = wanted === "decimal" || wanted === "int" ? decimalDigits(value)
        : wanted === "date" ? dayText(value) : wanted === "timestamp" ? momentText(value) : null
      return found === null ? null : wanted === "date" ? { wire: ["date", found], type: date }
        : wanted === "timestamp" ? { wire: ["timestamp", found], type: timestamp } : decimalLiteral(found)
    }
    case "object": {
      if (value instanceof Date) {
        const found = wanted === "date" ? dayText(value) : wanted === null || wanted === "timestamp" ? momentText(value) : null
        return found === null ? null : { wire: [wanted === "date" ? "date" : "timestamp", found], type: wanted === "date" ? date : timestamp }
      }
      if (value instanceof Uint8Array) {
        return wanted === null || wanted === "bytes" ? { wire: ["bytes", encodeValue(value, bytes)], type: bytes } : null
      }
    }
  }
  return refuse(`${shown(value)} is not a value a column can have. Use a text, a number, a bigint, a boolean, a Date or a Uint8Array.`)
}
