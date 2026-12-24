/** Models: the tables and the answers a program works with. */
import type { Column, Columns, Flat, KindOf, Shape, Typed } from "./column.js"
import {
  Expression, declaration, declared, declaredType, modelObject, ownerOf, shapeEntries, wrongDigits,
} from "./expression.js"
import { checkName, decimalType, inWords, scalar, type Kind, type ListKind } from "./kinds.js"
import { quoted, refuse, suggest } from "./mistakes.js"

declare const key: unique symbol
/** The column that tells the rows of a table apart. */
export type Key<K extends Kind | null> = Column<K> & { readonly [key]: true }
export type Model<S extends Shape, P> = Flat<{ readonly [N in keyof S]: N extends P ? Key<KindOf<S[N]>> : Column<KindOf<S[N]>> }>
type KeyName<S> = { [P in keyof S]: KindOf<S[P]> extends "text" | "int" ? P : never }[keyof S] & string
/** The type of the key of a model. */
export type KeyOf<S> = { [P in keyof S]: S[P] extends { readonly [key]: true } ? KindOf<S[P]> : never }[keyof S]

export function text(): Column<"text"> { return declared(scalar("text")) }
/** A whole number of 64 bits, as a bigint. The smaller ones are a number. */
export function int(): Column<"int">
export function int(bits: 64): Column<"int">
export function int(bits: 32): Column<"int32">
export function int(bits: 16): Column<"int16">
export function int(bits: 8): Column<"int8">
export function int(bits: 64 | 32 | 16 | 8 = 64): never {
  const wrong = [64, 32, 16, 8].includes(bits) ? null : `int() has 64, 32, 16 or 8 bits, not ${String(bits)}. Write int().`
  return declared(scalar(bits === 64 || wrong !== null ? "int" : `int${bits}`), wrong) as never
}
export function float(): Column<"float">
export function float(bits: 64): Column<"float">
export function float(bits: 32): Column<"float32">
export function float(bits: 64 | 32 = 64): never {
  const wrong = bits === 64 || bits === 32 ? null : `float() has 64 or 32 bits, not ${String(bits)}. Write float().`
  return declared(scalar(bits === 32 ? "float32" : "float"), wrong) as never
}
/** An exact number: `decimal(12, 2)` has 12 digits, 2 of them after the point. Without them it has 18 and 4. */
export function decimal(digits = 18, scale = 4): Column<"decimal"> {
  return declared(decimalType(digits, scale), wrongDigits(digits, scale, "decimal"))
}
export function bool(): Column<"bool"> { return declared(scalar("bool")) }
export function date(): Column<"date"> { return declared(scalar("date")) }
/** A moment, to the microsecond, in UTC. */
export function timestamp(): Column<"timestamp"> { return declared(scalar("timestamp")) }
export function bytes(): Column<"bytes"> { return declared(scalar("bytes")) }
export function list<K extends Kind | null>(item: Typed<K>): Column<{ readonly list: K }> {
  const { type, wrong } = declaration(item) ?? { type: scalar("text"), wrong: "list() needs the type of its items. Write list(text())." }
  return declared<ListKind>({ name: "list", item: type, empty: false }, wrong) as unknown as Column<{ readonly list: K }>
}
export function record<S extends Shape>(fields: S): Column<{ readonly record: { readonly [P in keyof S]: KindOf<S[P]> } }> {
  let mistake: string | null = null
  const entries = Object.entries(fields).map(([name, field]) => {
    const { type, wrong } = declaration(field)
      ?? { type: scalar("text"), wrong: `The field ${quoted(name)} of record() needs a type. Write ${name}: text().` }
    mistake ??= wrong
    return [checkName(name, "a field"), type] as const
  })
  if (entries.length === 0) mistake = "record() needs at least one field, such as record({ street: text() })."
  return declared({ name: "record", fields: entries, empty: false }, mistake) as never
}

/** A table of the database: its name, its columns, and the one that tells its rows apart. */
export function model<S extends Shape, P extends KeyName<S> = never>(
  table: string, columns: S, options: { key?: P } = {},
): Model<S, P> {
  checkName(table, "a table")
  const entries = shapeEntries(columns, "model()", `model("${table}", { id: text() })`).map(([name, column]) => {
    const type = declaredType(column, name)
    if (type === null) return refuse(`${quoted(name)} needs a type. Write ${name}: text(), or shape() for a calculation.`)
    return [checkName(name, "a column"), type] as const
  })
  const keyName = options.key ?? null
  if (keyName !== null) {
    const found = entries.find(([name]) => name === keyName)
    if (found === undefined) return refuse(`${table} has no column ${quoted(keyName)} to be its key. ${suggest(keyName, entries.map(([name]) => name))}`)
    if (found[1].empty || !["text", "int"].includes(found[1].name)) {
      refuse(`The key ${quoted(keyName)} is ${inWords(found[1])}${found[1].empty ? " that can be empty" : ""}. Write ${keyName}: text() or ${keyName}: int().`)
    }
  }
  return modelObject({ label: table, table, key: keyName, columns: entries, definitions: null }) as unknown as Model<S, P>
}

/**
 * What one row of an answer has, for select(). Each column is its calculation, and afterwards
 * `Sales.revenue` is that column of the answer. For files, the columns are types, as in a model.
 */
export function shape<S extends Shape>(columns: S): Columns<S> {
  const definitions = new Map<string, Expression>()
  const entries = shapeEntries(columns, "shape()", "shape({ total: column.sum() })").map(([name, column]) => {
    if (!(column instanceof Expression)) return refuse(`shape() takes columns, not ${typeof column === "string" ? "text" : typeof column}. Write ${name}: column.sum().`)
    definitions.set(checkName(name, "a column"), column)
    return [name, declaredType(column, name) ?? column.type] as const
  })
  return modelObject({ label: "The shape", table: null, key: null, columns: entries, definitions }) as unknown as Columns<S>
}

/** The same table a second time, to join it with itself. */
export function alias<S extends Shape>(original: S): S {
  const owner = ownerOf(original)
  if (owner === undefined) return refuse("alias() takes a model. Write alias(orders).")
  return modelObject({ ...owner }) as unknown as S
}
