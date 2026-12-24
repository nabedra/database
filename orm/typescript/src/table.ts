/** A table of the database: a query over all its rows, and the ways to change them. */
import type { Flat, KindOf, NewRow, RowOf, Shape, Typed } from "./column.js"
import { LimitExceededError, ProtocolError, ValidationError } from "./errors.js"
import { Expression, type Owner } from "./expression.js"
import { checkName, encodeOptional, encodeValue, example, inWords, isInteger, isRecord, oddField, parseType, shown, typeText, withEmpty, type InputOf, type Kind, type Type } from "./kinds.js"
import { quoted, refuse, suggest } from "./mistakes.js"
import type { KeyOf } from "./model.js"
import { Plan, baseStep, fitted, stepColumn, type Connection, type StepColumn, type TableDescription } from "./plan.js"
import { Query, wholeCount, withTables } from "./query.js"
import { decodeRow } from "./results.js"
import { hasFields, isJsonObject, type JsonObject } from "./transport.js"

const maxRows = 10_000
const tableId = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i

/** The key of a row, or any fitting value when the model names none. */
type KeyValue<S> = [KeyOf<S>] extends [never] ? string | bigint | number : InputOf<KeyOf<S>>
/** The columns to change in a row. */
export type Changes<S> = Flat<{ [P in keyof S]?: InputOf<KindOf<S[P]>> }>

export interface LoadOptions {
  /** Needed when the name of the files doesn't say it. */
  format?: FileFormat
  /** What to do with a row that can't be read: "stop", or "skip" to leave it out. */
  badRows?: "stop" | "skip"
}
/** What load() did: the new files, the rows they had and the bad rows it left out. */
export interface Loaded { files: bigint; rows: bigint; badRows: bigint }
/** What the server says about a table. A table made again with the same name has another ID. */
export interface TableInfo {
  id: string
  name: string
  key: string | null
  /** Each column with its type as the server writes it, such as { price: "decimal(12,2)" }. */
  columns: Record<string, string>
}
export type FileFormat = "parquet" | "csv" | "json"
export type BadRows = "stop" | "skip" | "keep"

/** The table as the server describes it. */
export function readDescription(data: unknown): TableDescription {
  if (!isJsonObject(data)) throw new ProtocolError("Invalid table descriptor")
  const { column_ids: _, ...described } = data
  if (!hasFields(described, "id", "name", "columns", "key", "format")) throw new ProtocolError("Invalid table descriptor fields")
  const { id, name, columns, key } = described
  if (typeof id !== "string" || !tableId.test(id)) throw new ProtocolError("Invalid table UUID")
  if (typeof name !== "string" || (key !== null && typeof key !== "string")) throw new ProtocolError("Invalid table descriptor")
  const read = readColumns(columns)
  if (key !== null && !read.some(column => column.name === key)) throw new ProtocolError("The key of the table is not one of its columns")
  return { id: id.toLowerCase(), name, key, columns: read }
}

/** Read [[name, type], ...] from the server. */
export function readColumns(columns: unknown): StepColumn[] {
  if (!Array.isArray(columns) || columns.length === 0) throw new ProtocolError("Expected the columns of a table")
  const read = columns.map((column: unknown): StepColumn => {
    if (!Array.isArray(column) || column.length !== 2 || typeof column[0] !== "string" || column[0] === "") throw new ProtocolError("Invalid table column")
    return stepColumn(column[0], parseType(column[1]))
  })
  if (new Set(read.map(column => column.name)).size !== read.length) throw new ProtocolError("A table has two columns with one name")
  return read
}

function done(data: unknown): void {
  if (data !== null) throw new ProtocolError("Expected a null result")
}

function changed(data: unknown): boolean {
  if (typeof data !== "boolean") throw new ProtocolError("Expected a boolean result")
  return data
}

/** Refuse a row before it is sent, as the server would. A wrong query is a QueryError. */
function refuseRow(message: string): never {
  return refuse(message, ValidationError)
}

/** The value as the wire has it, or an error that names the column and the row. */
function encoded(name: string, type: Type, value: unknown, row: number | null): unknown {
  const result = encodeOptional(value, type)
  if (result !== undefined) return result
  const where = row === null ? "" : ` in row ${row + 1}`
  if (value === undefined || value === null) {
    return refuseRow(`${quoted(name)} can't be empty${where}. Give it ${inWords(type)}, such as ${example(type)}, or add .optional() to it in the model.`)
  }
  if (type.name === "decimal" && encodeValue(value, { ...type, digits: 1000, scale: 500 }) !== undefined) {
    return refuseRow(`${quoted(name)} is ${typeText(withEmpty(type, false))}, and ${String(value)}${where} doesn't fit. Round it, or give the column more digits before you create the table.`)
  }
  if (isInteger(type) && (typeof value === "bigint" || Number.isSafeInteger(value))) {
    return refuseRow(`${quoted(name)} is an int of ${type.name === "int" ? "64" : type.name.slice(3)} bits, and ${String(value)}${where} doesn't fit.`)
  }
  if (type.name === "text" && typeof value === "string") {
    return refuseRow(`${quoted(name)} has a text with half a character in it${where}, which can't be saved. Clean it first with value.toWellFormed().`)
  }
  const odd = oddField(name, value, type)
  if (odd !== null) return refuseRow(`${quoted(odd[0])} has no field ${quoted(odd[1])}. ${suggest(odd[1], odd[2])}`)
  return refuseRow(`${quoted(name)} is ${inWords(type)}, and row${row === null ? "" : ` ${row + 1}`} has ${shown(value)}. Write ${example(type)}.`)
}

/** A table of the database. It is a query over all its rows, and it can change them. */
export class Table<S extends Shape> extends Query<S> {
  readonly #owner: Owner
  readonly #connection: Connection

  /** @internal */
  constructor(connection: Connection, owner: Owner) {
    super({ connection, plan: new Plan({ table: owner }, []), step: baseStep(owner) })
    this.#owner = owner
    this.#connection = connection
  }

  /** The name of the table. */
  get name(): string { return this.#owner.table! }

  /**
   * What the server says about the table: its ID, its key and the type of each column. A Database asks once and remembers it.
   * A table opened by its name keeps what it was when you opened it. Open it again after addColumn().
   */
  async describe(): Promise<TableInfo> {
    const { id, name, key, columns } = await this.#connection.describe(this.#owner)
    return { id, name, key, columns: Object.fromEntries(columns.map(({ name, type }) => [name, typeText(type)])) }
  }

  /** Add these rows. All of them are saved, or none. */
  async insert(...rows: Flat<NewRow<S>>[]): Promise<void> {
    if (rows.length === 0) refuseRow("insert() needs a row. Write insert({ ... }).")
    if (rows.length === 1 && Array.isArray(rows[0])) refuseRow("insert() takes rows, not a list. Write insertMany(rows).")
    await this.insertMany(rows)
  }

  /** Add up to 10,000 rows in one step, and return how many. All of them are saved, or none. */
  async insertMany(given: Iterable<Flat<NewRow<S>>>): Promise<number> {
    if (typeof (given as Iterable<unknown> | null | undefined)?.[Symbol.iterator] !== "function" || typeof given === "string") {
      refuseRow("insertMany() takes a list of rows. Write insert(row) for one.")
    }
    const rows: Flat<NewRow<S>>[] = []
    for (const row of given) {
      if (rows.length === maxRows) {
        throw new LimitExceededError("insertMany() takes up to 10,000 rows, and each call is saved by itself. Divide them into several calls.")
      }
      rows.push(row)
    }
    if (rows.length === 0) return 0
    const { columns } = this.#owner
    rows.forEach((row, index) => this.#checkNames(row, index))
    const values = columns.map(([name, type]) =>
      rows.map((row, index) => encoded(name, type, (row as Record<string, unknown>)[name], index)))
    await this.#send("table.insert_many", { columns: columns.map(([name]) => name), values }, data => {
      if (data !== BigInt(rows.length)) throw new ProtocolError("Inserted count must match the rows")
    })
    return rows.length
  }

  /** The row with this key, or null. */
  get(key: KeyValue<S>): Promise<Flat<RowOf<S>> | null> {
    const columns = baseStep(this.#owner).columns
    return this.#send("table.get", { key: this.#key(key, "get()") }, data =>
      data === null ? null : decodeRow(data, columns) as Flat<RowOf<S>>)
  }

  /** Change columns of the row with this key. False when there is none. */
  update(key: KeyValue<S>, changes: Changes<S>): Promise<boolean> {
    const id = this.#key(key, "update()")
    this.#checkNames(changes, null)
    const { key: keyName, columns } = this.#owner
    if (Object.hasOwn(changes, keyName!)) refuseRow(`update() can't change the key ${quoted(keyName)}. Delete the row and insert another.`)
    if (Object.keys(changes).length === 0) refuseRow("update() needs a column to change. Write update(id, { price: \"5.00\" }).")
    const given = columns.filter(([name]) => Object.hasOwn(changes, name))
    const values = Object.fromEntries(given.map(([name, type]) =>
      [name, encoded(name, type, (changes as Record<string, unknown>)[name], null)]))
    return this.#send("table.update", { key: id, values }, changed)
  }

  /** Insert the row, or replace the one with the same key. */
  async upsert(row: Flat<NewRow<S>>): Promise<void> {
    this.#key("", null)
    this.#checkNames(row, null)
    const values = Object.fromEntries(this.#owner.columns.map(([name, type]) =>
      [name, encoded(name, type, (row as Record<string, unknown>)[name], null)]))
    await this.#send("table.upsert", { row: values }, done)
  }

  /** Delete the row with this key. False when there is none. */
  delete(key: KeyValue<S>): Promise<boolean> {
    return this.#send("table.delete", { key: this.#key(key, "delete()") }, changed)
  }

  /** Add the rows of files in a bucket. Files that were loaded before are left out. */
  async load(path: string, { format, badRows = "stop" }: LoadOptions = {}): Promise<Loaded> {
    if (this.#connection.mode === "oltp") refuse('load() needs an OLAP table. Write new Database(url, { mode: "olap" }).')
    if (badRows as string === "keep") refuse('load() can\'t keep bad rows in a table. Write { badRows: "skip" }, and look at them with db.read(path, { badRows: "keep" }).')
    return this.#send("table.load", { ...fileSource(path, format, badRows) }, data => {
      if (!hasFields(data, "files", "rows", "bad_rows")) throw new ProtocolError("The server didn't say what it loaded")
      return { files: wholeCount(data.files), rows: wholeCount(data.rows), badRows: wholeCount(data.bad_rows) }
    })
  }

  /** Write the rows, as they are at one moment, as Parquet files to an empty folder. Gives their number. */
  async export(path: string): Promise<bigint> {
    if (this.#connection.mode === "oltp") refuse('export() needs an OLAP table. Write new Database(url, { mode: "olap" }).')
    if (typeof path !== "string" || path === "") refuse('export() needs a folder. Write export("s3://bucket/folder").')
    return this.#send("table.export", { path }, data => {
      if (!hasFields(data, "files", "rows")) throw new ProtocolError("The server didn't say what it exported")
      return wholeCount(data.rows)
    })
  }

  /** Delete the table and all its rows. */
  async drop(): Promise<void> {
    // Not #send: a table made again since then is not the one this program knows.
    const { id } = await this.#connection.describe(this.#owner)
    await this.#connection.transport.request("table.drop", { table_id: id }, done)
  }

  /** Add a column that the model already has: addColumn(orders.note). It is empty in the rows that are there. */
  async addColumn(column: Typed<Kind | null>): Promise<void> {
    const { node, type } = (column instanceof Expression ? column : refuse("addColumn() takes a column of a model. Write addColumn(orders.note).")) as Expression
    if (node.is !== "name") return refuse("addColumn() takes a column of a model. Write addColumn(orders.note).")
    const { name } = node
    if (!type.empty) refuse(`${quoted(name)} needs to accept empty values, because the old rows have none. Add .optional() to it in the model.`)
    const { id } = await this.#connection.describe({ ...this.#owner, columns: [] }, true)
    await this.#connection.transport.request("table.add_column", { table_id: id, column: [name, typeText(type)] }, data => {
      if (!readDescription(data).columns.some(each => each.name === name)) throw new ProtocolError("The table has no such column after adding it")
    })
    await this.#connection.describe(this.#owner, true)
  }

  /** Delete a column and its values. Take it out of the model too. */
  async dropColumn(name: string): Promise<void> {
    if (this.#connection.mode === "oltp") refuse('dropColumn() needs an OLAP table. Write new Database(url, { mode: "olap" }).')
    if (name === this.#owner.key) refuse(`dropColumn() can't delete the key ${quoted(name)}.`)
    await this.#send("table.drop_column", { column: name }, data => {
      if (readDescription(data).columns.some(each => each.name === name)) throw new ProtocolError("The table still has the column")
    })
    await this.#connection.describe(this.#owner, true)
  }

  #key(value: unknown, method: string | null): unknown {
    const { key, label, columns } = this.#owner
    if (key === null) return refuseRow(`${label} has no key to find a row by. Write model(${quoted(label)}, { ... }, { key: "id" }).`)
    if (method === null) return null
    const type = columns.find(([name]) => name === key)![1]
    return encodeValue(value, type) ?? refuseRow(`${method} needs the key ${quoted(key)}, which is ${inWords(type)}, not ${shown(value)}. Write ${example(type)}.`)
  }

  #checkNames(row: unknown, index: number | null): void {
    const { label, columns } = this.#owner
    if (!isRecord(row)) {
      refuseRow(`${label} takes rows as objects, not ${shown(row)}. Write { ${columns[0][0]}: ${example(columns[0][1])}, ... }.`)
    }
    for (const name of Object.keys(row)) {
      if (columns.some(([each]) => each === name)) continue
      refuseRow(`${label} has no column ${quoted(name)}${index === null ? "" : `, which row ${index + 1} has`}. ${suggest(name, columns.map(([each]) => each))}`)
    }
  }

  #send<T>(operation: string, payload: JsonObject, decode: (data: unknown) => T): Promise<T> {
    return withTables(this.#connection, [this.#owner], async tables => {
      const table = tables.get(this.#owner)!
      fitted(this.#owner, table)
      return this.#connection.transport.request(operation, { table_id: table.id, ...payload }, decode)
    })
  }
}

const formats = new Map<string, FileFormat>([
  ["parquet", "parquet"], ["csv", "csv"], ["tsv", "csv"], ["json", "json"], ["jsonl", "json"], ["ndjson", "json"],
])

export function fileSource(path: unknown, format: FileFormat | undefined, badRows: BadRows): { files: string; format: string; bad_rows: string } {
  if (typeof path !== "string" || path === "") return refuse('read() needs the path of the files. Write db.read("s3://bucket/folder/*.parquet").')
  if (format !== undefined && !["parquet", "csv", "json"].includes(format)) {
    refuse(`format can be "parquet", "csv" or "json", not ${shown(format)}. Write { format: "parquet" }.`)
  }
  const name = path.slice(path.lastIndexOf("/") + 1).toLowerCase()
  const parts = name.split(".")
  if (parts.length > 2 && ["gz", "zst", "bz2", "snappy"].includes(parts[parts.length - 1])) parts.pop()
  const known = format ?? (parts.length > 1 ? formats.get(parts[parts.length - 1]) : undefined)
  if (known === undefined) {
    return refuse(`The name "${name}" doesn't say what kind of files these are. Write { format: "parquet" }, { format: "csv" } or { format: "json" }.`)
  }
  if (!["stop", "skip", "keep"].includes(badRows)) refuse(`badRows can be "stop", "skip" or "keep", not ${shown(badRows)}. Write { badRows: "skip" }.`)
  return { files: path, format: known, bad_rows: badRows }
}
