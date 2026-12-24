import type { Column, Columns, Flat, KindOf, Shape } from "./column.js"
import { NabedraError, NotFoundError, ProtocolError, TransportError, ValidationError } from "./errors.js"
import { ownerOf, type Owner } from "./expression.js"
import { checkName, parseType, scalar, typeText, withEmpty, type Kind } from "./kinds.js"
import { quoted, refuse } from "./mistakes.js"
import { Plan, Step, baseStep, refsOf, stepColumn, type Connection, type TableDescription } from "./plan.js"
import { Query } from "./query.js"
import { Table, fileSource, readColumns, readDescription, type BadRows, type FileFormat } from "./table.js"
import {
  hasFields,
  pause,
  retryableRead,
  Transport,
  until,
  validDuration,
  type JsonObject,
  type ReceiptError,
  type ReceiptState,
} from "./transport.js"
import { validateIdentifier } from "./validation.js"

export type { ReceiptError, ReceiptState } from "./transport.js"

export interface DatabaseOptions {
  url?: string | null
  token?: string | null
  mode?: "olap" | "oltp"
  timeout?: number
  caFile?: string | null
  database?: string | null
  apiUrl?: string | null
  /**
   * Send reads again, as new requests, after TransportError, OverloadedError or StorageError, up to this many
   * times (0 to 10, default 0), with jittered backoff. All attempts share one deadline, `timeout` seconds after the
   * first one starts. Writes, submit, receipt polls and streams are never retried by this option.
   */
  readRetries?: number
}

export interface SubmitOptions {
  requestId?: string | null
}

export interface RequestReceiptWaitOptions {
  timeout?: number
  pollInterval?: number
}

/** A name and table generation captured in an OLAP membership snapshot. */
export class TableMembership {
  constructor(readonly name: string, readonly tableId: string) {
    Object.freeze(this)
  }
}

interface MembershipPage {
  entries: TableMembership[]
  next: string | null
}

const tablePageSize = 100
const maxTablePageSize = 1000
const terminalStates: ReadonlySet<ReceiptState> = new Set(["succeeded", "failed", "abandoned"])

function tableUuid(value: unknown, ErrorType: typeof NabedraError = ValidationError): string {
  if (typeof value !== "string" || !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}(?![\s\S])/.test(value)) {
    throw new ErrorType("Table identity or cursor must be a canonical UUID")
  }
  return value
}

/** Any column of a table or of files without a model. Its type is known when the query is built, not in the editor. */
export type AnyColumn = Column<Kind | null>
export type AnyShape = { readonly [name: string]: AnyColumn }

export interface ReadOptions {
  /** Needed when the name of the files doesn't say it. */
  format?: FileFormat
  /** What to do with a row that can't be read: "stop", "skip" to leave it out, or "keep" to have its text in the column bad_row. */
  badRows?: BadRows
}
/** With { badRows: "keep" } a bad row has its text in bad_row, and nothing in the others. */
export type WithBadRows<S> = Flat<{ readonly [P in keyof S]: Column<KindOf<S[P]> | null> } & { readonly bad_row: Column<"text" | null> }>

export class RequestReceipt {
  readonly #transport: Transport

  constructor(
    readonly requestId: string,
    readonly runId: string,
    readonly state: ReceiptState,
    readonly result: unknown,
    readonly error: ReceiptError | null,
    transport: Transport,
  ) {
    this.#transport = transport
    Object.freeze(this)
  }

  get terminal(): boolean {
    return terminalStates.has(this.state)
  }

  async poll(): Promise<RequestReceipt> {
    return this.#observe()
  }

  async wait({ timeout = 30, pollInterval = 0.05 }: RequestReceiptWaitOptions = {}): Promise<RequestReceipt> {
    if (!validDuration(timeout) || !validDuration(pollInterval)) {
      throw new ValidationError("Receipt wait durations must be positive and finite")
    }
    const deadline = performance.now() / 1000 + timeout
    const expired = () => new TransportError("Receipt wait timed out; work remains queued", {
      requestId: this.requestId,
    })
    let receipt: RequestReceipt = this
    let interval = pollInterval
    while (!receipt.terminal) {
      const remaining = deadline - performance.now() / 1000
      if (remaining <= 0) throw expired()
      const waitMs = Math.min(2_147_483_647, Math.ceil(Math.min(interval, remaining) * 1000))
      await pause(waitMs, this.#transport.signal)
      const budget = deadline - performance.now() / 1000
      if (budget <= 0) throw expired()
      try {
        receipt = await this.#observe(budget)
        interval = pollInterval
      } catch (error) {
        if (!retryableRead(error)) throw error
        interval = Math.max(pollInterval, Math.min(2, Math.max(0.1, interval * 2)))
      }
    }
    return receipt
  }

  async #observe(timeout?: number): Promise<RequestReceipt> {
    const { requestId, runId, state, result, error } = await this.#transport.receipt(
      this.runId, this.requestId, timeout,
    )
    return new RequestReceipt(requestId, runId, state, result, error, this.#transport)
  }
}

export class Database {
  readonly #transport: Transport
  readonly #connection: Connection
  readonly #descriptions: Map<string, Promise<TableDescription>>
  /** The transport without a signal, for what all requests need. */
  readonly #shared: Transport

  constructor(options?: DatabaseOptions)
  constructor(url: string | null | undefined, options?: Omit<DatabaseOptions, "url">)
  constructor(url: string | null | undefined, token?: string | null, options?: Omit<DatabaseOptions, "url" | "token">)
  constructor(urlOrOptions?: DatabaseOptions | string | null, second?: string | null | Omit<DatabaseOptions, "url">,
    third: Omit<DatabaseOptions, "url" | "token"> = {}) {
    if (urlOrOptions instanceof Database) {
      // Only withSignal() gives these.
      this.#shared = urlOrOptions.#shared
      this.#transport = new Transport(this.#shared, second as unknown as AbortSignal)
      this.#descriptions = urlOrOptions.#descriptions
      this.#connection = this.#connect(urlOrOptions.mode)
      return
    }
    const options: DatabaseOptions = urlOrOptions !== null && typeof urlOrOptions === "object" ? urlOrOptions
      : second !== null && typeof second === "object" ? { ...second, url: urlOrOptions } : { ...third, url: urlOrOptions, token: second }
    const { url, token, mode = "oltp", timeout, caFile, database, apiUrl, readRetries } = options
    if (mode !== "olap" && mode !== "oltp") throw new ValidationError("Mode must be olap or oltp")
    if (apiUrl != null && url != null) throw new ValidationError("Supply url only once")
    this.#shared = this.#transport = new Transport(apiUrl ?? url, token ?? process.env.NABEDRA_TOKEN, {
      timeout, caFile, database, readRetries,
    })
    this.#descriptions = new Map()
    this.#connection = this.#connect(mode)
  }

  #connect(mode: "olap" | "oltp"): Connection {
    return {
      transport: this.#transport, mode,
      describe: (owner, again) => owner.pinned === undefined ? this.#describe(owner.table!, again) : Promise.resolve(owner.pinned),
      known: owner => owner.pinned === undefined && this.#descriptions.has(owner.table!),
    }
  }

  /**
   * This database for work that can be cancelled: `db.withSignal(request.signal).table(orders)`. It shares the
   * connections. When the signal aborts, each call that waits ends at once with the reason of the signal. A write that
   * was already sent ends with UnknownOutcomeError, because it may have been saved.
   */
  withSignal(signal: AbortSignal): Database {
    if (!(signal instanceof AbortSignal)) {
      throw new ValidationError("withSignal() takes an AbortSignal. Write db.withSignal(AbortSignal.timeout(500)).")
    }
    return new Database(this as unknown as string, signal as unknown as string)
  }

  get mode(): "olap" | "oltp" {
    return this.#connection.mode
  }

  async submit(operation: string, payload: JsonObject, options: SubmitOptions = {}): Promise<RequestReceipt> {
    const { requestId, runId, state, result, error } = await this.#transport.submit(operation, payload, options.requestId)
    return new RequestReceipt(requestId, runId, state, result, error, this.#transport)
  }

  async receipt(runId: string, requestId: string): Promise<RequestReceipt> {
    const { state, result, error } = await this.#transport.receipt(runId, requestId)
    return new RequestReceipt(requestId, runId, state, result, error, this.#transport)
  }

  /** Create the table of a model. */
  async createTable<S extends Shape>(model: S): Promise<Table<S>> {
    const owner = tableOwner(model, "createTable()")
    if (owner.key === null) refuse(`${owner.label} needs a key: the column that identifies a row. Write model(${quoted(owner.label)}, { ... }, { key: "id" }).`)
    if (this.mode === "oltp") {
      for (const [name, type] of owner.columns) {
        if (!["text", "int", "float", "bool"].includes(type.name)) {
          refuse(`${quoted(name)} is ${typeText(withEmpty(type, false))}, which needs an OLAP table. An OLTP one has text(), int(), float() and bool(). Write ${name}: text(), or open new Database(url, { mode: "olap" }).`)
        }
      }
    }
    const columns = owner.columns.map(([name, type]) => [name, typeText(type)])
    const created = await this.#transport.request("table.create", { name: owner.table, columns, key: owner.key, format: "parquet" }, data => {
      const table = readDescription(data)
      if (table.name !== owner.table || table.key !== owner.key || table.columns.length !== columns.length
          || table.columns.some(({ name, type }, index) => name !== columns[index][0] || typeText(type) !== columns[index][1])) {
        throw new ProtocolError("The created table is not the one of the model")
      }
      return table
    })
    this.#descriptions.set(created.name, Promise.resolve(created))
    return new Table<S>(this.#connection, owner)
  }

  /** The table of a model. With only a name, ask the server for its columns. */
  table<S extends Shape>(model: S): Table<S>
  table(name: string): Promise<Table<AnyShape>>
  table<S extends Shape>(model: S | string): Table<S> | Promise<Table<AnyShape>> {
    if (typeof model !== "string") return new Table<S>(this.#connection, tableOwner(model, "table()"))
    checkName(model, "a table")
    return this.#describe(model, true).then(description => this.#untyped(description))
  }

  /** Files in a bucket, by pattern: `db.read("s3://raw/orders/*.parquet", orders)`. Without a model, ask the server for their columns. */
  read<S extends Shape>(path: string, model: S, options: ReadOptions & { badRows: "keep" }): Query<WithBadRows<S>>
  read<S extends Shape>(path: string, model: S, options?: ReadOptions): Query<Columns<S>>
  read(path: string, options?: ReadOptions): Promise<Query<AnyShape>>
  read(path: string, modelOrOptions?: Shape | ReadOptions, more?: ReadOptions): Query<any> | Promise<Query<AnyShape>> {
    if (this.mode === "oltp") refuse('read() needs an OLAP database. Write new Database(url, { mode: "olap" }).')
    const owner = ownerOf(modelOrOptions)
    const { format, badRows = "stop" } = (owner === undefined ? modelOrOptions as ReadOptions | undefined : more) ?? {}
    const { files, format: kind, bad_rows } = fileSource(path, format, badRows)
    const query = (from: Owner): Query<AnyShape> => {
      let step = baseStep(from)
      if (bad_rows === "keep") {
        if (step.has("bad_row")) refuse('{ badRows: "keep" } adds a column "bad_row", and these files already have one. Write { badRows: "skip" }.')
        step = new Step([...from.columns.map(([name, type]) => stepColumn(name, type, "")), stepColumn("bad_row", scalar("text"), "")], refsOf(from))
      }
      const columns = Object.fromEntries(step.columns.slice(0, from.columns.length).map(({ name, type }) => [name, typeText(type)]))
      return new Query({ connection: this.#connection, step, plan: new Plan({ files, format: kind, columns, bad_rows }, []) })
    }
    if (owner !== undefined) return query(owner)
    return this.#transport.request("files.describe", { files, format: kind }, data => {
      if (!hasFields(data, "columns")) throw new ProtocolError("Expected the columns of the files")
      return query(foundOwner({ columns: readColumns(data.columns) }))
    })
  }

  #untyped(description: TableDescription): Table<AnyShape> {
    return new Table<AnyShape>(this.#connection, foundOwner(description))
  }

  /** What the server says about a table. It is asked for once, and again when the table isn't the same any more. */
  #describe(name: string, again = false): Promise<TableDescription> {
    const known = this.#descriptions.get(name)
    const { signal } = this.#transport
    if (known !== undefined && !again) return until(known, signal)
    const asked = this.#shared.request("table.describe", { name }, data => {
      const table = readDescription(data)
      if (table.name !== name) throw new ProtocolError("Described table name does not match requested name")
      return table
    })
    this.#descriptions.set(name, asked)
    asked.catch(() => { if (this.#descriptions.get(name) === asked) this.#descriptions.delete(name) })
    return until(asked, signal)
  }

  /** Read the current descriptor of an exact OLAP table generation. */
  async tableById(tableId: string): Promise<Table<AnyShape>> {
    tableId = tableUuid(tableId)
    return this.#transport.request("table.describe_id", { table_id: tableId }, data => {
      const table = readDescription(data)
      if (table.id !== tableId) throw new ProtocolError("Described table ID does not match requested ID")
      return this.#untyped(table)
    })
  }

  /** Yield sorted OLAP names and IDs from one snapshot, a page at a time. */
  async *tableMemberships(pageSize: number = tablePageSize): AsyncIterableIterator<TableMembership> {
    if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > maxTablePageSize) {
      throw new ValidationError("Table page size must be an integer from 1 to 1000")
    }
    yield* this.#tableMemberships(await this.#membershipPage(pageSize), pageSize)
  }

  async *#tableMemberships(page: MembershipPage, limit: number): AsyncIterableIterator<TableMembership> {
    let lastName: string | null = null
    while (true) {
      yield* page.entries
      if (page.next === null) return
      if (page.entries.length > 0) lastName = page.entries[page.entries.length - 1].name
      page = await this.#membershipPage(limit, page.next, lastName)
    }
  }

  #membershipPage(limit: number, cursor: string | null = null, lastName: string | null = null): Promise<MembershipPage> {
    return this.#transport.request("table.list_page", { limit, ...(cursor === null ? {} : { cursor }) }, (data) => {
      if (!hasFields(data, "entries", "next") || !Array.isArray(data.entries) || data.entries.length > limit) {
        throw new ProtocolError("Invalid table membership page")
      }
      const next = data.next === null ? null : tableUuid(data.next, ProtocolError)
      if (next !== null && next === cursor) throw new ProtocolError("Table membership cursor did not advance")
      const seenIds = new Set<string>()
      let previous = lastName
      const entries = data.entries.map((entry: unknown) => {
        if (!hasFields(entry, "name", "table_id")) throw new ProtocolError("Invalid table membership entry")
        const name = validateIdentifier(entry.name)
        const tableId = tableUuid(entry.table_id, ProtocolError)
        if ((previous !== null && name <= previous) || seenIds.has(tableId)) {
          throw new ProtocolError("Table memberships must have sorted unique names and unique IDs")
        }
        seenIds.add(tableId)
        previous = name
        return new TableMembership(name, tableId)
      })
      return { entries, next }
    })
  }

  /** Load live descriptors for captured memberships, sorted by name. */
  async tables(): Promise<Table<AnyShape>[]> {
    let page: MembershipPage
    try {
      page = await this.#membershipPage(tablePageSize)
    } catch (error) {
      if (error instanceof NabedraError && error.code === "unsupported_operation") return this.#legacyTables()
      throw error
    }

    const tables: Table<AnyShape>[] = []
    for await (const entry of this.#tableMemberships(page, tablePageSize)) {
      try {
        const table = await this.tableById(entry.tableId)
        if (table.name !== entry.name) throw new ProtocolError("Described table name does not match captured membership")
        tables.push(table)
      } catch (error) {
        if (!(error instanceof NotFoundError)) throw error
      }
    }
    return tables
  }

  #legacyTables(): Promise<Table<AnyShape>[]> {
    return this.#transport.request("table.list", {}, (data) => {
      if (!Array.isArray(data)) throw new ProtocolError("Expected a table descriptor list")
      const tables = data.map(readDescription)
      const names = tables.map((table) => table.name)
      const ids = tables.map((table) => table.id)
      if (names.some((name, index) => index > 0 && names[index - 1] >= name)
          || new Set(ids).size !== ids.length) {
        throw new ProtocolError("Table list must have sorted unique names and unique IDs")
      }
      return tables.map(table => this.#untyped(table))
    })
  }

  /** Closes idle pooled connections. The database stays usable and reconnects as needed. */
  close(): void {
    this.#transport.close()
  }

  [Symbol.dispose](): void {
    this.close()
  }
}

function tableOwner(model: unknown, method: string): Owner {
  const owner = ownerOf(model)
  if (owner === undefined) return refuse(`${method} takes a model${method === "table()" ? " or the name of a table" : ""}. Write db.${method.slice(0, -1)}orders).`)
  if (owner.table === null) refuse(`${method} takes a table, and this is the shape of an answer. Write model("orders", { ... }).`)
  return owner
}

/** The model of a table or files whose columns are only known while the program runs. */
function foundOwner(found: TableDescription | Pick<TableDescription, "columns">): Owner {
  const table = "id" in found ? found : undefined
  return {
    label: table?.name ?? "The files", table: table?.name ?? null, key: table?.key ?? null, definitions: null, pinned: table,
    columns: found.columns.map(({ name, type }) => [name, type]),
  }
}

export const DB = Database
