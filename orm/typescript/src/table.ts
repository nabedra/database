import { LimitExceededError, ProtocolError, ValidationError } from "./errors.js"
import type { AggregatesOf } from "./agg.js"
import { tableColumns, type BoundColumn, type Expr, type TableColumns } from "./expr.js"
import {
  buildJoin, type GroupedJoinOptions, type JoinGroup, type JoinOptions, type JoinPair, type JoinQuery, type RawJoinOptions,
} from "./join.js"
import { Query } from "./query.js"
import { encodeJson, type JsonObject, type Transport } from "./transport.js"
import {
  decodeRow, isRecord, rowToWire, schemaFromWire, schemaToWire, uint64Max, validateFormat, validateIdentifier,
  validateKey, validateNullableColumns, validateRow, validateSchema,
  type Column, type DefaultNullable, type Filters, type KeyOf, type RowOf,
  type ScalarType, type Schema, type Update, type WriteRow,
} from "./validation.js"

const maxRows = 10_000
const maxBody = 8 * 1024 * 1024
const descriptorKeys = ["id", "name", "schema", "key", "format"]
const allowedDescriptorKeys = new Set([...descriptorKeys, "nullable_columns", "column_ids"])
const tableIdPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i
const transports = new WeakMap<object, Transport>()

function nullResult(data: unknown): void {
  if (data !== null) throw new ProtocolError("Expected a null result")
}

function boolResult(data: unknown): boolean {
  if (typeof data !== "boolean") throw new ProtocolError("Expected a boolean result")
  return data
}

/** An immutable handle to one table ID and schema. */
export class Table<
  S extends Schema = Schema, K extends Column<S> = Column<S>, N extends string = DefaultNullable<S>,
> {
  readonly id: string
  readonly name: string
  readonly key: K
  readonly format: "parquet"
  readonly #schema: S
  readonly #nullableColumns: ReadonlySet<string>
  readonly #columnIds: Readonly<Record<string, bigint>>
  readonly #columns: TableColumns<S>

  constructor(transport: Transport, descriptor: unknown) {
    if (!isRecord(descriptor) || descriptorKeys.some((key) => !Object.hasOwn(descriptor, key))
      || Object.keys(descriptor).some(key => !allowedDescriptorKeys.has(key))) {
      throw new ProtocolError("Invalid table descriptor fields")
    }
    const id = descriptor.id
    if (typeof id !== "string" || id.length !== 36) {
      throw new ProtocolError("Table ID must be a hyphenated UUID string")
    }
    if (!tableIdPattern.test(id)) throw new ProtocolError("Invalid table UUID")
    this.id = id
    this.name = validateIdentifier(descriptor.name)
    this.key = validateIdentifier(descriptor.key) as K
    this.format = validateFormat(descriptor.format)
    this.#schema = Object.freeze(validateSchema(schemaFromWire(descriptor.schema), this.key)) as S
    this.#nullableColumns = validateNullableColumns(
      Object.hasOwn(descriptor, "nullable_columns") ? descriptor.nullable_columns : [], this.#schema, this.key,
    )
    const ids = Object.hasOwn(descriptor, "column_ids") ? descriptor.column_ids : {}
    if (!isRecord(ids)) throw new ProtocolError("Invalid table column IDs")
    const entries = Object.entries(ids)
    if ((entries.length !== 0 && entries.length !== Object.keys(this.#schema).length)
      || entries.some(([column, value]) => !Object.hasOwn(this.#schema, column)
        || typeof value !== "bigint" || value < 0n || value > uint64Max)
      || new Set(Object.values(ids)).size !== entries.length) {
      throw new ProtocolError("Invalid table column IDs")
    }
    this.#columnIds = Object.freeze({ ...ids }) as Readonly<Record<string, bigint>>
    this.#columns = tableColumns(this.#schema, this)
    transports.set(this, transport)
    Object.freeze(this)
  }

  get schema(): S {
    return { ...this.#schema }
  }

  /** References to the columns on this table handle. */
  get columns(): TableColumns<S> {
    return this.#columns
  }

  get nullableColumns(): readonly N[] {
    return Object.freeze([...this.#nullableColumns]) as readonly N[]
  }

  get columnIds(): Readonly<Partial<Record<string, bigint>>> {
    return { ...this.#columnIds }
  }

  insert(row: WriteRow<S, N>): Promise<void> {
    const checked = rowToWire(validateRow(row, this.#schema, this.key, false, this.#nullableColumns))
    return tableTransport(this).request("table.insert", { table_id: this.id, row: checked }, nullResult)
  }

  insertMany(rows: Iterable<WriteRow<S, N>>): Promise<number> {
    const envelope = {
      request_id: "0".repeat(36),
      operation: "table.insert_many",
      payload: { table_id: this.id, rows: [] },
    }
    let size = encodeJson(envelope).byteLength
    const batch: JsonObject[] = []
    if (rows == null || typeof rows[Symbol.iterator] !== "function") {
      throw new ValidationError("Rows must be iterable")
    }
    for (const row of rows) {
      if (batch.length === maxRows) throw new LimitExceededError("Batch exceeds 10000 rows")
      const checked = rowToWire(validateRow(row, this.#schema, this.key, false, this.#nullableColumns))
      let encoded: Uint8Array
      try {
        encoded = encodeJson(checked)
      } catch {
        throw new ValidationError("Row must encode as finite UTF-8 JSON")
      }
      size += encoded.byteLength + Number(batch.length > 0)
      if (size > maxBody) throw new LimitExceededError("Encoded request exceeds 8 MiB")
      batch.push(checked)
    }

    return tableTransport(this).request("table.insert_many", { table_id: this.id, rows: batch }, (data) => {
      if (data !== BigInt(batch.length)) throw new ProtocolError("Inserted count must match submitted batch")
      return batch.length
    })
  }

  get(key: KeyOf<S, K>): Promise<RowOf<S, N> | null> {
    const checked = validateKey(key, this.#schema, this.key)
    return tableTransport(this).request("table.get", { table_id: this.id, key: checked }, (data) =>
      data === null ? null : decodeRow(data, this.#schema, this.#nullableColumns) as RowOf<S, N>,
    )
  }

  update(key: KeyOf<S, K>, values: Update<S, K, N>): Promise<boolean> {
    const checkedKey = validateKey(key, this.#schema, this.key)
    const checkedValues = rowToWire(validateRow(values, this.#schema, this.key, true, this.#nullableColumns))
    return tableTransport(this).request(
      "table.update", { table_id: this.id, key: checkedKey, values: checkedValues }, boolResult,
    )
  }

  upsert(row: WriteRow<S, N>): Promise<void> {
    const checked = rowToWire(validateRow(row, this.#schema, this.key, false, this.#nullableColumns))
    return tableTransport(this).request("table.upsert", { table_id: this.id, row: checked }, nullResult)
  }

  delete(key: KeyOf<S, K>): Promise<boolean> {
    const checked = validateKey(key, this.#schema, this.key)
    return tableTransport(this).request("table.delete", { table_id: this.id, key: checked }, boolResult)
  }

  query(): Query<S, Column<S>, never, null, N> {
    return new Query(this)
  }

  /** Build a bounded native inner join. Omitted raw sides use sorted schema columns. */
  innerJoin<R extends Schema, RK extends Column<R>, RN extends string>(
    right: Table<R, RK, RN>, options: RawJoinOptions,
  ): JoinQuery<JoinPair[]>
  innerJoin<R extends Schema, RK extends Column<R>, RN extends string>(
    right: Table<R, RK, RN>, options: GroupedJoinOptions,
  ): JoinQuery<JoinGroup[]>
  innerJoin<R extends Schema, RK extends Column<R>, RN extends string>(
    right: Table<R, RK, RN>, options: JoinOptions,
  ): JoinQuery
  innerJoin<R extends Schema, RK extends Column<R>, RN extends string>(
    right: Table<R, RK, RN>, options: JoinOptions,
  ): JoinQuery {
    const transport = tableTransport(this)
    if (!(right instanceof Table) || tableTransport(right) !== transport) {
      throw new ValidationError("Both join tables must belong to the same database connection")
    }
    return buildJoin(transport, this, right, options)
  }

  where(expr: Expr | Filters<S> | null = null, filters: Filters<S> = {}): Query<S, Column<S>, never, null, N> {
    return this.query().where(expr, filters)
  }

  /** Start an OLAP aggregate query; see Query.groupBy. */
  groupBy<G extends Column<S>>(...columns: (G | BoundColumn<G>)[]): Query<S, Column<S>, G, null, N> {
    return this.query().groupBy(...columns)
  }

  /** Start an OLAP aggregate query; see Query.aggregate. */
  aggregate<M extends AggregatesOf<S>>(aggregates: M): Query<S, Column<S>, never, M, N> {
    return this.query().aggregate(aggregates)
  }

  drop(): Promise<void> {
    return tableTransport(this).request("table.drop", { table_id: this.id }, nullResult)
  }

  /** Add a nullable OLAP column and return the updated table handle. */
  addColumn<C extends string, T extends ScalarType>(
    column: C, columnType: T,
  ): Promise<Table<Omit<S, C> & Record<C, T>, K & Column<Omit<S, C> & Record<C, T>>, N | C>> {
    validateIdentifier(column)
    const type = schemaToWire({ [column]: columnType })[column]
    return tableTransport(this).request(
      "table.add_column", { table_id: this.id, column, type },
      data => this.#changedTable(data, column, columnType),
    )
  }

  /** Drop a non-key OLAP column and return the updated table handle. */
  dropColumn<C extends (string extends K ? Column<S> : Exclude<Column<S>, K>)>(
    column: C,
  ): Promise<Table<Omit<S, C>, K & Column<Omit<S, C>>, Exclude<N, C>>> {
    validateIdentifier(column)
    if (column === (this.key as string)) throw new ValidationError("Cannot drop the primary key")
    return tableTransport(this).request(
      "table.drop_column", { table_id: this.id, column }, data => this.#changedTable(data, column),
    )
  }

  #changedTable<T extends Schema, P extends Column<T>, M extends string>(
    data: unknown, column: string, columnType?: ScalarType,
  ): Table<T, P, M> {
    const table = tableFromDescriptor<T, P, M>(tableTransport(this), data)
    if (table.id.toLowerCase() !== this.id.toLowerCase() || table.name !== this.name
      || (table.key as string) !== this.key || table.format !== this.format
      || Object.hasOwn(table.#schema, column) !== (columnType !== undefined)
      || (columnType !== undefined && (table.#schema[column] !== columnType || !table.#nullableColumns.has(column)))) {
      throw new ProtocolError("Updated descriptor does not match the column operation")
    }
    return table
  }
}

export function tableFromDescriptor<
  S extends Schema = Schema, K extends Column<S> = Column<S>, N extends string = DefaultNullable<S>,
>(
  transport: Transport, descriptor: unknown,
): Table<S, K, N> {
  return new Table<S, K, N>(transport, descriptor)
}

export function tableTransport(table: object): Transport {
  const transport = transports.get(table)
  if (transport === undefined) throw new TypeError("Expected a table handle")
  return transport
}
