import { randomUUID } from 'node:crypto'

import { joinStreams, readStream } from './arrow.js'
import {
  LimitExceededError, NabedraError, ProtocolError, StreamUnsupportedError, ValidationError,
} from './errors.js'
import { quoted, suggest } from './mistakes.js'
import { decodePage, type ResultColumn } from './results.js'
import { StreamChannel, streamJson } from './streamTransport.js'
import { hasFields, type JsonObject, type Transport } from './transport.js'

const maxBatchRows = 10_000
const maxBatchBytes = 8 * 1024 * 1024
const maxU64 = (1n << 64n) - 1n
const maxU32 = 2 ** 32 - 1
const arrowContent = 'application/vnd.apache.arrow.stream'
const jsonContent = 'application/json'
const snapshotPattern = /^[A-Za-z0-9][A-Za-z0-9._~-]{0,127}(?![\s\S])/
const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/

/** The query of a stream, asked for when the stream is opened. */
type PlanOf = () => Promise<JsonObject>

export interface StreamOptions {
  /** How many rows in each batch, 64 without it. */
  batchRows?: number
  /** How many batches the server prepares ahead, from 0 to 2. */
  prefetchBatches?: number
  /** Leave out a last batch with fewer rows. */
  dropLast?: boolean
  /** The ID of a streamSnapshot(), to read the same moment as others. */
  snapshot?: string | null
  /** Which part of the snapshot to read. */
  shard?: number
}

function integer(value: unknown, min: number, max: number, name: string): number {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < min || value > max) {
    throw new ValidationError(`${name} must be an integer between ${min} and ${max}`)
  }
  return value
}

function wireInteger(value: unknown, min: bigint, max: bigint): value is bigint {
  return typeof value === 'bigint' && value >= min && value <= max
}

function canonicalUuid(value: unknown): string {
  if (typeof value !== 'string' || value.length !== 36 || !uuidPattern.test(value)) {
    throw new ProtocolError('Expected a canonical stream UUID')
  }
  return value
}

function snapshotId(value: unknown): value is string {
  return typeof value === 'string' && snapshotPattern.test(value)
}

function responseObject(contentType: string, raw: Buffer): JsonObject {
  if (contentType !== jsonContent) throw new ProtocolError('Expected application/json')
  return streamJson(raw, 'bigint')
}

class StreamLease {
  readonly #transport: Transport
  readonly #route: string
  readonly #idField: 'stream_id' | 'snapshot_id'
  readonly #plan: PlanOf
  readonly #parameters: JsonObject
  #pending: Promise<unknown> = Promise.resolve()
  #started = false
  closed = false
  channel: StreamChannel | null = null
  id: string | null = null
  #runId: string | null = null

  constructor(transport: Transport, route: string, idField: 'stream_id' | 'snapshot_id', plan: PlanOf, parameters: JsonObject) {
    this.#plan = plan
    this.#transport = transport
    this.#route = route
    this.#idField = idField
    this.#parameters = parameters
  }

  run<T>(action: () => Promise<T>): Promise<T> {
    const result = this.#pending.then(action)
    this.#pending = result.then(() => undefined, () => undefined)
    return result
  }

  async open(): Promise<number> {
    if (this.closed || this.#started) throw new ValidationError('Stream handles can only be opened once')
    this.#started = true
    try {
      return await this.#open()
    } catch (error) {
      await this.close()
      throw error
    }
  }

  async #open(): Promise<number> {
    const plan = await this.#plan()
    const channel = new StreamChannel(this.#transport)
    this.channel = channel
    const capabilityReply = await channel.exchange('GET', '/v1/streams/capabilities', {
      expected: [200], capabilities: true,
    })
    const { version, run_id: rawRunId, max_batch_rows: batchRows, max_batch_bytes: batchBytes,
      max_prefetch_batches: prefetch, ...extra } = responseObject(capabilityReply.contentType, capabilityReply.raw)
    if (version !== 1n) {
      if (typeof version === 'bigint' && version > 1n) {
        throw new StreamUnsupportedError('Server stream protocol version is unsupported')
      }
      throw new ProtocolError('Invalid stream protocol version')
    }
    if (Object.keys(extra).length !== 0 || rawRunId === undefined ||
        batchRows === undefined || batchBytes === undefined || prefetch === undefined) {
      throw new ProtocolError('Invalid streaming capabilities')
    }
    const runId = canonicalUuid(rawRunId)
    if (!wireInteger(batchRows, 1n, maxU64) || !wireInteger(batchBytes, 1n, maxU64) ||
        !wireInteger(prefetch, 0n, 2n)) {
      throw new ProtocolError('Invalid streaming capability limits')
    }
    const requestedRows = this.#parameters.batch_rows
    if (typeof requestedRows === 'number' && requestedRows > batchRows) {
      throw new LimitExceededError('batch_rows exceeds the server stream limit')
    }

    const requestId = randomUUID()
    const openReply = await channel.exchange('POST', this.#route, {
      expected: [201], requestId,
      value: { plan, ...this.#parameters, request_id: requestId, expected_run_id: runId },
    })
    const opened = responseObject(openReply.contentType, openReply.raw)
    if (canonicalUuid(opened.run_id) !== runId) throw new ProtocolError('Stream open returned a different run ID')
    const id = opened[this.#idField]
    if (this.#idField === 'stream_id') {
      this.id = canonicalUuid(id)
    } else if (snapshotId(id)) {
      this.id = id
    } else {
      throw new ProtocolError('Invalid stream snapshot ID')
    }
    this.#runId = runId
    const fields = [this.#idField, 'run_id', 'expires_at']
    if (this.#idField === 'stream_id') {
      fields.push('prefetch_batches')
      const maxPrefetch = Math.min(Number(prefetch), Number(this.#parameters.prefetch_batches))
      if (!wireInteger(opened.prefetch_batches, 0n, BigInt(maxPrefetch))) {
        throw new ProtocolError('Invalid negotiated prefetch depth')
      }
    }
    if (!hasFields(opened, ...fields) || !wireInteger(opened.expires_at, 1n, maxU64)) {
      throw new ProtocolError('Invalid stream open response')
    }
    return batchBytes > maxBatchBytes ? maxBatchBytes : Number(batchBytes)
  }

  path(): string {
    return `${this.#route}/${this.#runId}/${this.id}`
  }

  async close(): Promise<void> {
    if (this.closed) return
    this.closed = true
    const channel = this.channel
    this.channel = null
    if (!channel) return
    try {
      if (this.id !== null) {
        await channel.exchange('DELETE', this.path(), { expected: [204], cleanup: true })
      }
    } catch (error) {
      if (!(error instanceof NabedraError)) throw error
      // The server expires the lease if it cannot receive cleanup.
    } finally {
      channel.close()
    }
  }
}

type BatchDecoder<T> = (raw: Buffer) => [T, number]

interface BatchOptions<T> {
  batchRows: number
  dropLast: boolean
  contentType: string
  decode: BatchDecoder<T>
}

export class BatchStream<T> implements AsyncIterableIterator<T, undefined>, AsyncDisposable {
  readonly #lease: StreamLease
  readonly #options: BatchOptions<T>
  #nextSequence = 0n
  #shortTail = false
  #maxBytes = 0

  constructor(lease: StreamLease, options: BatchOptions<T>) {
    this.#lease = lease
    this.#options = options
  }

  async open(): Promise<this> {
    return this.#lease.run(async () => {
      this.#maxBytes = await this.#lease.open()
      return this
    })
  }

  [Symbol.asyncIterator](): this {
    return this
  }

  next(): Promise<IteratorResult<T, undefined>> {
    return this.#lease.run(async () => {
      if (this.#lease.closed) return { done: true, value: undefined }
      if (this.#lease.channel === null) this.#maxBytes = await this.#lease.open()
      try {
        if (this.#nextSequence > maxU64) throw new ProtocolError('Stream sequence exceeds its wire limit')
        const channel = this.#lease.channel!
        const { status, contentType, raw } = await channel.exchange(
          'POST', `${this.#lease.path()}/batches/${this.#nextSequence}`,
          { expected: [200, 204], maxBytes: this.#maxBytes },
        )
        if (status === 204) {
          await this.#lease.close()
          return { done: true, value: undefined }
        }
        if (contentType !== this.#options.contentType) throw new ProtocolError('Unexpected stream batch content type')
        if (this.#shortTail) throw new ProtocolError('Stream produced a batch after its short tail')
        const { batchRows, dropLast, decode } = this.#options
        const [batch, rows] = decode(raw)
        if (rows <= 0 || rows > batchRows || (dropLast && rows !== batchRows)) {
          throw new ProtocolError('Stream batch violates its row limit')
        }
        this.#nextSequence += 1n
        this.#shortTail = rows < batchRows
        return { done: false, value: batch }
      } catch (error) {
        await this.#lease.close()
        throw error
      }
    })
  }

  async return(): Promise<IteratorResult<T, undefined>> {
    await this.close()
    return { done: true, value: undefined }
  }

  close(): Promise<void> {
    return this.#lease.run(() => this.#lease.close())
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close()
  }
}

export class StreamSnapshot implements AsyncDisposable {
  readonly #lease: StreamLease

  constructor(lease: StreamLease) {
    this.#lease = lease
  }

  get id(): string {
    if (this.#lease.id === null) throw new ValidationError('Open the snapshot before accessing its ID')
    return this.#lease.id
  }

  async open(): Promise<this> {
    return this.#lease.run(async () => {
      await this.#lease.open()
      return this
    })
  }

  close(): Promise<void> {
    return this.#lease.run(() => this.#lease.close())
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.close()
  }
}

function rowsDecoder<R>(columns: readonly ResultColumn[]): BatchDecoder<R[]> {
  return raw => {
    const { columns: heads, values, ...others } = streamJson(raw, 'bigint')
    if (Object.keys(others).length > 0) throw new ProtocolError('Invalid stream batch')
    const { rows } = decodePage({ columns: heads, values, next: null }, columns)
    return [rows as R[], rows.length]
  }
}

function arrowDecoder(raw: Buffer): [Uint8Array, number] {
  return [new Uint8Array(raw.buffer, raw.byteOffset, raw.byteLength), readStream(raw).rows]
}

export function batchStream<R>(
  transport: Transport, plan: PlanOf, columns: readonly ResultColumn[], options: StreamOptions,
): BatchStream<R[]> {
  return openStream(transport, plan, options, 'rows', jsonContent, rowsDecoder<R>(columns))
}

export function arrowBatchStream(transport: Transport, plan: PlanOf, options: StreamOptions): BatchStream<Uint8Array> {
  return openStream(transport, plan, options, 'arrow', arrowContent, arrowDecoder)
}

function openStream<T>(
  transport: Transport, plan: PlanOf,
  { batchRows = 64, prefetchBatches = 1, dropLast = false, snapshot = null, shard = 0, ...others }: StreamOptions,
  format: 'rows' | 'arrow', contentType: string, decode: BatchDecoder<T>,
): BatchStream<T> {
  for (const name of Object.keys(others)) {
    throw new ValidationError(`stream() has no option ${quoted(name)}. ${suggest(name, ['batchRows', 'prefetchBatches', 'dropLast', 'snapshot', 'shard'])}`)
  }
  integer(batchRows, 1, maxBatchRows, 'batchRows')
  integer(prefetchBatches, 0, 2, 'prefetchBatches')
  integer(shard, 0, maxU32, 'shard')
  if (typeof dropLast !== 'boolean') throw new ValidationError('dropLast must be a bool')
  if (snapshot === null) {
    if (shard !== 0) throw new ValidationError('A nonzero shard requires a shared snapshot ID')
  } else if (!snapshotId(snapshot)) {
    throw new ValidationError('Invalid stream snapshot ID')
  }

  const lease = new StreamLease(transport, '/v1/streams', 'stream_id', plan, {
    batch_rows: batchRows, prefetch_batches: prefetchBatches, format, drop_last: dropLast, snapshot_id: snapshot, shard,
  })
  return new BatchStream<T>(lease, { batchRows, dropLast, contentType, decode })
}

export function streamSnapshot(transport: Transport, plan: PlanOf, shards: number): StreamSnapshot {
  integer(shards, 1, maxU32, 'shards')
  return new StreamSnapshot(new StreamLease(transport, '/v1/stream-snapshots', 'snapshot_id', plan, { shards }))
}

/** The parts of a result as one Arrow stream. */
export async function arrowOf(transport: Transport, first: <T>(run: (plan: JsonObject) => Promise<T>) => Promise<T>): Promise<Uint8Array> {
  let part = await first(plan => transport.requestArrow({ plan, format: 'arrow' }))
  const parts = [readStream(part.body)]
  while (part.next !== null) {
    part = await transport.requestArrow({ next: part.next })
    const read = readStream(part.body)
    if (!read.schema.equals(parts[0].schema)) throw new ProtocolError('The parts of an Arrow result have different columns')
    parts.push(read)
  }
  return joinStreams(parts)
}
