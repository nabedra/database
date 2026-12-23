/** Just enough of Arrow's stream format to check batches and join them, without the apache-arrow package. */
import { ProtocolError } from "./errors.js"

const end = Buffer.from([255, 255, 255, 255, 0, 0, 0, 0])
const schemaMessage = 1, dictionaryMessage = 2, batchMessage = 3

interface Message { readonly type: number; readonly start: number; readonly end: number; readonly rows: number }

/** One message: 4 bytes of 255, the length of its header, the header (a flatbuffer), then its body. */
function readMessage(raw: Buffer, start: number): Message {
  const header = raw.readInt32LE(start) === -1 ? start + 8 : start + 4
  const length = raw.readInt32LE(header - 4)
  const bodyStart = header + length
  if (length <= 0 || bodyStart > raw.length) throw new RangeError()
  // A flatbuffer table points back to the list of where its fields are.
  const table = (at: number) => at + raw.readUInt32LE(at)
  const field = (at: number, index: number): number => {
    const places = at - raw.readInt32LE(at)
    const slot = 4 + 2 * index
    const offset = slot < raw.readUInt16LE(places) ? raw.readUInt16LE(places + slot) : 0
    return offset === 0 ? -1 : at + offset
  }
  const message = table(header)
  const typeAt = field(message, 1), contentAt = field(message, 2), bodyAt = field(message, 3)
  if (typeAt < 0 || contentAt < 0) throw new RangeError()
  const type = raw.readUInt8(typeAt)
  const body = bodyAt < 0 ? 0 : Number(raw.readBigInt64LE(bodyAt))
  const rowsAt = type === batchMessage ? field(table(contentAt), 0) : -1
  const rows = rowsAt < 0 ? 0 : Number(raw.readBigInt64LE(rowsAt))
  if (body < 0 || bodyStart + body > raw.length || rows < 0) throw new RangeError()
  return { type, start, end: bodyStart + body, rows }
}

interface Stream { readonly schema: Buffer; readonly batches: Buffer; readonly count: number; readonly rows: number }

/** A whole stream: its schema, and the messages after it up to the mark of its end. */
export function readStream(raw: Buffer): Stream {
  try {
    const schema = readMessage(raw, 0)
    if (schema.type !== schemaMessage) throw new RangeError()
    let at = schema.end, rows = 0, count = 0
    while (!raw.subarray(at).equals(end)) {
      const message = readMessage(raw, at)
      if (message.type === batchMessage) [count, rows] = [count + 1, rows + message.rows]
      else if (message.type !== dictionaryMessage) throw new RangeError()
      at = message.end
    }
    return { schema: raw.subarray(0, schema.end), batches: raw.subarray(schema.end, at), count, rows }
  } catch (error) {
    if (!(error instanceof RangeError)) throw error
    throw new ProtocolError("Malformed Arrow stream")
  }
}

/** Several streams with the same schema as one. */
export function joinStreams(parts: readonly Stream[]): Uint8Array {
  return new Uint8Array(Buffer.concat([parts[0].schema, ...parts.map(part => part.batches), end]))
}
