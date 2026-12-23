import assert from 'node:assert/strict'
import { once } from 'node:events'
import { readFileSync } from 'node:fs'
import http from 'node:http'
import test from 'node:test'

import { Database, bool, float, int, model } from '../dist/index.js'
import {
  AuthenticationError, LimitExceededError, ProtocolError, StreamAbandonedError, StreamExpiredError,
  StreamUnsupportedError, ValidationError,
} from '../dist/errors.js'

const runId = '10000000-0000-0000-0000-000000000001'
const tableId = '20000000-0000-0000-0000-000000000002'
const streamId = '30000000-0000-0000-0000-000000000003'
const snapshotId = `${runId}.40000000-0000-0000-0000-000000000004`
const streamPath = `/root/v1/streams/${runId}/${streamId}`
const arrowType = 'application/vnd.apache.arrow.stream'
const caps = {
  version: 1, run_id: runId, max_batch_rows: 100, max_batch_bytes: 2048, max_prefetch_batches: 2,
}

const samples = model('samples', { id: int(), score: float(), visible: bool() }, { key: 'id' })
/** A batch of ids as the server writes it. */
const ids = (...values) => ({ columns: [['id', 'int']], values: [values] })
const idText = text => Buffer.from(`{"columns":[["id","int"]],"values":[[${text}]]}`)

function response(status, body, type = 'application/json', framing = 'length') {
  return { status, body: Buffer.isBuffer(body) ? body : Buffer.from(JSON.stringify(body)), type, framing }
}

function writeResponse(res, { status, body, type, framing }) {
  if (status === 204) {
    res.writeHead(status).end()
    return
  }
  if (framing !== 'length') {
    const header = framing === 'truncated' ? `Content-Length: ${body.length}` : 'Transfer-Encoding: chunked'
    const partial = framing === 'truncated'
      ? body.subarray(0, Math.floor(body.length / 2))
      : Buffer.concat([Buffer.from(`${body.length.toString(16)}\r\n`), body, Buffer.from('\r\n0\r\n')])
    res.socket.end(Buffer.concat([
      Buffer.from(`HTTP/1.1 ${status} OK\r\nContent-Type: ${type}\r\n${header}\r\nConnection: close\r\n\r\n`),
      partial,
    ]))
    return
  }
  res.writeHead(status, { 'Content-Type': type, 'Content-Length': body.length }).end(body)
}

function errorResponse(status, code, outcome = 'not_applied') {
  return response(status, { request_id: null, error: { code, outcome, message: 'stream test failure' } })
}

async function fixture(t) {
  const calls = []
  const batches = []
  const openFramings = []
  const config = { caps: response(200, caps) }
  const server = http.createServer(async (req, res) => {
    const chunks = []
    for await (const chunk of req) chunks.push(chunk)
    const raw = Buffer.concat(chunks)
    const data = raw.length ? JSON.parse(raw.toString()) : null
    const { method, url: path } = req
    calls.push({
      method, path, port: req.socket.remotePort, data,
      authorization: req.headers.authorization, database: req.headers['x-nabedra-database'],
    })
    let reply
    if (path === '/root/v1/operations') {
      reply = response(200, { request_id: data.request_id, data: {
        id: tableId, name: 'samples', key: 'id', format: 'parquet',
        columns: [['id', 'int'], ['score', 'float'], ['visible', 'bool']],
      } })
    } else if (path === '/root/v1/streams/capabilities') {
      reply = config.caps
    } else if (path === '/root/v1/stream-snapshots') {
      reply = response(201, { run_id: runId, snapshot_id: snapshotId, expires_at: 123456789 })
    } else if (path === '/root/v1/streams') {
      reply = response(201, {
        run_id: runId, stream_id: streamId, expires_at: 123456789, prefetch_batches: data.prefetch_batches,
      }, 'application/json', openFramings.shift())
    } else if (path.startsWith(`${streamPath}/batches/`) && method === 'POST') {
      reply = batches.shift() ?? response(204, null)
    } else if (method === 'DELETE') {
      reply = response(204, null)
    } else {
      reply = response(404, null)
    }
    writeResponse(res, reply)
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  t.after(() => new Promise(resolve => {
    server.close(resolve)
    server.closeAllConnections()
  }))
  const database = new Database({
    url: `http://127.0.0.1:${server.address().port}/root`, database: 'training',
    token: 'stream-test-token', timeout: 3, mode: 'olap',
  })
  const table = database.table(samples)
  return {
    config, batches, openFramings, table,
    streamCalls: () => calls.filter(call => call.path.startsWith('/root/v1/stream')),
  }
}

async function collect(stream) {
  const result = []
  for await (const batch of stream) result.push(batch)
  return result
}

test('ST05 lazily opens leased streams, keeps one socket per lease and closes early', async t => {
  const { table, batches, streamCalls } = await fixture(t)
  const query = table.where(samples.visible).select({ id: samples.id })
  const snapshot = query.streamSnapshot({ shards: 2 })
  assert.throws(() => snapshot.id, ValidationError)
  assert.deepEqual(streamCalls(), [])
  assert.equal(await snapshot.open(), snapshot)
  assert.equal(snapshot.id, snapshotId)
  batches.push(response(200, idText('9223372036854775807,-9223372036854775808')))
  const stream = query.stream({ batchRows: 2, snapshot: snapshot.id, shard: 1 })
  assert.equal(streamCalls().length, 2)
  let count = 0
  for await (const rows of stream) {
    assert.deepEqual(rows, [{ id: 9223372036854775807n }, { id: -9223372036854775808n }])
    count += 1
    break
  }
  assert.equal(count, 1)
  await stream.close()
  await snapshot[Symbol.asyncDispose]()
  await assert.rejects(snapshot.open(), ValidationError)
  assert.deepEqual(await collect(stream), [])

  const [snapCaps, snapshotOpen, streamCaps, streamOpen, batch, close, snapshotClose] = streamCalls()
  assert.equal(streamCalls().length, 7)
  assert.deepEqual(
    [snapCaps.path, snapshotOpen.path, streamCaps.path, streamOpen.path],
    ['/root/v1/streams/capabilities', '/root/v1/stream-snapshots', '/root/v1/streams/capabilities', '/root/v1/streams'],
  )
  assert.deepEqual(streamOpen.data.plan, { version: 2, from: { table: tableId, columns: ['id', 'score', 'visible'] }, steps: [
    { do: 'where', all: [['col', 2]] }, { do: 'select', columns: [['id', ['col', 0]]] },
  ] })
  assert.equal(streamOpen.data.snapshot_id, snapshotId)
  assert.equal(streamOpen.data.expected_run_id, runId)
  assert.equal(streamOpen.data.shard, 1)
  assert.equal(streamOpen.data.prefetch_batches, 1)
  assert.deepEqual(streamOpen.data.plan, snapshotOpen.data.plan)
  assert.equal(batch.path, `${streamPath}/batches/0`)
  assert.deepEqual([close.method, close.path], ['DELETE', streamPath])
  assert.deepEqual([snapshotClose.method, snapshotClose.path], ['DELETE', `/root/v1/stream-snapshots/${runId}/${snapshotId}`])
  assert.equal(new Set([snapCaps, snapshotOpen, snapshotClose].map(call => call.port)).size, 1)
  assert.equal(new Set([streamCaps, streamOpen, batch, close].map(call => call.port)).size, 1)
  assert.notEqual(streamCaps.port, snapCaps.port)
  assert.ok(streamCalls().every(call => call.authorization === 'Bearer stream-test-token' && call.database === 'training'))
})

test('ST04 retries incomplete frames without changing request identity or batch sequence', async t => {
  const { table, batches, openFramings, streamCalls } = await fixture(t)
  openFramings.push('truncated')
  const full = ids(4, 8)
  const tail = ids(12)
  batches.push(
    errorResponse(503, 'storage_unavailable'),
    response(200, full, 'application/json', 'chunk-close'),
    response(200, full),
    response(200, tail, 'application/json', 'truncated'),
    response(200, tail),
  )
  const stream = table.select({ id: samples.id }).stream({ batchRows: 2 })
  // Promise-based calls share the iterator state and the same ordered batch sequence.
  const [first, second] = await Promise.all([stream.next(), stream.next()])
  assert.deepEqual(first, { done: false, value: [{ id: 4n }, { id: 8n }] })
  assert.deepEqual(second, { done: false, value: [{ id: 12n }] })
  assert.deepEqual(await stream.next(), { done: true, value: undefined })
  const calls = streamCalls()
  const opens = calls.filter(call => call.path === '/root/v1/streams')
  assert.equal(opens.length, 2)
  assert.deepEqual(opens[0].data, opens[1].data)
  assert.notEqual(opens[0].port, opens[1].port)
  assert.equal(calls.filter(call => call.path.endsWith('/capabilities')).length, 1)
  assert.deepEqual(calls.filter(call => call.path.includes('/batches/')).map(call => call.path.split('/').at(-1)),
    ['0', '0', '0', '1', '1', '2'])
  assert.equal(calls.at(-1).method, 'DELETE')
})

test('ST02 and U02 reject bad rows, framing, and limits before acknowledging another batch', async t => {
  const { table, config, batches, streamCalls } = await fixture(t)
  const query = table.select({ id: samples.id })
  const cases = [
    response(200, Buffer.from('{"columns":[["id","int"]],"values":[[3,4]],"values":[[3,4]]}')),
    response(200, idText('3.0,4')),
    response(200, ids(false, 4)),
    response(200, ids(null, 4)),
    response(200, { columns: [['id', 'text']], values: [['3', '4']] }),
    response(200, { columns: [['id', 'int'], ['visible', 'bool']], values: [[3, 4], [true, true]] }),
    response(200, { ...ids(3, 4), next: 'p2' }),
    response(200, ids(3, 4, 5)),
    response(200, ids(3)),
    response(200, ids()),
    response(200, idText('9223372036854775808,4')),
    response(200, Buffer.alloc(2049, 0x20)),
  ]
  for (const malformed of cases) {
    const before = streamCalls().length
    batches.push(malformed)
    await assert.rejects(collect(query.stream({ batchRows: 2, dropLast: true })), ProtocolError)
    const calls = streamCalls().slice(before)
    assert.deepEqual(calls.filter(call => call.path.includes('/batches/')).map(call => call.path), [`${streamPath}/batches/0`])
    assert.equal(calls.at(-1).method, 'DELETE')
  }

  const before = streamCalls().length
  assert.throws(() => query.stream({ shard: 1 }), ValidationError)
  assert.throws(() => query.stream({ snapshot: `${snapshotId}\n` }), ValidationError)
  assert.throws(() => query.stream({ prefetchBatches: 3 }), ValidationError)
  assert.throws(() => query.streamSnapshot({ shards: 0 }), ValidationError)
  assert.equal(streamCalls().length, before)
  config.caps = response(200, { ...caps, max_batch_rows: 1 })
  await assert.rejects(query.stream({ batchRows: 2 }).next(), LimitExceededError)
  assert.equal(streamCalls().length, before + 1)
})

test('ST05 preserves typed capability and lease errors', async t => {
  const { table, config, batches, streamCalls } = await fixture(t)
  const query = table.select({ id: samples.id })
  const cases = [
    [response(404, Buffer.from('route missing'), 'text/plain'), StreamUnsupportedError],
    [response(200, { ...caps, version: 2 }), StreamUnsupportedError],
    [errorResponse(401, 'unauthorized'), AuthenticationError],
  ]
  for (const [reply, ErrorType] of cases) {
    const before = streamCalls().length
    config.caps = reply
    await assert.rejects(collect(query.stream()), ErrorType)
    assert.equal(streamCalls().length, before + 1)
  }
  config.caps = response(200, caps)
  for (const [code, ErrorType] of [
    ['stream_expired', StreamExpiredError], ['stream_abandoned', StreamAbandonedError],
  ]) {
    const before = streamCalls().length
    batches.push(errorResponse(410, code))
    await assert.rejects(collect(query.stream()), ErrorType)
    const calls = streamCalls().slice(before)
    assert.equal(calls.filter(call => call.path.includes('/batches/')).length, 1)
    assert.equal(calls.at(-1).method, 'DELETE')
  }
})

test('ST02 gives the bytes of Arrow batches and rejects malformed ones', async t => {
  const { table, batches, streamCalls } = await fixture(t)
  const { first } = JSON.parse(readFileSync(new URL('./fixtures/arrow.json', import.meta.url), 'utf8'))
  const good = Buffer.from(first, 'base64')
  const query = table.select({ n: samples.id })
  batches.push(response(200, good, arrowType))
  const [batch] = await collect(query.streamArrow({ batchRows: 2 }))
  assert.ok(batch instanceof Uint8Array)
  assert.deepEqual(Buffer.from(batch), good)

  for (const malformed of [good.subarray(0, -8), Buffer.concat([good, good]), good.subarray(8), Buffer.from('arrow')]) {
    const before = streamCalls().length
    batches.push(response(200, malformed, arrowType))
    await assert.rejects(collect(query.streamArrow({ batchRows: 2 })), ProtocolError)
    const calls = streamCalls().slice(before)
    assert.equal(calls.filter(call => call.path.includes('/batches/')).length, 1)
    assert.equal(calls.at(-1).method, 'DELETE')
  }
  batches.push(response(200, good, arrowType))
  await assert.rejects(collect(query.streamArrow({ batchRows: 1 })), ProtocolError)
})
