import { appendFileSync, existsSync, readFileSync, writeFileSync, writeSync } from "node:fs"
import { Socket } from "node:net"
import { join } from "node:path"

// Models the server's attachment rule: the first launch on a store writes its
// identity, and any later launch with another identity gets incompatible_cluster.
const args = process.argv.slice(2)
if (args[0] === "--version") {
  process.stdout.write("nabedra-db 0.1.1 olap\n")
  process.exit(0)
}
const config = JSON.parse(readFileSync(args[2], "utf8"))
const auth = JSON.parse(readFileSync(config.auth_file, "utf8"))
const store = process.env.FIXTURE_STORE
const root = join(store, "control.json")
if (args[0] === "doctor") {
  // Like nabedra-db doctor: a read-only probe of the control object only.
  appendFileSync(join(store, "doctor.jsonl"), "{}\n")
  const mode = process.env.FIXTURE_DOCTOR
  if (mode === "fail") process.exit(1)
  const read = existsSync(root) ? "verified" : "object_absent"
  process.stdout.write(JSON.stringify({ ok: true, storage_read: read, storage_write: "unverified" }) + "\n")
  process.exit(0)
}
const channel = new Socket({ fd: Number(process.env.NABEDRA_SUPERVISOR_FD), readable: true, writable: true })
const messages = channel[Symbol.asyncIterator]()
let buffer = Buffer.alloc(0)
async function exact(length) {
  while (buffer.length < length) {
    const chunk = await messages.next()
    if (chunk.done) process.exit(1)
    buffer = Buffer.concat([buffer, chunk.value])
  }
  const result = buffer.subarray(0, length)
  buffer = buffer.subarray(length)
  return result
}
async function receive() {
  return JSON.parse((await exact((await exact(4)).readUInt32BE())).toString())
}
function send(value) {
  const bytes = Buffer.from(JSON.stringify(value))
  const prefix = Buffer.alloc(4)
  prefix.writeUInt32BE(bytes.length)
  channel.write(Buffer.concat([prefix, bytes]))
}

function explain(reason) {
  // Server-style refusal text, one unrelated line, and a token that must not leak.
  writeSync(2, `unrelated diagnostic\nnabedra-db: ${reason}\nnabedra-db: token ${auth.data_token} was configured\n`)
}

const init = await receive()
const identity = JSON.stringify([config.cluster_id, init.name, auth.admin_token, auth.data_token,
  auth.enrollment_token, config.storage, config.worker])
appendFileSync(join(store, "launches.jsonl"), JSON.stringify({ cold_start: args.includes("--cold-start") }) + "\n")
if (!existsSync(root) && existsSync(join(store, "catalog.json"))) {
  // Like the server with #198: no control state over an existing catalog.
  explain("the storage prefix holds a standalone catalog; reopen it with nabedra-db serve")
  send({ version: 1, type: "fatal", code: "incompatible_cluster" })
  await receive()
  process.exit(1)
}
if (!existsSync(root)) writeFileSync(root, identity)
else if (readFileSync(root, "utf8") !== identity) {
  explain("the storage prefix holds a different cluster, or the same cluster with other credentials")
  // Today's server reports startup_failed here; incompatible_cluster is the intended code.
  send({ version: 1, type: "fatal", code: process.env.FIXTURE_REFUSAL ?? "incompatible_cluster" })
  await receive()
  process.exit(1)
}
const ready = { version: 1, type: "prepared", cluster_id: config.cluster_id, bound_url: "http://127.0.0.1:8000", authorize_url: null }
send(ready)
await receive()
delete ready.authorize_url
send({ ...ready, type: "ready" })
await receive()
process.exit(0)
