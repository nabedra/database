import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { existsSync } from "node:fs"
import { mkdtemp, readFile, stat, rm, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { fileURLToPath } from "node:url"
import { test } from "node:test"
import { promisify } from "node:util"

const run = promisify(execFile)
const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url))
const { version } = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"))
const [major, minor] = version.split(".").map(Number)
const server = `${major}.${minor}.17`

test("CLI preserves grouped commands, version output and protected init", async t => {
  const directory = await mkdtemp(join(tmpdir(), "nabedra-typescript-cli-"))
  t.after(() => rm(directory, { force: true, recursive: true }))
  const binary = join(directory, "nabedra-db")
  await writeFile(binary, `#!/bin/sh\nprintf 'nabedra-db ${server} oltp\\n'\n`, { mode: 0o700 })
  const options = { cwd: directory, env: { ...process.env, NABEDRA_SERVER_BINARY: binary } }
  const launch = async (...args) => run(process.execPath, [cli, ...args], options)
  for (const flags of [["--version", "--json"], ["database", "--version", "--json"]]) {
    assert.deepEqual(JSON.parse((await launch(...flags)).stdout),
      { cli: version, binary: server, config: 2, protocol: 1 })
  }
  for (const command of ["init", "serve", "doctor", "worker", "cluster"]) {
    assert.match((await launch("database", command, "--help")).stdout, new RegExp("database " + command))
  }
  await assert.rejects(launch("init"), { code: 2 })
  const args = ["database", "init", "--mode", "fixed", "--storage", "s3://fixture-bucket/checks/",
    "--region", "us-east-1", "--non-interactive", "--threads-per-worker", "3"]
  const { config, auth_file: auth } = JSON.parse((await launch(...args)).stdout)
  const configBytes = await readFile(config)
  // Only the threads are a limit: more memory than a machine has.
  assert.deepEqual(JSON.parse(configBytes).worker.resources, { max_threads: 3, memory_limit_bytes: 2 ** 50,
    task_memory_limit_bytes: 2 ** 30, control_memory_reserve_bytes: 256 * 2 ** 20 })
  assert.notEqual(JSON.parse(configBytes).auth_file, "")
  const credentials = Object.values(JSON.parse(await readFile(auth)))
  assert.equal(new Set(credentials).size, 3)
  assert(credentials.every(token => token.length === 43))
  for (const path of [config, auth]) assert.equal((await stat(path)).mode & 0o777, 0o600)
  await assert.rejects(launch(...args), { code: 2 })
  assert.deepEqual(await readFile(config), configBytes)
  const doctor = await launch("database", "--json", "doctor", "--config", config)
  assert.equal(doctor.stdout.trim(), `nabedra-db ${server} oltp`)
  // REL2 through the public CLI: the same major.minor with any patch or -rc.N, in every banner form.
  for (const [banner, accepted] of [
    [`${major}.${minor}.0`, `${major}.${minor}.0`], [`${major}.${minor}.9 olap`, `${major}.${minor}.9`],
    [`${major}.${minor}.0-rc.1 oltp`, `${major}.${minor}.0-rc.1`],
  ]) {
    await writeFile(binary, `#!/bin/sh\nprintf 'nabedra-db ${banner}\\n'\n`, { mode: 0o700 })
    assert.equal(JSON.parse((await launch("--version", "--json")).stdout).binary, accepted)
  }
  const previous = minor > 0 ? `${major}.${minor - 1}.9` : `${major - 1}.9.9`
  for (const banner of [previous, `${major}.${minor + 1}.0`, `${major + 1}.${minor}.0`, `${server} hybrid`,
    `${major}.${minor}`, `${major}.${minor}.0-beta.1`, `${major}.${minor}.01`]) {
    await writeFile(binary, `#!/bin/sh\nprintf 'nabedra-db ${banner}\\n'\n`, { mode: 0o700 })
    await assert.rejects(launch("--version", "--json"), { code: 1 }, banner)
  }
})

test("serve resource overrides always give a valid config", async t => {
  const directory = await mkdtemp(join(tmpdir(), "nabedra-typescript-resources-"))
  t.after(() => rm(directory, { force: true, recursive: true }))
  // The fake server records the API config it receives, then refuses to start.
  const binary = join(directory, "nabedra-db")
  await writeFile(binary, `#!/bin/sh\n[ "$1" = --version ] && { printf 'nabedra-db ${server} olap\\n'; exit 0; }\n`
    + "cp \"$3\" \"$CAPTURE\"\nexit 7\n", { mode: 0o700 })
  const { example, s3Storage, validate } = await import(new URL("../dist/cliConfig.js", import.meta.url).href)
  const auth = join(directory, "auth.json")
  await writeFile(auth, JSON.stringify({ admin_token: "A".repeat(43), data_token: "B".repeat(43),
    enrollment_token: "C".repeat(43) }), { mode: 0o600 })
  const base = example("fixed", s3Storage("s3://test-bucket/db/", "eu-west-1"), auth)
  // A valid config with a 2 GiB queue and no resources block (PR #203 review).
  const execution = { max_workers_per_request: 4, max_pending_requests: 64, max_queue_bytes_per_replica: 2 * 2 ** 30,
    max_retained_result_bytes_per_worker: 64 * 2 ** 20, result_retention_ms: 60000,
    queue_replication: "all_ready_workers", queue_lifetime: "live_cluster", partition_size: "64 MiB" }
  base.worker.execution = execution
  // The server runs a machine of OLAP from the file itself, so that only an OLTP config changes.
  const oltp = { version: 1, engine: "oltp", bind: "127.0.0.1:0", database: "app", auth_file: auth,
    topology: { mode: "local", data_dir: join(directory, "data") }, worker: { execution } }
  const memory = { max_threads: 2, memory_limit_bytes: 4 * 2 ** 30, task_memory_limit_bytes: 2 ** 30,
    control_memory_reserve_bytes: 256 * 2 ** 20 }
  const fallback = { memory_limit_bytes: 8 * 2 ** 30, task_memory_limit_bytes: 512 * 2 ** 20,
    control_memory_reserve_bytes: 256 * 2 ** 20 }
  const cases = [["neither", undefined, [], undefined],
    ["threads only", undefined, ["--threads-per-worker", "3"], { max_threads: 3, ...fallback }],
    ["memory only", memory, [], memory],
    ["both", memory, ["--threads-per-worker", "6"], { ...memory, max_threads: 6 }]]
  for (const [name, resources, flags, expected] of cases) {
    const config = structuredClone(oltp)
    if (resources) config.worker.resources = { ...resources }
    validate(config)
    const path = join(directory, name.replace(" ", "-") + ".json")
    const capture = join(directory, name.replace(" ", "-") + ".api.json")
    await writeFile(path, JSON.stringify(config))
    await run(process.execPath, [cli, "database", "serve", "--config", path, ...flags],
      { cwd: directory, env: { ...process.env, NABEDRA_SERVER_BINARY: binary, CAPTURE: capture } }).catch(() => {})
    const actual = JSON.parse(await readFile(capture, "utf8"))
    validate(actual)
    assert.deepEqual(actual.worker.resources, expected, name)
  }
  // The CLI applies the server's memory rule and says what to change.
  const small = structuredClone(base)
  small.worker.resources = { ...memory, memory_limit_bytes: 3 * 2 ** 30 }
  assert.throws(() => validate(small), /queue, retained results, control reserve and one task need/)
  await writeFile(join(directory, "small.json"), JSON.stringify(small))
  const capture = join(directory, "small.api.json")
  await assert.rejects(run(process.execPath, [cli, "database", "serve", "--config", join(directory, "small.json")],
    { cwd: directory, env: { ...process.env, NABEDRA_SERVER_BINARY: binary, CAPTURE: capture } }),
  error => error.code === 2 && error.stderr.includes("nabedra: worker.resources.memory_limit_bytes is 3221225472"))
  assert(!existsSync(capture))
  // The same words in both languages: the server has these commands.
  await writeFile(binary, `#!/bin/sh\n[ "$1" = --version ] && { printf 'nabedra-db ${server} olap\\n'; exit 0; }\n`
    + "echo \"$@\"\nexit 23\n", { mode: 0o700 })
  await writeFile(join(directory, "nabedra-database.json"), JSON.stringify(base))
  const config = join(directory, "nabedra-database.json")
  for (const [given, expected] of [
    [["serve", "--cold-start", "--cluster-name", "MeshDB"], `serve --config ${config} --cluster-name MeshDB --cold-start`],
    [["invite", "--reusable", "--until", "2030-01-31"]], [["join", "10.0.0.1:8000", "--token-stdin"]],
    [["machines", "--json"]], [["leave"]]]) {
    await assert.rejects(run(process.execPath, [cli, "database", ...given],
      { cwd: directory, env: { ...process.env, NABEDRA_SERVER_BINARY: binary } }),
    error => error.code === 23 && error.stdout === `machine ${expected ?? given.join(" ")}\n`, given[0])
  }
})
