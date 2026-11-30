import assert from "node:assert/strict"
import { execFile, spawn } from "node:child_process"
import { once } from "node:events"
import { existsSync } from "node:fs"
import { mkdir, mkdtemp, readFile, readdir, rm, stat, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { delimiter, dirname, join } from "node:path"
import { createInterface } from "node:readline"
import { test } from "node:test"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"

// DR-11/DR-13: the fixed launcher keeps its identity and uses the client's token rule.
const run = promisify(execFile)
const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url))
const storage = "s3://test-bucket/fixed/"
const dataToken = "D".repeat(43)
const shortcut = (...extra) => ["--mode", "fixed", "--storage", storage, "--region", "eu-west-1", ...extra]

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), "nabedra-ts-fixed-"))
  t.after(() => rm(root, { force: true, recursive: true }))
  const binary = join(root, "nabedra-db")
  const source = await readFile(new URL("./fixtures/fixed-store.mjs", import.meta.url))
  await writeFile(binary, Buffer.concat([Buffer.from("#!/usr/bin/env node\n"), source]), { mode: 0o700 })
  const store = join(root, "store")
  await mkdir(store)
  const env = {
    ...process.env, NABEDRA_SERVER_BINARY: binary, FIXTURE_STORE: store, NABEDRA_TOKEN: dataToken,
    PATH: dirname(process.execPath) + delimiter + (process.env.PATH ?? ""),
  }
  const directory = async (name = "app") => {
    const path = join(root, name)
    await mkdir(path, { recursive: true })
    return path
  }
  const launches = async () => existsSync(join(store, "launches.jsonl"))
    ? (await readFile(join(store, "launches.jsonl"), "utf8")).trim().split("\n") : []
  const finished = async (cwd, args, extra = {}) => {
    try {
      const { stderr } = await run(process.execPath, [cli, "database", "serve", ...args, "--local-workers", "0"],
        { cwd, env: { ...env, ...extra }, timeout: 15_000 })
      return { code: 0, stderr }
    } catch (error) {
      return { code: error.code, stderr: error.stderr }
    }
  }
  const launched = async (cwd, args, extra = {}) => {
    const child = spawn(process.execPath, [cli, "database", "serve", ...args, "--local-workers", "0"],
      { cwd, env: { ...env, ...extra }, stdio: ["ignore", "pipe", "pipe"] })
    let stderr = ""
    child.stderr.on("data", chunk => { stderr += chunk })
    const exit = once(child, "exit")
    const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]()
    const first = await lines.next()
    assert.match(first.value ?? "", /nabedra\.serve\.launched/, stderr)
    child.kill("SIGTERM")
    const [code] = await exit
    assert.equal(code, 143, stderr)
    return stderr
  }
  return { root, store, directory, launches, finished, launched }
}

test("DR-11 fixed shortcut restarts reuse the saved identity", { timeout: 60_000 }, async t => {
  const { directory, launches, launched } = await fixture(t)
  const app = await directory()
  const configPath = join(app, "nabedra-database.json")
  const authPath = join(app, "nabedra-database.auth.json")
  const stderr = await launched(app, shortcut())
  assert.match(stderr, new RegExp("saved the database setup in " + configPath))
  assert(stderr.includes("nabedra database serve --config " + configPath + " --cold-start"))
  assert(!stderr.includes(dataToken))
  for (const path of [configPath, authPath]) assert.equal((await stat(path)).mode & 0o777, 0o600)
  const config = JSON.parse(await readFile(configPath, "utf8"))
  const auth = JSON.parse(await readFile(authPath, "utf8"))
  assert.equal(config.mode, "fixed")
  assert.equal(config.auth_file, authPath)
  assert.equal(auth.data_token, dataToken)
  assert(!(await launched(app, shortcut())).includes("saved"))
  await launched(app, shortcut("--cold-start"))
  await launched(app, ["--config", "nabedra-database.json"], { NABEDRA_TOKEN: "" })
  await launched(app, shortcut(), { NABEDRA_TOKEN: "" })
  assert.deepEqual(JSON.parse(await readFile(configPath, "utf8")), config)
  assert.deepEqual(JSON.parse(await readFile(authPath, "utf8")), auth)
  assert.equal((await launches()).length, 5)
})

test("DR-11 a new setup over existing storage fails with the commands to run", { timeout: 60_000 }, async t => {
  const { store, directory, launches, finished, launched } = await fixture(t)
  await launched(await directory(), shortcut())
  const control = await readFile(join(store, "control.json"))
  const other = await directory("other")
  const count = (await launches()).length
  // The read-only doctor probe finds the control object before anything is written or launched.
  let result = await finished(other, shortcut())
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes(storage + " already holds a database. Nothing was saved."), result.stderr)
  assert(result.stderr.includes("nabedra database serve --config /path/to/nabedra-database.json"))
  assert.deepEqual(await readdir(other), [])
  assert.equal((await launches()).length, count)
  // If storage is created between the probe and the launch, the refused setup is removed.
  result = await finished(other, shortcut(), { FIXTURE_DOCTOR: "absent" })
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes(storage + " already holds a database that a new setup cannot open"), result.stderr)
  assert.deepEqual(await readdir(other), [])
  assert.deepEqual(await readFile(join(store, "control.json")), control)
  // An unreadable store saves nothing and is a runtime failure.
  result = await finished(other, shortcut(), { FIXTURE_DOCTOR: "fail" })
  assert.equal(result.code, 1, result.stderr)
  assert.match(result.stderr, /Cannot read s3:\/\/test-bucket\/fixed\/ to check for an existing database/)
  assert.deepEqual(await readdir(other), [])
  assert.equal((await launches()).length, count + 1)
  result = await finished(other, shortcut("--cold-start"))
  assert.equal(result.code, 2, result.stderr)
  assert.match(result.stderr, /--cold-start reopens an existing database/)
  assert.deepEqual(await readdir(other), [])
  assert.equal((await launches()).length, count + 1)

  // The recommended init + serve --config path reports the refusal clearly.
  await run(process.execPath, [cli, "database", "init", "--mode", "fixed", "--storage", storage,
    "--region", "eu-west-1", "--non-interactive"], { cwd: other })
  result = await finished(other, ["--config", "nabedra-database.json"])
  assert.equal(result.code, 2, result.stderr)
  assert.match(result.stderr, /The storage holds a database this setup cannot open/)
  result = await finished(other, ["--config", "nabedra-database.json"], { FIXTURE_REFUSAL: "startup_failed" })
  assert.equal(result.code, 1, result.stderr)
  assert.match(result.stderr, /server failed to start \(startup_failed\)\. If the storage already holds a database/)
})

test("DR-11 reuse refuses mismatched storage, token and threads", { timeout: 60_000 }, async t => {
  const { directory, launches, finished, launched } = await fixture(t)
  const app = await directory()
  await launched(app, shortcut())
  const count = (await launches()).length
  const cases = [
    [["--mode", "fixed", "--storage", "s3://test-bucket/other/", "--region", "eu-west-1"], {}, /belongs to a different database/],
    [shortcut(), { NABEDRA_TOKEN: "E".repeat(43) }, /NABEDRA_TOKEN does not match the data token/],
    [shortcut("--threads-per-worker", "8"), {}, /was created with --threads-per-worker 4/],
  ]
  for (const [args, env, message] of cases) {
    const result = await finished(app, args, env)
    assert.equal(result.code, 2, result.stderr)
    assert.match(result.stderr, message)
  }
  assert.equal((await launches()).length, count)
})

test("DR-13 CLI tokens follow the client bearer rule", { timeout: 60_000 }, async t => {
  const { directory, launches, finished } = await fixture(t)
  const app = await directory()
  const punctuated = "!".repeat(43) // printable, accepted before, rejected by new Database({ token })
  for (const token of [punctuated, "D".repeat(42), "D".repeat(40) + " ab", ""]) {
    const result = await finished(app, shortcut(), { NABEDRA_TOKEN: token })
    assert.equal(result.code, 2, result.stderr)
    assert.match(result.stderr, /Set NABEDRA_TOKEN/)
    assert.match(result.stderr, /43 to 4096 characters/)
    assert.deepEqual(await readdir(app), [])
  }
  const tokenFile = join(app, "data-token")
  await writeFile(tokenFile, punctuated, { mode: 0o600 })
  await assert.rejects(run(process.execPath, [cli, "database", "init", "--mode", "fixed", "--storage", storage,
    "--region", "eu-west-1", "--data-token-file", tokenFile, "--output", join(app, "db.json"), "--non-interactive"]),
  error => error.code === 2 && /The token in .* is not valid/.test(error.stderr))
  assert(!existsSync(join(app, "db.json")))
  const { example, s3Storage, validToken } = await import(new URL("../dist/cliConfig.js", import.meta.url).href)
  const authFile = join(app, "auth.json")
  await writeFile(authFile, JSON.stringify({ admin_token: "A".repeat(43), data_token: "D".repeat(42) + ",",
    enrollment_token: "E".repeat(43) }), { mode: 0o600 })
  await writeFile(join(app, "config.json"), JSON.stringify(example("fixed", s3Storage(storage, "eu-west-1"), authFile)))
  const result = await finished(app, ["--config", "config.json"])
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes("A token in " + authFile + " is not valid"), result.stderr)
  assert.deepEqual(await launches(), [])

  const { Database } = await import("nabedra/client")
  for (const token of ["A".repeat(43), "a.b_c~d+e/f-".repeat(4), "x".repeat(42) + "==", "Z".repeat(4096)]) {
    assert(validToken(token))
    new Database({ url: "http://127.0.0.1:8000", token })
  }
  for (const token of ["A".repeat(42), "Z".repeat(4097), "!".repeat(43), "A".repeat(41) + "=A", "A".repeat(43) + " ", null]) {
    assert(!validToken(token))
  }
})
