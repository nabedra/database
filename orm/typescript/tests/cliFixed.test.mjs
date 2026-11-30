import assert from "node:assert/strict"
import { execFile, spawn } from "node:child_process"
import { once } from "node:events"
import { existsSync } from "node:fs"
import { chmod, mkdir, mkdtemp, readFile, readdir, rm, unlink, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import { delimiter, dirname, join } from "node:path"
import { createInterface } from "node:readline"
import { test } from "node:test"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"

// DR-11/DR-13: the fixed shortcut never creates a database and restarts safely.
// The fixture's doctor sees only the control object, like nabedra-db doctor.
const run = promisify(execFile)
const { version } = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"))
const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url))
const storage = "s3://test-bucket/fixed/"
const shortcut = (...extra) => ["serve", "--mode", "fixed", "--storage", storage, "--region", "eu-west-1", ...extra]

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), "nabedra-ts-fixed-"))
  t.after(() => rm(root, { force: true, recursive: true }))
  const binary = join(root, "nabedra-db")
  // The CLI accepts only a server with its own major.minor; report the package version.
  const source = Buffer.from((await readFile(new URL("./fixtures/fixed-store.mjs", import.meta.url), "utf8"))
    .replace("nabedra-db 0.1.1 olap", `nabedra-db ${version} olap`))
  await writeFile(binary, Buffer.concat([Buffer.from("#!/usr/bin/env node\n"), source]), { mode: 0o700 })
  const store = join(root, "store")
  await mkdir(store)
  const env = {
    ...process.env, NABEDRA_SERVER_BINARY: binary, FIXTURE_STORE: store,
    PATH: dirname(process.execPath) + delimiter + (process.env.PATH ?? ""),
  }
  delete env.NABEDRA_TOKEN
  const directory = async (name = "app") => {
    const path = join(root, name)
    await mkdir(path, { recursive: true })
    return path
  }
  const count = async (name = "launches") => existsSync(join(store, name + ".jsonl"))
    ? (await readFile(join(store, name + ".jsonl"), "utf8")).trim().split("\n").length : 0
  const snapshot = async () => Object.fromEntries(await Promise.all((await readdir(store))
    .filter(name => !name.endsWith(".jsonl")).map(async name => [name, await readFile(join(store, name), "utf8")])))
  const args = list => list[0] === "serve" ? [...list, "--local-workers", "0"] : list
  const finished = async (cwd, list, extra = {}) => {
    try {
      const { stdout, stderr } = await run(process.execPath, [cli, "database", ...args(list)],
        { cwd, env: { ...env, ...extra }, timeout: 15_000 })
      return { code: 0, stdout, stderr }
    } catch (error) {
      return { code: error.code, stdout: error.stdout, stderr: error.stderr }
    }
  }
  const launched = async (cwd, list) => {
    const child = spawn(process.execPath, [cli, "database", ...args(list)],
      { cwd, env, stdio: ["ignore", "pipe", "pipe"] })
    let stderr = ""
    child.stderr.on("data", chunk => { stderr += chunk })
    const exit = once(child, "exit")
    const first = await createInterface({ input: child.stdout })[Symbol.asyncIterator]().next()
    if (!/nabedra\.serve\.launched/.test(first.value ?? "")) {
      child.kill("SIGKILL")
      await exit
      assert.fail(stderr)
    }
    child.kill("SIGTERM")
    const [code] = await exit
    assert.equal(code, 143, stderr)
  }
  const init = async (cwd, ...extra) => {
    const result = await finished(cwd, ["init", "--mode", "fixed", "--storage", storage, "--region", "eu-west-1",
      "--non-interactive", ...extra])
    assert.equal(result.code, 0, result.stderr)
    return JSON.parse(result.stdout)
  }
  return { store, directory, count, snapshot, finished, launched, init }
}

test("DR-11 a fresh directory never creates a database, even on a native prefix", { timeout: 60_000 }, async t => {
  const { store, directory, count, snapshot, finished } = await fixture(t)
  // Native prefix: a catalog without a control object, which doctor cannot see.
  await writeFile(join(store, "catalog.json"), "{\"native\":true}")
  for (const prefix of ["native", "managed"]) {
    if (prefix === "managed") await writeFile(join(store, "control.json"), "{\"managed\":true}")
    const before = await snapshot()
    for (const extra of [[], ["--cold-start"], ["--cluster-name", "Retained"]]) {
      const app = await directory("fresh")
      const result = await finished(app, shortcut(...extra))
      assert.equal(result.code, 2, result.stderr)
      assert(result.stderr.includes(`There is no nabedra-database.json in ${app}`), result.stderr)
      assert(result.stderr.includes(`nabedra database init --mode fixed --storage ${storage} --region eu-west-1 --non-interactive`))
      assert(result.stderr.includes(" and then: nabedra database serve --config nabedra-database.json"), result.stderr)
      if (extra[0] === "--cluster-name") assert(result.stderr.includes("--cluster-name Retained"))
      assert.deepEqual(await readdir(app), [])
    }
    assert.deepEqual(await snapshot(), before)
  }
  assert.deepEqual([await count(), await count("doctor")], [0, 0])
})

test("DR-11 a restart after shutdown needs an explicit cold start", { timeout: 60_000 }, async t => {
  const { directory, count, finished, launched, init } = await fixture(t)
  const app = await directory()
  const files = await init(app)
  const before = [await readFile(files.config), await readFile(files.auth_file)]
  const start = `nabedra database serve --config ${join(app, "nabedra-database.json")}`
  let result = await finished(app, shortcut("--cold-start"))
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes(`has not run yet, so --cold-start does not apply. Start it with: ${start}`), result.stderr)
  assert.equal(await count(), 0)
  await launched(app, shortcut())
  result = await finished(app, shortcut())
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes("A restart needs --cold-start, which fences any server still using this storage. "
    + `Once its previous server has stopped, start it with: ${start} --cold-start`), result.stderr)
  assert.equal(await count(), 1)
  await launched(app, shortcut("--cold-start"))
  await launched(app, ["serve", "--config", "nabedra-database.json", "--cold-start"])
  assert.equal(await count(), 3)
  assert.deepEqual([await readFile(files.config), await readFile(files.auth_file)], before)
})

test("DR-11 an init-only setup over a native prefix is refused", { timeout: 60_000 }, async t => {
  const { store, directory, count, snapshot, finished, init } = await fixture(t)
  const app = await directory()
  await init(app)
  await writeFile(join(store, "catalog.json"), "{\"native\":true}")
  const before = await snapshot()
  let result = await finished(app, shortcut())
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes(`${storage} already holds data that this new setup cannot open, for example a `
    + "database served by nabedra-db serve. The server refused it."), result.stderr)
  assert.deepEqual([await snapshot(), await count()], [before, 1])
  assert(existsSync(join(app, "nabedra-database.json")))
  result = await finished(app, ["serve", "--config", "nabedra-database.json"])
  assert.equal(result.code, 2, result.stderr)
  assert.match(result.stderr, /A prefix served by nabedra-db serve opens only with nabedra-db serve/)
  assert.deepEqual(await snapshot(), before)
  assert(result.stderr.includes("nabedra-db: the storage prefix holds a standalone catalog; reopen it with nabedra-db serve\n"))
})

test("DR-11 the wrong-directory recovery command runs from the original directory", { timeout: 60_000 }, async t => {
  const { directory, count, finished, launched, init } = await fixture(t)
  const app = await directory()
  await init(app)
  await launched(app, shortcut("--cluster-name", "Retained"))
  const result = await finished(await directory("elsewhere"), shortcut("--cluster-name", "Retained"))
  assert.equal(result.code, 2, result.stderr)
  const command = /its nabedra-database\.json and run: (.*?) \(only once/.exec(result.stderr)[1]
  assert.equal(command, "nabedra database serve --config nabedra-database.json --cluster-name Retained --cold-start")
  await launched(app, command.split(" ").slice(2))
  assert.equal(await count(), 2)
})

test("DR-11 the restart command keeps the cluster name", { timeout: 60_000 }, async t => {
  const { directory, finished, launched, init } = await fixture(t)
  const app = await directory()
  await init(app)
  await launched(app, shortcut("--cluster-name", "Retained"))
  const result = await finished(app, shortcut("--cluster-name", "Retained"))
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes(`${join(app, "nabedra-database.json")} --cluster-name Retained --cold-start`), result.stderr)
  await launched(app, shortcut("--cluster-name", "Retained", "--cold-start"))
})

test("DR-11 reuse refuses mismatched settings and unreadable storage", { timeout: 60_000 }, async t => {
  const { directory, count, finished, init } = await fixture(t)
  const app = await directory()
  await init(app)
  const cases = [
    [["serve", "--mode", "fixed", "--storage", "s3://test-bucket/other/", "--region", "eu-west-1"], {}, 2, /belongs to a different database/],
    [shortcut(), { NABEDRA_TOKEN: "E".repeat(43) }, 2, /NABEDRA_TOKEN does not match the data token/],
    [shortcut("--threads-per-worker", "8"), {}, 2, /was created with --threads-per-worker 4/],
    [shortcut(), { FIXTURE_DOCTOR: "fail" }, 1, /Cannot read s3:\/\/test-bucket\/fixed\/ to check the database/],
  ]
  for (const [list, env, code, message] of cases) {
    const result = await finished(app, list, env)
    assert.equal(result.code, code, result.stderr)
    assert.match(result.stderr, message)
  }
  assert.equal(await count(), 0)
})

test("DR-11 serve --config reports refusals", { timeout: 60_000 }, async t => {
  const { directory, finished, launched, init } = await fixture(t)
  const app = await directory()
  await launched(app, ["serve", "--config", (await init(app)).config])
  const other = await directory("other")
  await init(other)
  let result = await finished(other, ["serve", "--config", "nabedra-database.json"])
  assert.equal(result.code, 2, result.stderr)
  assert.match(result.stderr, /The storage holds a database this setup cannot open/)
  result = await finished(other, ["serve", "--config", "nabedra-database.json"], { FIXTURE_REFUSAL: "startup_failed" })
  assert.equal(result.code, 1, result.stderr)
  assert.match(result.stderr, /server failed to start \(startup_failed\)\. If the storage already holds a database/)
  // The server's own reason comes first, verbatim, without unrelated lines or tokens.
  const token = JSON.parse(await readFile(join(other, "nabedra-database.auth.json"), "utf8")).data_token
  assert(result.stderr.startsWith("nabedra-db: the storage prefix holds a different cluster, or the same cluster "
    + "with other credentials\nnabedra-db: token <redacted> was configured\nnabedra: the server failed"), result.stderr)
  assert(!result.stderr.includes(token))
  assert(!result.stderr.includes("unrelated diagnostic"))
})

test("DR-11 auth file errors name the file", { timeout: 60_000 }, async t => {
  const { directory, count, finished, init } = await fixture(t)
  const app = await directory()
  const auth = (await init(app)).auth_file
  const original = await readFile(auth)
  const restore = "Restore the original auth file from this database's first setup"
  await chmod(auth, 0o644)
  let result = await finished(app, shortcut())
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes(`The auth file ${auth} is readable by other users. Run: chmod 600 ${auth}`), result.stderr)
  await unlink(auth)
  result = await finished(app, ["serve", "--config", "nabedra-database.json"])
  assert(result.stderr.includes(`The auth file ${auth} is missing. ${restore}`), result.stderr)
  await writeFile(auth, original.subarray(0, original.length - 5), { mode: 0o600 })
  result = await finished(app, ["doctor", "--config", "nabedra-database.json"])
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes(`The auth file ${auth} is not a valid auth file. ${restore}`), result.stderr)
  const record = JSON.parse(original)
  await writeFile(auth, JSON.stringify({ ...record, data_token: "!".repeat(43) }), { mode: 0o600 })
  result = await finished(app, ["doctor", "--config", "nabedra-database.json"])
  assert.equal(result.code, 2, result.stderr)
  assert(result.stderr.includes(`A token in ${auth} is not valid. A token is 43 to 4096`), result.stderr)
  assert(result.stderr.includes(restore), result.stderr)
  assert.equal(await count(), 0)
})

test("DR-13 token files follow the client bearer rule", { timeout: 60_000 }, async t => {
  const { directory, finished } = await fixture(t)
  const app = await directory()
  const cases = [
    ["crlf", Buffer.from("V".repeat(4096) + "\r\n"), true], ["lf", Buffer.from("W".repeat(43) + "\n"), true],
    ["separator", Buffer.from("X".repeat(43) + "\x1c"), false], ["space", Buffer.from("Y".repeat(43) + " \n"), false],
    ["utf8", Buffer.from("Z".repeat(42) + "é"), false], ["long", Buffer.from("L".repeat(4097) + "\n"), false],
    ["punctuation", Buffer.from("!".repeat(43)), false],
  ]
  for (const [name, data, ok] of cases) {
    const tokenFile = join(app, name + ".token")
    await writeFile(tokenFile, data, { mode: 0o600 })
    const result = await finished(app, ["init", "--mode", "fixed", "--storage", storage, "--region", "eu-west-1",
      "--data-token-file", tokenFile, "--output", join(app, name + ".json"), "--non-interactive"])
    assert.equal(result.code, ok ? 0 : 2, name + ": " + result.stderr)
    if (ok) {
      const saved = JSON.parse(await readFile(join(app, name + ".auth.json"), "utf8")).data_token
      assert.equal(saved, data.toString().replace(/\r?\n$/, ""))
    } else {
      assert(result.stderr.includes(`The token in ${tokenFile} is not valid. A token is 43 to 4096`), name + ": " + result.stderr)
      assert(!existsSync(join(app, name + ".json")))
    }
  }
  const { validToken } = await import(new URL("../dist/cliConfig.js", import.meta.url).href)
  const { Database } = await import("nabedra/client")
  for (const token of ["A".repeat(43), "a.b_c~d+e/f-".repeat(4), "x".repeat(42) + "==", "Z".repeat(4096)]) {
    assert(validToken(token))
    new Database({ url: "http://127.0.0.1:8000", token })
  }
  for (const token of ["A".repeat(42), "Z".repeat(4097), "!".repeat(43), "A".repeat(41) + "=A", "A".repeat(43) + " ", null]) {
    assert(!validToken(token))
  }
})
