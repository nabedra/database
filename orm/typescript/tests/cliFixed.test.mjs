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

// What the CLI says when a database, its settings or its auth file are not as they were.
const run = promisify(execFile)
const { version } = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"))
const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url))
const storage = "s3://test-bucket/fixed/"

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
  const finished = async (cwd, list, extra = {}) => {
    try {
      const { stdout, stderr } = await run(process.execPath, [cli, "database", ...list],
        { cwd, env: { ...env, ...extra }, timeout: 15_000 })
      return { code: 0, stdout, stderr }
    } catch (error) {
      return { code: error.code, stdout: error.stdout, stderr: error.stderr }
    }
  }
  const launched = async (cwd, list) => {
    const child = spawn(process.execPath, [cli, "database", ...list],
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
  /** An OLTP database, whose API process the CLI itself looks after. */
  const oltp = async cwd => {
    const { config } = await init(cwd)
    await writeFile(config, JSON.stringify({ version: 1, engine: "oltp", bind: "127.0.0.1:0", database: "app",
      auth_file: "nabedra-database.auth.json", topology: { mode: "local", data_dir: "data" } }))
  }
  return { directory, count, finished, launched, init, oltp }
}

test("serve without a database says what to do", { timeout: 60_000 }, async t => {
  const { directory, count, finished } = await fixture(t)
  const app = await directory("fresh")
  for (const extra of [[], ["--cold-start"], ["--cluster-name", "Retained"]]) {
    const result = await finished(app, ["serve", ...extra])
    assert.equal(result.code, 2, result.stderr)
    assert.match(result.stderr, /There is no nabedra-database\.json here\..*nabedra database init/)
    assert.deepEqual(await readdir(app), [])
  }
  assert.equal(await count(), 0)
})

test("DR-11 serve --config reports refusals", { timeout: 60_000 }, async t => {
  const { directory, finished, launched, oltp } = await fixture(t)
  const app = await directory()
  await oltp(app)
  await launched(app, ["serve"])
  const other = await directory("other")
  await oltp(other)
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
  let result = await finished(app, ["serve"])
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
