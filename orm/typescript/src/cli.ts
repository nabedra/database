#!/usr/bin/env node
import { spawn, spawnSync, type ChildProcess } from "node:child_process"
import { randomBytes, randomUUID } from "node:crypto"
import { once } from "node:events"
import { existsSync, mkdtempSync, realpathSync, rmSync, statSync, unlinkSync } from "node:fs"
import { createServer } from "node:net"
import { constants, tmpdir } from "node:os"
import { dirname, extname, join, resolve } from "node:path"
import { createInterface } from "node:readline/promises"
import { fileURLToPath } from "node:url"
import { parseArgs, type ParseArgsConfig } from "node:util"
import { binaryVersion, resolveServerBinary } from "./binary.js"
import { ControlTransport } from "./controlTransport.js"
import { ConfigError, IncompatibleCluster, SetupError, example, fallbackResources, fields, load, origin,
  protectedWrite, readFile, readJson, resolvePaths, s3Storage, tokenFormat, validToken, validate } from "./cliConfig.js"
import { NabedraError, ValidationError } from "./errors.js"
import { superviseApi } from "./serveProcess.js"
import { encodeJson, isJsonObject, type JsonObject } from "./transport.js"
import { validateIdentifier } from "./validation.js"

const configName = "nabedra-database.json"
const cliVersion = "0.5.1"
const binaryFailure = "Cannot launch compatible nabedra-db. Set NABEDRA_SERVER_BINARY to an executable file path or put nabedra-db on PATH."
const startupFailed = "nabedra: the server failed to start (startup_failed). If the storage already holds a "
  + "database, use the config and auth file from its first launch, unchanged. After a full stop, add --cold-start."
const tokenKeys = ["admin_token", "data_token", "enrollment_token"] as const
const signaled = ["SIGINT", "SIGTERM"] as const
const commandNames = ["init", "serve", "doctor", "worker", "cluster"] as const
type Command = typeof commandNames[number]
type Auth = Record<typeof tokenKeys[number], string>
type Values = Record<string, string | boolean | (string | boolean)[] | undefined>

function options(strings: readonly string[], booleans: readonly string[] = []): NonNullable<ParseArgsConfig["options"]> {
  return Object.fromEntries([
    ...strings.map(key => [key, { type: "string" }]),
    ...booleans.map(key => [key, { type: "boolean" }]),
  ])
}

const commandOptions: Record<Command, NonNullable<ParseArgsConfig["options"]>> = {
  init: options(["mode", "storage", "control-storage", "region", "auth-file", "output", "threads-per-worker",
    "data-token-file", "admin-token-file", "enrollment-token-file"], ["non-interactive"]),
  serve: options(["cluster-name", "config", "mode", "storage", "region", "local-workers", "threads-per-worker"], ["cold-start"]),
  doctor: options(["config"], ["json"]),
  worker: options(["bootstrap"]),
  cluster: options(["url", "admin-token-file", "ca-file"], ["json"]),
}

function string(values: Values, key: string): string | undefined {
  return typeof values[key] === "string" ? values[key] : undefined
}

function required(values: Values, key: string): string {
  const value = string(values, key)
  if (!value) throw new ConfigError("Missing argument")
  return value
}

function count(value: string | undefined, defaultValue: number, minimum: number, maximum: number): number {
  if (value === undefined) return defaultValue
  const parsed = Number(value)
  if (!/^[+-]?\d+(?![\s\S])/.test(value.trim()) || parsed < minimum || parsed > maximum) {
    throw new ConfigError("Invalid count")
  }
  return parsed
}

function token(value: unknown, message: string, suffix = ""): string {
  if (!validToken(value)) throw new SetupError(message + " " + tokenFormat + (suffix ? "." + suffix : ""))
  return value
}

function readToken(path: string, key?: keyof Auth): string {
  const message = `The token in ${path} is not valid.`
  let bytes = readFile(path, { secret: true, limit: 16_384 })
  const text = bytes.toString("latin1")
  if (key && text.trimStart().startsWith("{")) {
    return token(fields(readJson(path, true), tokenKeys)[key], message)
  }
  // Only a final line ending is removed; other bytes are part of the token.
  if (text.endsWith("\r\n")) bytes = bytes.subarray(0, bytes.length - 2)
  else if (text.endsWith("\n")) bytes = bytes.subarray(0, bytes.length - 1)
  if (bytes.some(byte => byte > 127)) throw new SetupError(message + " " + tokenFormat)
  return token(bytes.toString("ascii"), message)
}

function auth(config: JsonObject): Auth {
  const path = String(config.auth_file)
  const restore = " Restore the original auth file from this database's first setup. A new file with "
    + "new tokens cannot open a database that has already run."
  let mode: number
  try {
    mode = statSync(path).mode
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      throw new SetupError(`The auth file ${path} is missing.` + restore)
    }
    throw error
  }
  if (mode & 0o077) throw new SetupError(`The auth file ${path} is readable by other users. Run: chmod 600 ${shellQuote(path)}`)
  let record: JsonObject
  try {
    record = fields(readJson(path, true), tokenKeys)
  } catch (error) {
    if (error instanceof ConfigError || (error as NodeJS.ErrnoException).code !== undefined) {
      throw new SetupError(`The auth file ${path} is not a valid auth file.` + restore)
    }
    throw error
  }
  const parsed = Object.fromEntries(tokenKeys.map(key =>
    [key, token(record[key], `A token in ${path} is not valid.`, restore)])) as Auth
  if (new Set(Object.values(parsed)).size !== 3) {
    throw new SetupError(`The admin, data and enrollment tokens in ${path} must differ.` + restore)
  }
  return parsed
}

/** Writes new auth material, then the config that names it. */
function writeSetup(output: string, authFile: string, config: JsonObject, credentials?: Auth): void {
  if (credentials) protectedWrite(authFile, credentials)
  try {
    protectedWrite(output, config)
  } catch (error) {
    if (credentials) unlinkSync(authFile)
    throw error
  }
}

function shellQuote(value: string): string {
  return /^[A-Za-z0-9_./:@%+=-]+$/.test(value) ? value : "'" + value.replaceAll("'", "'\\''") + "'"
}

function printJson(value: unknown, pretty = false): void {
  if (!pretty) {
    process.stdout.write(encodeJson(value).toString("utf8") + "\n")
    return
  }
  const json = JSON as typeof JSON & { rawJSON(value: string): object }
  process.stdout.write(JSON.stringify(value, (_, item: unknown) =>
    typeof item === "bigint" ? json.rawJSON(item.toString()) : item, 2) + "\n")
}

async function init(values: Values): Promise<number> {
  const interactive = !values["non-interactive"] && process.stdin.isTTY
    ? createInterface({ input: process.stdin, output: process.stdout }) : undefined
  const ask = async (key: string, prompt: string): Promise<string> => {
    const value = string(values, key)
    if (value) return value
    if (!interactive) throw new ConfigError("Missing settings")
    return (await interactive.question(prompt + ": ")).trim()
  }
  try {
    const mode = await ask("mode", "Mode (fixed/serverless)")
    if ((mode !== "fixed" && mode !== "serverless")
      || (mode === "fixed" && values["control-storage"]) || (mode === "serverless" && values.storage)) {
      throw new ConfigError("Invalid mode or storage")
    }
    const storage = s3Storage(await ask(mode === "fixed" ? "storage" : "control-storage", "S3 storage URI"),
      await ask("region", "AWS region"))
    const output = resolve(string(values, "output") ?? configName)
    const authFlag = string(values, "auth-file")
    const extension = extname(output)
    const authFile = authFlag ? resolve(authFlag) : output.slice(0, output.length - extension.length) + ".auth.json"
    if (existsSync(output) || (!authFlag && existsSync(authFile))) throw new ConfigError("Refusing to overwrite configuration or credentials")
    const config = validate(example(mode, storage, authFile, count(string(values, "threads-per-worker"), 4, 1, 256)))
    const flags = ["admin-token-file", "data-token-file", "enrollment-token-file"]
    let credentials: Auth | undefined
    if (authFlag) {
      if (flags.some(flag => values[flag])) throw new ConfigError("Use auth-file or individual token files")
      auth(config)
    } else {
      credentials = Object.fromEntries(tokenKeys.map((key, index) => {
        const path = string(values, flags[index])
        return [key, path ? readToken(path) : randomBytes(32).toString("base64url")]
      })) as Auth
      if (new Set(Object.values(credentials)).size !== 3) throw new ConfigError("Admin, data and enrollment tokens must differ")
    }
    writeSetup(output, authFile, config, credentials)
    printJson({ config: output, auth_file: authFile })
    return 0
  } finally {
    interactive?.close()
  }
}

async function ephemeralPort(): Promise<number> {
  const server = createServer()
  server.listen(0, "127.0.0.1")
  await once(server, "listening")
  const address = server.address()
  server.close()
  await once(server, "close")
  if (address === null || typeof address === "string") throw new Error("Worker port unavailable")
  return address.port
}

function observe(child: ChildProcess): Promise<{ code: number; signal: NodeJS.Signals | null }> {
  return new Promise(resolve => {
    child.once("close", (code, signal) => resolve({ code: code ?? 1, signal }))
    child.once("error", () => resolve({ code: 1, signal: null }))
  })
}

async function supervise(binary: string, config: JsonObject, workers: number, name: string, coldStart: boolean): Promise<number> {
  const embeddedOltp = config.engine === "oltp"
  if (embeddedOltp && workers !== 1) throw new ConfigError("OLTP local-workers must be 1")
  const credentials = auth(config)
  const directory = mkdtempSync(join(tmpdir(), "nabedra-"))
  const path = join(directory, "api.json")
  const children: { process: ChildProcess; exited: ReturnType<typeof observe> }[] = []
  const workerFailure = new AbortController()
  let workerExit: number | undefined
  let stopping = false
  const diagnostics: Buffer[] = []
  let diagnosticBytes = 0
  try {
    protectedWrite(path, config)
    const state = await superviseApi(path, {
      version: 1, type: "init", name,
      initial_policy: { mode: "fixed", desired: workers, min_nodes: workers, max_nodes: workers },
      provisioning: "external", bridge: null,
    }, {
      binary, coldStart, announcement: "nabedra.serve.launched", failureSignal: workerFailure.signal,
      onDiagnostics(chunk) {
        if (diagnosticBytes < 1 << 20) diagnostics.push(chunk.subarray(0, (1 << 20) - diagnosticBytes))
        diagnosticBytes += chunk.length
      },
      async onReady() {
        for (let index = 0; index < (embeddedOltp ? 0 : workers); ++index) {
          const id = randomUUID()
          const bind = "127.0.0.1:" + await ephemeralPort()
          const file = join(directory, id + ".json")
          protectedWrite(file, {
            ...(config.worker as JsonObject),
            version: config.version,
            ...(config.version === 2 ? { mode: config.mode } : {}),
            cluster_id: config.cluster_id, node_id: id, request_id: null, api_urls: config.api_urls,
            storage: config.storage, enrollment_token: credentials.enrollment_token, tls: config.tls,
            listen: bind, advertise_url: `${config.tls ? "https" : "http"}://${bind}`,
          })
          const child = spawn(binary, ["worker", "--bootstrap", file], { stdio: "ignore", detached: true })
          const exited = observe(child)
          children.push({ process: child, exited })
          void exited.then(({ code }) => {
            if (!stopping) {
              workerExit ??= code || 1
              workerFailure.abort()
            }
          })
        }
      },
      async onStop(signal) {
        stopping = true
        const lifecycle = config.lifecycle
        const drain = isJsonObject(lifecycle) ? Number(lifecycle.drain_ms ?? 300_000) : 300_000
        await drainChildren(children, signal ?? "SIGTERM", drain)
      },
    })
    return state.signal ? 128 + constants.signals[state.signal] : workerExit ?? 0
  } catch (error) {
    if (workerExit !== undefined) return workerExit
    if (error instanceof NabedraError && (error.code === "incompatible_cluster" || error.code === "startup_failed")) {
      for (const line of serverReason(Buffer.concat(diagnostics), credentials)) process.stderr.write(line + "\n")
    }
    if (error instanceof NabedraError && error.code === "incompatible_cluster") throw new IncompatibleCluster()
    if (error instanceof NabedraError && error.code === "startup_failed") {
      process.stderr.write(startupFailed + "\n")
      return 1
    }
    throw error
  } finally {
    stopping = true
    await drainChildren(children, "SIGKILL", 1_000)
    rmSync(directory, { recursive: true, force: true })
  }
}

/** The server's own `nabedra-db: ...` refusal lines, with any token redacted; the last `limit` of them. */
function serverReason(data: Buffer, credentials: Auth, limit = 8): string[] {
  const secrets = [...Object.values(credentials), process.env.NABEDRA_TOKEN ?? ""].filter(secret => secret.length >= 8)
  return data.toString("utf8").split(/\r?\n/).filter(line => line.startsWith("nabedra-db: ")).map(line => {
    for (const secret of secrets) line = line.replaceAll(secret, "<redacted>")
    // Like Python's str.isprintable: drop control, format and separator characters except space.
    return line.replace(/(?! )[\p{C}\p{Z}]/gu, "").slice(0, 2000)
  }).slice(-limit)
}

async function drainChildren(children: { process: ChildProcess; exited: ReturnType<typeof observe> }[],
  signal: NodeJS.Signals, milliseconds: number): Promise<void> {
  for (const child of children) child.process.kill(signal)
  const kill = setTimeout(() => {
    for (const child of children) child.process.kill("SIGKILL")
  }, Math.min(milliseconds, 2 ** 31 - 1))
  try {
    await Promise.all(children.map(child => child.exited))
  } finally {
    clearTimeout(kill)
  }
}

function sameStorage(configured: unknown, requested: JsonObject): boolean {
  const key = (storage: JsonObject) => {
    const options = storage.options as JsonObject
    return JSON.stringify([storage.driver, options.bucket ?? null,
      String(options.namespace).replace(/^\/+|\/+$/g, ""), options.region ?? null])
  }
  return isJsonObject(configured) && key(configured) === key(requested)
}

/** The storage could not be read before a launch; a runtime failure. */
class StorageCheckError extends SetupError {}

/**
 * Asks the read-only doctor whether this database's control object exists.
 * The doctor reads the saved config and auth file in place and writes nothing.
 */
function controlState(binary: string, configPath: string, uri: string): "verified" | "object_absent" {
  let state: unknown
  try {
    const result = spawnSync(binary, ["doctor", "--config", configPath, "--json"],
      { stdio: ["ignore", "pipe", "ignore"], timeout: 60_000, encoding: "utf8" })
    if (result.status === 0) {
      const record = JSON.parse(result.stdout.split("\n")[0]) as JsonObject
      if (record.ok === true) state = record.storage_read
    }
  } catch {
    state = undefined
  }
  if (state === "verified" || state === "object_absent") return state
  throw new StorageCheckError(`Cannot read ${uri} to check the database. Check the AWS credentials, `
    + "region and bucket. Nothing was started.")
}

/**
 * Serves the fixed database whose setup `init` saved in the working directory.
 * The shortcut never creates a database: an empty or unknown prefix may hold
 * data it cannot see, so new databases come only from `init`.
 */
async function serveFixed(storage: string, region: string | undefined, workers: number,
  threads: number | undefined, name: string, coldStart: boolean): Promise<number> {
  const settings = s3Storage(storage, region)
  const binary = resolveServerBinary({ compatibleWith: cliVersion })
  const output = resolve(configName)
  const start = ["nabedra database serve --config", shellQuote(output),
    ...(name === "Nabedra" ? [] : ["--cluster-name", name])].join(" ")
  if (!existsSync(output)) {
    // Relative --config works both here after init and in the original directory.
    const here = ["nabedra database serve --config nabedra-database.json",
      ...(name === "Nabedra" ? [] : ["--cluster-name", name])].join(" ")
    const init = ["nabedra database init --mode fixed --storage", shellQuote(storage), "--region",
      shellQuote(String(region)), "--non-interactive"].join(" ")
    throw new SetupError(`There is no nabedra-database.json in ${dirname(output)}. For a new database on `
      + `an empty prefix, run here: ${init} and then: ${here}. For a database that already exists, change `
      + `to the directory that holds its nabedra-database.json and run: ${here} --cold-start (only once `
      + "its previous server has stopped; leave out --cold-start if it has never run).")
  }
  const config = resolvePaths(load(output), output)
  if (config.mode !== "fixed" || !sameStorage(config.storage, settings)) {
    throw new SetupError(`${output} belongs to a different database. Start it with: ${start}. `
      + "Run this command in another directory for other storage.")
  }
  const credentials = auth(config)
  const dataToken = process.env.NABEDRA_TOKEN
  if (dataToken && dataToken !== credentials.data_token) {
    throw new SetupError(`NABEDRA_TOKEN does not match the data token in ${String(config.auth_file)}. `
      + "Unset NABEDRA_TOKEN or set it to that token.")
  }
  const resources = isJsonObject(config.worker) && isJsonObject(config.worker.resources) ? config.worker.resources : {}
  if (threads !== undefined && threads !== Number(resources.max_threads)) {
    throw new SetupError(`${output} was created with --threads-per-worker ${String(resources.max_threads)}. `
      + "Pass the same value or leave the flag out.")
  }
  const state = controlState(binary, output, storage)
  if (state === "object_absent" && coldStart) {
    throw new SetupError(`This database has not run yet, so --cold-start does not apply. Start it with: ${start}`)
  }
  if (state === "verified" && !coldStart) {
    throw new SetupError("This database has run before. A restart needs --cold-start, which fences any server "
      + "still using this storage. Once its previous server has stopped, start it with: "
      + `${start} --cold-start`)
  }
  try {
    return await supervise(binary, config, workers, name, coldStart)
  } catch (error) {
    if (!(error instanceof IncompatibleCluster) || state !== "object_absent") throw error
    throw new SetupError(`${storage} already holds data that this new setup cannot open, for example a `
      + "database served by nabedra-db serve. The server refused it. Reopen that database the way it was "
      + `created, or create a new one on an empty prefix: move ${configName} and `
      + `${configName.replace(/\.json$/, ".auth.json")} away, then run init with the new prefix.`)
  }
}

async function start(values: Values): Promise<number> {
  const workers = count(string(values, "local-workers"), 1, 0, 1_024)
  const threads = values["threads-per-worker"] === undefined ? undefined
    : count(string(values, "threads-per-worker"), 4, 1, 256)
  const name = validateIdentifier(string(values, "cluster-name") ?? "Nabedra")
  const storage = string(values, "storage")
  const mode = string(values, "mode")
  const path = string(values, "config")
  const region = string(values, "region")
  const coldStart = values["cold-start"] === true
  if (storage) {
    if (path || (mode && mode !== "fixed")) throw new ConfigError("Direct storage requires fixed mode and no config")
    return await serveFixed(storage, region, workers, threads, name, coldStart)
  }
  if (mode || region) throw new ConfigError("Mode and region require storage")
  const source = path ?? configName
  const config = resolvePaths(load(source), source)
  if (threads !== undefined) {
    const worker = isJsonObject(config.worker) ? config.worker : (config.worker = {})
    if (isJsonObject(worker.resources)) worker.resources.max_threads = threads
    // Without a resources block the server uses its own defaults; keep them and change only threads.
    else worker.resources = fallbackResources(threads)
    if (config.engine !== "oltp") worker.partition_slots = threads
    validate(config)
  }
  auth(config)
  return supervise(resolveServerBinary({ compatibleWith: cliVersion }), config, workers, name, coldStart)
}

async function forward(args: string[]): Promise<number> {
  const child = spawn(resolveServerBinary({ compatibleWith: cliVersion }), args, { stdio: "inherit" })
  const listeners = signaled.map(signal => {
    const handler = () => { child.kill(signal) }
    process.on(signal, handler)
    return { signal, handler }
  })
  try {
    const { code, signal } = await observe(child)
    return signal ? 128 + constants.signals[signal] : code
  } finally {
    for (const { signal, handler } of listeners) process.off(signal, handler)
  }
}

function usage(command?: Command): void {
  const base = "Usage: nabedra [--version] [--json] | nabedra database <command>"
  if (!command) {
    process.stdout.write(base + "\nDatabase commands: " + commandNames.join(", ") + "\n")
    return
  }
  const flags = Object.entries(commandOptions[command]).map(([key, option]) =>
    "  --" + key + (option.type === "string" ? " <value>" : "")).join("\n")
  process.stdout.write("Usage: nabedra database " + command
    + (command === "cluster" ? " <status|scale> [nodes]" : "") + " [options]\n" + flags + "\n")
}

export async function main(argv: readonly string[] = process.argv.slice(2)): Promise<number> {
  try {
    const scope = argv.indexOf("database")
    const prefix = argv.slice(0, scope === -1 ? undefined : scope)
    const groupOptions = options([], ["version", "json", "help"])
    const global = parseArgs({ args: prefix, options: groupOptions }).values
    const argumentsAfterScope = scope === -1 ? [] : argv.slice(scope + 1)
    const commandIndex = argumentsAfterScope.findIndex(argument => !argument.startsWith("-"))
    const groupArguments = argumentsAfterScope.slice(0, commandIndex === -1 ? undefined : commandIndex)
    const group = parseArgs({ args: groupArguments, options: groupOptions }).values
    const [commandArgument, ...commandArgs] = commandIndex < 0 ? [] : argumentsAfterScope.slice(commandIndex)
    if (global.help || group.help) { usage(); return 0 }
    const json = group.json || global.json
    if (global.version || group.version) {
      if (commandArgument !== undefined) throw new ConfigError("Version does not accept a command")
      const server = binaryVersion(resolveServerBinary(), cliVersion)
      const report = { cli: cliVersion, binary: server, config: 2, protocol: 1 }
      if (json) printJson(report)
      else process.stdout.write(`nabedra ${cliVersion} (binary ${server}, config 2, protocol 1)\n`)
      return 0
    }
    if (!commandNames.includes(commandArgument as Command)) throw new ConfigError("Unsupported command")
    const command = commandArgument as Command
    const argumentsForParsing = commandArgs[0] === "status" || commandArgs[0] === "scale" ? commandArgs.slice(1) : commandArgs
    const { values, positionals }: { values: Values; positionals: string[] } = parseArgs({
      args: command === "cluster" ? argumentsForParsing : commandArgs,
      options: { ...commandOptions[command], help: { type: "boolean" } }, allowPositionals: command === "cluster",
    })
    if (values.help) { usage(command); return 0 }
    if (command === "init") return await init(values)
    if (command === "serve") return await start(values)
    if (command === "worker") return await forward(["worker", "--bootstrap", required(values, "bootstrap")])
    if (command === "cluster") {
      const url = required(values, "url")
      origin(url)
      const actions = { status: 0, scale: 1 } as const
      const action = commandArgs[0]
      if ((action !== "status" && action !== "scale") || positionals.length !== actions[action]) {
        throw new ConfigError("Invalid cluster action")
      }
      const control = new ControlTransport(url, readToken(required(values, "admin-token-file"), "admin_token"),
        { caFile: string(values, "ca-file") })
      const payload = action === "scale" ? { nodes: count(positionals[0], 0, 0, 1024) } : {}
      const [, result] = await control.request("cluster." + action, payload, { deadline: performance.now() / 1_000 + 30 })
      printJson(result, !values.json && !json)
      return 0
    }
    const source = string(values, "config") ?? configName
    const config = resolvePaths(load(source), source)
    auth(config)
    if (isJsonObject(config.tls)) {
      for (const [key, path] of Object.entries(config.tls)) {
        if (typeof path === "string") readFile(path, { secret: key === "key_file" })
      }
    }
    if (!values.json && !json) {
      process.stdout.write("Config and secret permissions checked. Storage writes remain unverified.\n")
    }
    return await forward(["doctor", "--config", resolve(source), ...(values.json || json ? ["--json"] : [])])
  } catch (error) {
    if (error instanceof SetupError) {
      process.stderr.write("nabedra: " + error.message + "\n")
      return error instanceof StorageCheckError ? 1 : 2
    }
    if (error instanceof ConfigError || error instanceof ValidationError || error instanceof TypeError
      || (error as NodeJS.ErrnoException | null)?.code === "ENOENT") {
      process.stderr.write("nabedra: invalid configuration or arguments; see --help\n")
      return 2
    }
    if (error instanceof NabedraError) {
      process.stderr.write("nabedra: operation failed; outcome may be unknown. No automatic retry was attempted.\n")
      return 1
    }
    process.stderr.write(binaryFailure + "\n")
    return 1
  }
}

if (process.argv[1] && existsSync(process.argv[1]) && realpathSync(process.argv[1]) === fileURLToPath(import.meta.url)) {
  process.exitCode = await main()
}
