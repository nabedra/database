#!/usr/bin/env node
import { spawn, type ChildProcess } from "node:child_process"
import { randomBytes } from "node:crypto"
import { existsSync, mkdtempSync, realpathSync, rmSync, statSync, unlinkSync } from "node:fs"
import { constants, tmpdir } from "node:os"
import { extname, join, resolve } from "node:path"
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
// The server binary has these commands, so they are the same in every language.
const machineCommands = {
  invite: "print the two lines that add a new machine",
  join: "add this machine to a database",
  machines: "show the machines of the database",
  leave: "finish the work of this machine and take it out of the database",
} as const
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
  serve: options(["cluster-name", "config", "threads-per-worker"], ["cold-start"]),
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

function count(value: string, minimum: number, maximum: number): number {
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
  try {
    const mode = string(values, "mode") ?? "fixed"
    if ((mode !== "fixed" && mode !== "serverless")
      || (mode === "fixed" && values["control-storage"]) || (mode === "serverless" && values.storage)) {
      throw new ConfigError("Invalid mode or storage")
    }
    const place = mode === "fixed" ? "storage" : "control-storage"
    const uri = string(values, place) || (await interactive?.question("S3 storage URI: "))?.trim()
    if (!uri) throw new SetupError(`Say where the database is: --${place} s3://bucket/prefix`)
    const storage = s3Storage(uri, string(values, "region"))
    const output = resolve(string(values, "output") ?? configName)
    const authFlag = string(values, "auth-file")
    const extension = extname(output)
    const authFile = authFlag ? resolve(authFlag) : output.slice(0, output.length - extension.length) + ".auth.json"
    if (existsSync(output) || (!authFlag && existsSync(authFile))) throw new ConfigError("Refusing to overwrite configuration or credentials")
    const threads = string(values, "threads-per-worker")
    const config = validate(example(mode, storage, authFile, threads === undefined ? undefined : count(threads, 1, 256)))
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

function observe(child: ChildProcess): Promise<{ code: number; signal: NodeJS.Signals | null }> {
  return new Promise(resolve => {
    child.once("close", (code, signal) => resolve({ code: code ?? 1, signal }))
    child.once("error", () => resolve({ code: 1, signal: null }))
  })
}

/** Owns the OLTP API process. */
async function supervise(binary: string, config: JsonObject, name: string, coldStart: boolean): Promise<number> {
  const credentials = auth(config)
  const directory = mkdtempSync(join(tmpdir(), "nabedra-"))
  const path = join(directory, "api.json")
  const diagnostics: Buffer[] = []
  let diagnosticBytes = 0
  try {
    protectedWrite(path, config)
    const state = await superviseApi(path, {
      version: 1, type: "init", name,
      initial_policy: { mode: "fixed", desired: 1, min_nodes: 1, max_nodes: 1 },
      provisioning: "external", bridge: null,
    }, {
      binary, coldStart, announcement: "nabedra.serve.launched",
      onDiagnostics(chunk) {
        if (diagnosticBytes < 1 << 20) diagnostics.push(chunk.subarray(0, (1 << 20) - diagnosticBytes))
        diagnosticBytes += chunk.length
      },
    })
    return state.signal ? 128 + constants.signals[state.signal] : 0
  } catch (error) {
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

async function start(values: Values): Promise<number> {
  const threads = string(values, "threads-per-worker")
  const name = string(values, "cluster-name")
  if (name !== undefined) validateIdentifier(name)
  const source = string(values, "config") ?? configName
  const config = resolvePaths(load(source), source)
  const coldStart = values["cold-start"] === true
  auth(config)
  if (config.engine !== "oltp") {
    if (threads !== undefined) {
      throw new SetupError("A machine uses all its processors. To use fewer, make the database with "
        + "nabedra database init --threads-per-worker.")
    }
    return forward(["machine", "serve", "--config", resolve(source),
      ...(name === undefined ? [] : ["--cluster-name", name]), ...(coldStart ? ["--cold-start"] : [])])
  }
  if (threads !== undefined) {
    const maximum = count(threads, 1, 256)
    const worker = isJsonObject(config.worker) ? config.worker : (config.worker = {})
    if (isJsonObject(worker.resources)) worker.resources.max_threads = maximum
    // Without a resources block the server uses its own defaults; keep them and change only threads.
    else worker.resources = fallbackResources(maximum)
    validate(config)
  }
  return supervise(resolveServerBinary({ compatibleWith: cliVersion }), config, name ?? "Nabedra", coldStart)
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
    process.stdout.write(base + "\nDatabase commands: " + commandNames.join(", ") + "\n"
      + Object.entries(machineCommands).map(([name, text]) => `  ${name.padEnd(10)}${text}\n`).join(""))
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
    if (commandArgument !== undefined && Object.hasOwn(machineCommands, commandArgument)) {
      return await forward(["machine", commandArgument, ...commandArgs])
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
      const payload = action === "scale" ? { nodes: count(positionals[0], 0, 1024) } : {}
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
      return 2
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
