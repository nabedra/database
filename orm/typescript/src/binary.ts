import { spawnSync } from "node:child_process"
import { accessSync, constants, statSync } from "node:fs"
import { createRequire } from "node:module"
import { delimiter, dirname, join, resolve } from "node:path"

const packageVersion: string = createRequire(import.meta.url)("../package.json").version
const number = "(?:0|[1-9][0-9]*)"
export const configVersion = 2
export const protocolVersion = 1
export const binaryFailure =
  "Cannot launch compatible nabedra-db. Set NABEDRA_SERVER_BINARY to an executable file path or put nabedra-db on PATH."

/**
 * Return the server version from a --version banner, or null if incompatible. A compatible nabedra-db has the
 * client's major.minor, any patch, and an optional -rc.N suffix: client 0.3.0 accepts 0.3.7 and 0.3.0-rc.1.
 */
export function compatibleVersion(banner: string, clientVersion = packageVersion): string | null {
  const majorMinor = /^([0-9]+\.[0-9]+)\.[0-9]+(?:-rc\.[0-9]+)?$/.exec(clientVersion)?.[1]
  if (majorMinor === undefined) throw new Error("Client version must be MAJOR.MINOR.PATCH[-rc.N]")
  const pattern = new RegExp(
    `^nabedra-db (${majorMinor.replace(".", "\\.")}\\.${number}(?:-rc\\.${number})?)(?: (?:olap|oltp))?\\s*$`,
  )
  return pattern.exec(banner)?.[1] ?? null
}

export function binaryVersion(path: string): string {
  try {
    const result = spawnSync(path, ["--version"], {
      stdio: ["ignore", "pipe", "ignore"], timeout: 5_000, killSignal: "SIGKILL", maxBuffer: 257, encoding: "utf8",
    })
    const version = compatibleVersion(result.stdout ?? "")
    if (!result.error && result.status === 0 && version !== null) return version
  } catch {
    // Only the sanitized failure is part of the public CLI response.
  }
  throw new Error(binaryFailure)
}

export function resolveServerBinary({ check = false }: { check?: boolean } = {}): string {
  const explicit = process.env.NABEDRA_SERVER_BINARY
  const path = process.env.PATH ?? ["/usr/bin", "/bin"].join(delimiter)
  const candidates = explicit === undefined
    ? [dirname(process.execPath), ...(path ? path.split(delimiter) : [])].map(directory => join(directory, "nabedra-db"))
    : [explicit]
  for (const candidate of candidates) {
    if (!candidate) continue
    try {
      const path = resolve(candidate)
      if (!statSync(path).isFile()) continue
      accessSync(path, constants.X_OK)
      if (check) binaryVersion(path)
      return path
    } catch {
      // An explicit override has no fallback.
    }
  }
  throw new Error(binaryFailure)
}
