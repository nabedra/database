/** How a mistake in a query is reported: plain words, the closest name, and the line of the program that has it. */
import { QueryError } from "./errors.js"

// This package's own files, as they appear in a stack trace with and without source maps.
const ownFiles = [new URL(".", import.meta.url).href, new URL("../src/", import.meta.url).href]

export function quoted(value: unknown): string {
  return typeof value === "string" ? `"${value}"` : String(value)
}

/** Throw an error whose stack starts at the caller's own line: a QueryError, or another one that isn't about a query. */
export function refuse(message: string, Kind: new (message: string) => Error = QueryError): never {
  const limit = Error.stackTraceLimit
  try { Error.stackTraceLimit = 50 } catch { /* Frozen by the runtime. The stack is then shorter. */ }
  const error = new Kind(message)
  try { Error.stackTraceLimit = limit } catch { /* As above. */ }
  const [, ...frames] = (error.stack ?? "").split("\n    at ")
  const outside = frames.filter(frame => !ownFiles.some(file => frame.includes(file)))
  // Array.map and the like, which this package called.
  while (outside.length > 0 && /<anonymous>\)?$|\(native/.test(outside[0])) outside.shift()
  // In a bundle every frame is in one file, and then the whole stack is kept.
  if (outside.length > 0) {
    error.stack = [`${error.name}: ${message}`, ...outside.slice(0, limit)].join("\n    at ")
  }
  // The comment keeps Node from printing this line of the package above the message of an uncaught error.
  throw error // node-do-not-add-exception-line
}

/** How many letters to add, remove or change to turn one name into the other. */
function distance(left: string, right: string): number {
  let row = Array.from({ length: right.length + 1 }, (_, index) => index)
  for (let i = 1; i <= left.length; i++) {
    const next = [i]
    for (let j = 1; j <= right.length; j++) {
      next.push(Math.min(row[j] + 1, next[j - 1] + 1, row[j - 1] + (left[i - 1] === right[j - 1] ? 0 : 1)))
    }
    row = next
  }
  return row[right.length]
}

/** The closest name, without looking at capitals: at most one letter in three may be wrong. The first wins a tie. */
export function closest(name: string, names: Iterable<string>): string | null {
  const written = name.toLowerCase()
  let best: string | null = null, fewest = Math.max(1, Math.floor(name.length / 3)) + 1
  for (const candidate of names) {
    const wrong = distance(written, candidate.toLowerCase())
    if (wrong < fewest) [best, fewest] = [candidate, wrong]
  }
  return best
}

/** Name the closest one, or list them. */
export function suggest(name: unknown, names: readonly string[], otherwise = "It has"): string {
  const found = closest(String(name), names)
  return found === null ? `${otherwise}: ${names.join(", ")}.` : `Did you mean ${quoted(found)}?`
}

// Names that runtimes, test tools and loggers look for on any object. They are no mistake of the query.
const probes = new Set(["then", "catch", "finally", "toJSON", "constructor", "inspect", "nodeType", "tagName", "hasAttribute",
  "asymmetricMatch", "default", "length", "toString", "valueOf", "toLocaleString", "hasOwnProperty", "isPrototypeOf",
  "propertyIsEnumerable"])

/**
 * A prototype that only sees names nothing else has, so `Order.contry` can be explained. Names that exist never
 * reach it and cost nothing.
 */
export function explainMissing(parent: object | null, explain: (receiver: object, name: string) => void): object {
  return new Proxy(Object.create(parent) as object, {
    get(target, name, receiver: object) {
      const found: unknown = Reflect.get(target, name, receiver)
      if (found === undefined && typeof name === "string" && !probes.has(name) && !/^(?:_|\$|@@)/.test(name)) {
        explain(receiver, name)
      }
      return found
    },
  })
}
