import { ValidationError } from "./errors.js"

const identifier = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/

export function validateIdentifier(value: unknown): string {
  if (typeof value !== "string" || !identifier.test(value)) {
    throw new ValidationError("Identifier must match [A-Za-z_][A-Za-z0-9_]{0,63}")
  }
  return value
}

// Only join.ts, the old join preview, uses the rest. It goes with that file.
export type Scalar = string | bigint | number | boolean
export type ScalarType = StringConstructor | BigIntConstructor | NumberConstructor | BooleanConstructor
export type Schema = Record<string, ScalarType>
export const maxColumns = 128

export function validateValue(value: unknown, expectedType: ScalarType, column = "value"): Scalar {
  const fits = expectedType === String ? typeof value === "string"
    : expectedType === Boolean ? typeof value === "boolean"
    : expectedType === BigInt ? typeof value === "bigint" && BigInt.asIntN(64, value) === value
    : typeof value === "number" && Number.isFinite(value)
  if (!fits) throw new ValidationError(`Column '${column}' requires exact ${expectedType.name.toLowerCase()} values`)
  return value as Scalar
}
