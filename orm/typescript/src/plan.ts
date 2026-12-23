/** What a query sends: its source and its steps, and which columns each step can see. */
import { Expression, hereColumn, type Owner, type Why } from "./expression.js"
import { ValidationError } from "./errors.js"
import { familyOf, inWords, withEmpty, type Type } from "./kinds.js"
import { quoted, refuse, suggest } from "./mistakes.js"
import type { JsonObject, Transport } from "./transport.js"

/** `type` says whether the column can be empty, and `why` says why. */
export interface StepColumn { readonly name: string; readonly type: Type; readonly why: Why }
export const stepColumn = (name: string, type: Type, why: Why = type.empty ? "" : null): StepColumn =>
  ({ name, type: withEmpty(type, why !== null), why })

/** A table as the server describes it. */
export interface TableDescription {
  readonly id: string
  readonly name: string
  readonly key: string | null
  readonly columns: readonly StepColumn[]
}

/** What a query needs from its database. */
export interface Connection {
  readonly transport: Transport
  readonly mode: "olap" | "oltp"
  describe(table: Owner, again?: boolean): Promise<TableDescription>
  /** Whether this program asked for the table before, so that it may have changed since. */
  known(table: Owner): boolean
}

export type Source =
  | { readonly table: Owner }
  | { readonly files: string; readonly format: string; readonly columns: Readonly<Record<string, string>>; readonly bad_rows: string }

export type References = ReadonlyMap<Owner, ReadonlyMap<string, number>>
const ambiguous = -1

/** The columns after a step, found by model or by name. */
export class Step {
  #object: Record<string, Expression> | null = null
  readonly #names = new Map<string, number>()
  readonly #before: readonly Step[]
  readonly #replaces: boolean

  /** `before` are the steps this one came from, for a better message, and `replaces` is whether it only changed columns. */
  constructor(readonly columns: readonly StepColumn[], readonly refs: References, before: readonly Step[] = [], replaces = false) {
    this.#before = before
    this.#replaces = replaces
    for (let index = 0; index < columns.length; index++) {
      const { name } = columns[index]
      this.#names.set(name, this.#names.has(name) ? ambiguous : index)
    }
  }

  get names(): string[] { return [...this.#names.keys()] }

  /** The first name two columns share, if any. */
  get repeated(): string | null {
    if (this.#names.size === this.columns.length) return null
    for (const [name, index] of this.#names) if (index === ambiguous) return name
    return null
  }

  find(owner: Owner, name: string): number {
    const index = this.refs.get(owner)?.get(name)
    if (index !== undefined) return index
    const lost = this.#lost(owner, name)
    if (lost === "gone") refuse(`${owner.label}.${name} is no longer here: this step has ${this.names.join(", ")}. Add it to the select() before.`)
    if (lost === "replaced") refuse(`${owner.label}.${name} was replaced in an earlier step. Write s => s.${name} for the new one.`)
    if (this.#names.has(name) && this.#withoutModel()) {
      refuse(`${owner.label}.${name} is not in this step, because the table was opened without a model. Write s => s.${name}.`)
    }
    if (owner.table !== null) refuse(`${owner.label}.${name} is not in this step. Did you forget to join ${owner.label}?`)
    return refuse(`${quoted(name)} is of a shape that this query hasn't used. Did you forget select() with the shape?`)
  }

  /** Whether an earlier step had the column, and how it was lost. */
  #lost(owner: Owner, name: string): "gone" | "replaced" | null {
    for (const step of this.#before) {
      if (step.refs.get(owner)?.has(name)) return this.#replaces ? "replaced" : "gone"
      const lost = step.#lost(owner, name)
      if (lost !== null) return lost
    }
    return null
  }

  #withoutModel(): boolean {
    return [...this.refs.keys()].every(owner => owner.definitions === null) && this.#before.every(step => step.#withoutModel())
  }

  has(name: string): boolean { return this.#names.has(name) }

  named(name: string): number {
    const index = this.#names.get(name)
    if (index === undefined) return refuse(`There is no column ${quoted(name)} in this step. ${suggest(name, this.names)}`)
    if (index === ambiguous) {
      const models: [number, string][] = []
      for (const [owner, places] of this.refs) {
        const place = places.get(name)
        if (place !== undefined && owner.table !== null) models.push([place, `${owner.label}.${name}`])
      }
      const written = models.sort(([a], [b]) => a - b).map(([, model]) => model)
      refuse(`Two tables have a column ${quoted(name)}. Write ${written.length > 1 ? written.join(" or ") : "select() with another name for one of them"}.`)
    }
    return index
  }

  column(index: number): Expression {
    const { name, type } = this.columns[index]
    return hereColumn(this, index, name, type)
  }

  /** The argument of `s => s.revenue`. */
  get object(): Record<string, Expression> {
    if (this.#object !== null) return this.#object
    const made = Object.create(stepPrototype) as Record<string, Expression>
    steps.set(made, this)
    this.columns.forEach(({ name }, index) => {
      if (this.#names.get(name) === index) made[name] = this.column(index)
      else if (!Object.hasOwn(made, name)) Object.defineProperty(made, name, { enumerable: false, get: () => this.named(name) })
    })
    return this.#object = Object.freeze(made)
  }
}

const steps = new WeakMap<object, Step>()
const stepPrototype = new Proxy(Object.create(null) as object, {
  get(_, name, receiver: object) {
    if (typeof name === "string" && name !== "then" && name !== "toJSON" && name !== "constructor") steps.get(receiver)?.named(name)
    return undefined
  },
})

const baseSteps = new WeakMap<Owner, Step>()
/** The columns of a table, which are always the same for one model. */
export function baseStep(owner: Owner): Step {
  let step = baseSteps.get(owner)
  if (step === undefined) {
    step = new Step(owner.columns.map(([name, type]) => stepColumn(name, type)), refsOf(owner))
    baseSteps.set(owner, step)
  }
  return step
}
export const refsOf = (owner: Owner): References => new Map([[owner, new Map(owner.columns.map(([name], index) => [name, index]))]])

/** Where each reference is after the columns moved. Null when the column isn't there any more. */
export function movedRefs(refs: References, move: (index: number) => number | null): Map<Owner, ReadonlyMap<string, number>> {
  const moved = new Map<Owner, ReadonlyMap<string, number>>()
  for (const [owner, places] of refs) {
    const kept = new Map<string, number>()
    for (const [name, index] of places) {
      const place = move(index)
      if (place !== null) kept.set(name, place)
    }
    if (kept.size > 0) moved.set(owner, kept)
  }
  return moved
}

export type WireStep = JsonObject & { readonly with?: Plan }

/** Immutable. The IDs of the tables are filled in when the query is sent. */
export class Plan {
  constructor(readonly source: Source, readonly steps: readonly WireStep[]) {}

  add(step: WireStep): Plan {
    return new Plan(this.source, [...this.steps, step])
  }

  /** The models of every table the query reads. */
  tables(found: Set<Owner> = new Set()): Set<Owner> {
    if ("table" in this.source) found.add(this.source.table)
    for (const step of this.steps) step.with?.tables(found)
    return found
  }

  toWire(tables: ReadonlyMap<Owner, TableDescription>): JsonObject {
    const steps = this.steps.map(step => step.with === undefined ? step : { ...step, with: step.with.toWire(tables) })
    if (!("table" in this.source)) return { from: { ...this.source }, steps }
    const { table } = this.source
    const description = tables.get(table)!
    const picked = fitted(table, description)
    return { from: { table: description.id }, steps: picked === null ? steps : [picked, ...steps] }
  }
}

/**
 * Compare a model with its table. When the table has more columns, or another order, a first step picks the
 * model's, so the positions in the plan stay right.
 */
export function fitted(owner: Owner, { name: table, columns }: TableDescription): JsonObject | null {
  const wrong = (message: string): never => { throw new ValidationError(message) }
  const places = owner.columns.map(([name, type]) => {
    const place = columns.findIndex(column => column.name === name)
    if (place < 0) {
      return wrong(`The table "${table}" has no column "${name}", and the model does. It has: ${columns.map(column => column.name).join(", ")}. `
        + `Write db.table(${owner.label}).addColumn(${owner.label}.${name}) to add it.`)
    }
    const there = columns[place].type
    if (familyOf(there) !== familyOf(type)) {
      wrong(`"${name}" is ${inWords(there)} in the table "${table}", and ${inWords(type)} in the model. Change its type in the model.`)
    }
    if (there.empty && !type.empty) wrong(`"${name}" can be empty in the table "${table}", and the model says it can't. Add .optional() to it in the model.`)
    return place
  })
  if (places.length === columns.length && places.every((place, index) => place === index)) return null
  return { do: "select", columns: owner.columns.map(([name], index) => [name, ["col", places[index]]]) }
}
