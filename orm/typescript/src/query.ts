/** A question to the database, one step after another. */
import type { Alike, Column, Columns, Condition, Flat, KindOf, Ordering, RowOf, RowShape, Shape, Typed, United } from "./column.js"
import { NotFoundError, ProtocolError, ValidationError } from "./errors.js"
import {
  Expression, beyondOltp, bind, checkColumn, checkCondition, checkOrder, checkRow, declaredType, isPlainColumn, isUnfinished, label, orderWire, ownerOf,
  shapeEntries, unfinished, type Owner, type Why,
} from "./expression.js"
import { checkName, familyOf, inWords, shown, widest, type Family, type Kind, type ListKind, type Type } from "./kinds.js"
import { closest, explainMissing, quoted, refuse, suggest } from "./mistakes.js"
import { Plan, Step, baseStep, fitted, movedRefs, stepColumn, type Connection, type StepColumn, type TableDescription } from "./plan.js"
import { decodePage, readResult, rowsAsText, type Page, type ResultRow } from "./results.js"
import { arrowBatchStream, arrowOf, batchStream, streamSnapshot, type BatchStream, type StreamOptions, type StreamSnapshot } from "./stream.js"
import type { JsonObject } from "./transport.js"

export type JoinKind = "inner" | "left" | "right" | "full" | "semi" | "anti"
export type SaveMode = "create" | "append" | "replace" | "merge"
type MayMiss<S, Missing extends boolean, Kept> = {
  readonly [P in keyof S]: Column<KindOf<S[P]> | (Missing extends true ? P extends Kept ? never : null : never)>
}
/** The columns of both sides. A name both have is left out, unless they were joined by it. */
type Joined<L, R, How, By> = Flat<
  & MayMiss<Omit<L, Exclude<keyof L & keyof R, By>>, How extends "right" | "full" ? true : false, By>
  & MayMiss<Omit<R, keyof L>, How extends "left" | "full" ? true : false, By>
>
type ItemOf<C> = Exclude<KindOf<C>, null> extends { readonly list: infer I extends Kind | null } ? Column<I> : never
type Exploded<S, P> = Flat<{ readonly [Q in keyof S]: Q extends P ? ItemOf<S[Q]> : S[Q] }>
/** The lists of a step, each one with its name, so that `s => s.tags` says which one it is. */
type Lists<S> = { readonly [P in keyof S as Exclude<KindOf<S[P]>, null> extends ListKind ? P : never]: S[P] & Named<P> }
declare const named: unique symbol
interface Named<P> { readonly [named]: P }

export interface LimitOptions<S> {
  /** The first rows for each value of these, instead of the first of all. */
  per?: Typed<Kind | null> | readonly Typed<Kind | null>[] | ((step: S) => Typed<Kind | null> | readonly Typed<Kind | null>[])
  /** Leave out this many rows first. */
  skip?: number
}
export interface SaveOptions {
  /** A name for this run. Saving again with the same one changes nothing, so a job can be repeated. */
  job?: string
}

interface State {
  readonly connection: Connection
  readonly plan: Plan
  readonly step: Step
}

const states = new WeakMap<object, State>()
export function stateOf(query: unknown): State | undefined {
  return typeof query === "object" && query !== null ? states.get(query) : undefined
}

function next<S extends Shape>(state: State, wire: Parameters<Plan["add"]>[0], step: Step = state.step): Query<S> {
  return new Query({ connection: state.connection, plan: state.plan.add(wire), step })
}

/** What each step may do in an OLTP database. */
function needsOlap({ connection }: State, what: string): void {
  if (connection.mode === "oltp") {
    refuse(`${what} needs an OLAP table. This database is OLTP, which takes where(), select() of plain columns, orderBy() and limit(). `
      + 'For the rest open an OLAP one: new Database(url, { mode: "olap" }).')
  }
}

function given<T>(value: T | ((step: never) => T), step: Step): T {
  return typeof value === "function" ? (value as (step: unknown) => T)(step.object) : value
}

function wholeNumber(value: unknown, method: string, example: string): number {
  if (typeof value === "bigint" && value >= 0n && value <= Number.MAX_SAFE_INTEGER) return Number(value)
  if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0) return value
  return refuse(`${method} needs a whole number from 0, not ${shown(value)}. Write ${example}.`)
}

const fills: Partial<Record<Family, string>> = { int: "0", float: "0", decimal: "0", text: '""', bool: "false" }
function refuseEmpty(name: string, type: Type, why: Why): never {
  const fill = fills[familyOf(type)]
  return refuse(`${quoted(name)} can be empty${why ?? ""}. Add .optional()${fill === undefined ? "" : ` or .fillNull(${fill})`}.`)
}

/** What a select() asks for, by name. A type such as `text()` stands for the column of this step with that name. */
function calculations(shape: unknown, step: Step, method: string, example: string): [string, Expression][] {
  const owner = ownerOf(shape)
  const entries: [string, unknown][] = owner === undefined ? shapeEntries(shape, method, example)
    : owner.definitions !== null ? [...owner.definitions]
    : owner.columns.map(([name, type]) => [name, step.refs.get(owner)?.has(name) ? (shape as Record<string, Expression>)[name] : type])
  return entries.map(([name, value]) => {
    checkName(name, "a column")
    const declared = value instanceof Expression ? declaredType(value, name) : owner?.definitions === null ? value as Type : null
    if (declared === null) return [name, checkColumn(value, method, example)]
    const column = step.columns[step.named(name)]
    if (familyOf(column.type) !== familyOf(declared)) {
      refuse(`${quoted(name)} is ${inWords(column.type)} here, and ${inWords(declared)} in the ${owner?.table == null ? "shape" : "model"}. Change its type there, or convert the column before.`)
    }
    if (column.why !== null && !declared.empty) refuseEmpty(name, column.type, column.why)
    return [name, step.column(step.named(name))]
  })
}

/** The step after a select(), and the columns as the server reads them. */
function project<S extends Shape>(state: State, items: readonly (readonly [string, Expression])[], owner: Owner | undefined, replaces: boolean): Query<S> {
  const { step } = state
  const totals = items.some(([, item]) => item.isTotal)
  const grouped = !totals || items.some(([, item]) => !item.isTotal && item.isOfRow)
  const refs = new Map<Owner, Map<string, number>>()
  const refer = (to: Owner, name: string, index: number) => {
    const names = refs.get(to)
    if (names === undefined) refs.set(to, new Map([[name, index]]))
    else if (!names.has(name)) names.set(name, index)
  }
  const made: StepColumn[] = []
  const columns = items.map(([name, item], index): [string, readonly unknown[]] => {
    if (isUnfinished(item)) refuse(unfinished(item))
    if (totals && item.isWindow) {
      refuse(`${quoted(name)} looks at other rows with over(), and other columns are totals. Put the totals in this select(), and over() in the next one.`)
    }
    const { wire, type, why } = bind(item, step, grouped)
    if (why !== null && !item.type.empty) refuseEmpty(name, type, why)
    made.push(stepColumn(name, type, why))
    if (owner !== undefined) refer(owner, name, index)
    const { node } = item.node.is === "optional" ? item.node.of : item
    if (node.is === "name") refer(node.owner, node.name, index)
    else if (node.is === "here") for (const [to, names] of step.refs) for (const [each, place] of names) if (place === node.index) refer(to, each, index)
    return [name, wire]
  })
  return next(state, { do: "select", columns }, new Step(made, refs, [step], replaces))
}

/**
 * A question. Each step returns a new one, and nothing runs until you ask for rows with collect(), first(), count(),
 * show(), save() or `for await`.
 */
export class Query<S extends Shape> implements AsyncIterable<Flat<RowOf<S>>> {
  /** @internal */
  constructor(state: State) {
    states.set(this, state)
  }

  /** Keep the rows for which every condition is true. */
  where(...conditions: (Condition | ((step: S) => Condition))[]): Query<S> {
    const state = states.get(this)!
    if (conditions.length === 0) refuse("where() needs a condition. Write where(s => s.price.gt(10)).")
    const all = conditions.map(condition => conditionOf(given<unknown>(condition, state.step), "where()", state, state.step))
    return next(state, { do: "where", all })
  }

  /**
   * Say what each row of the answer has: columns, calculations and totals. With a total such as sum() or count(),
   * the other columns are its groups.
   */
  select<T extends Shape>(shape: T | ((step: NoInfer<S>) => T)): Query<Columns<T>> {
    const state = states.get(this)!
    const value = given<unknown>(shape, state.step)
    const items = calculations(value, state.step, "select()", "select({ total: column.sum() })")
    if (state.connection.mode === "oltp" && !items.every(([, item]) => isPlainColumn(item))) needsOlap(state, "A calculation or a total in select()")
    return project(state, items, ownerOf(value), false)
  }

  /** Keep every column and add these. One with the name of another takes its place. */
  withColumns<T extends RowShape>(added: T | ((step: NoInfer<S>) => T)): Query<Flat<Omit<NoInfer<S>, keyof T> & Columns<T>>> {
    const state = states.get(this)!
    const { step } = state
    needsOlap(state, "withColumns()")
    const items = new Map(calculations(given<unknown>(added, step), step, "withColumns()", "withColumns({ total: column.mul(2) })"))
    for (const [name, item] of items) {
      if (item.isTotal) refuse(`${quoted(name)} is a total, which joins rows into one. Put it in select(), or write column.sum().over() to keep every row.`)
    }
    checkRepeated(step)
    const all = step.columns.map(({ name }, index): [string, Expression] => {
      const replaced = items.get(name)
      items.delete(name)
      return [name, replaced ?? step.column(index)]
    })
    return project(state, [...all, ...items], undefined, true)
  }

  /**
   * Match rows with another query, by a condition or by the name of a column that both have. inner keeps the rows with a
   * match, left also those of this side without one, right those of the other, and full those of both. semi keeps the
   * rows of this side that have a match, and anti those that don't.
   */
  join<O extends Shape, H extends JoinKind = "inner">(
    other: Query<O>, on: Condition | ((left: NoInfer<S>, right: O) => Condition), how?: H,
  ): Query<H extends "semi" | "anti" ? NoInfer<S> : Joined<NoInfer<S>, O, H, never>>
  join<O extends Shape, N extends keyof S & keyof O & string, H extends JoinKind = "inner">(
    other: Query<O>, on: N, how?: H,
  ): Query<H extends "semi" | "anti" ? NoInfer<S> : Joined<NoInfer<S>, O, H, N>>
  join(other: Query<Shape>, on: Condition | string | ((left: never, right: never) => Condition), how?: JoinKind): Query<any> {
    const state = states.get(this)!
    needsOlap(state, "join()")
    const right = stateOf(other)
    if (right === undefined) return refuse(`join() needs a query. Write join(db.table(${ownerOf(other)?.label ?? "customers"}), ...).`)
    const kind = joinKind(how)
    sameDatabase(state, right)
    const left = state.step, width = left.columns.length
    for (const owner of right.step.refs.keys()) {
      if (left.refs.has(owner)) {
        const name = owner.table === null ? "one shape" : owner.label
        refuse(`Both sides have the columns of ${name}. Use a second name for one: Other = alias(${owner.table === null ? "model" : name}), then db.table(Other).`)
      }
    }
    const refs = new Map([...left.refs, ...movedRefs(right.step.refs, index => index + width)])
    const seen = new Step([...left.columns, ...right.step.columns], refs, [left, right.step])
    const loose = (columns: readonly StepColumn[], missing: boolean) =>
      missing ? columns.map(({ name, type, why }) => stepColumn(name, type, why ?? " when the join finds no row")) : columns
    const after = kind === "semi" || kind === "anti" ? left : new Step([
      ...loose(left.columns, kind === "right" || kind === "full"), ...loose(right.step.columns, kind === "left" || kind === "full"),
    ], refs, [left, right.step])

    if (typeof on === "string") {
      const a = side(on, left, "left"), b = side(on, right.step, "right")
      if (widest(left.columns[a].type, right.step.columns[b].type) === null) {
        refuse(`on="${on}" is ${inWords(left.columns[a].type)} on the left side and ${inWords(right.step.columns[b].type)} on the right one. Convert one before.`)
      }
      const joined = next<Shape>(state, { do: "join", with: right.plan, on: ["eq", ["col", a], ["col", width + b]], how: kind }, after)
      return after === left ? joined : keepOnce(stateOf(joined)!, on, a, width + b, kind, left.columns[a], right.step.columns[b])
    }
    let condition: unknown = on
    if (typeof on === "function") {
      const half = (from: Step, offset: number) =>
        Object.fromEntries(from.names.map(name => [name, seen.column(from.named(name) + offset)]))
      condition = (on as (left: unknown, right: unknown) => unknown)(half(left, 0), half(right.step, width))
    }
    return next(state, { do: "join", with: right.plan, on: conditionOf(condition, "join()", state, seen), how: kind }, after)
  }

  /** Put the rows in order, by the first of these first. `column.desc()` starts with the largest. Empty values go last. */
  orderBy(...keys: (Typed<Kind | null> | Ordering | ((step: S) => Typed<Kind | null> | Ordering))[]): Query<S> {
    const state = states.get(this)!
    if (keys.length === 0) refuse("orderBy() needs a column. Write orderBy(s => s.price.desc()).")
    const by = keys.map(key => {
      const checked = checkOrder(given<unknown>(key, state.step), "orderBy()")
      if (state.connection.mode === "oltp" && !isPlainColumn(checked.by)) needsOlap(state, "orderBy() a calculation")
      return orderWire(checked, state.step)
    })
    return next(state, { do: "sort", by })
  }

  /** The first rows, or the first for each value of `per`. `skip` leaves out the ones before. */
  limit(rows: number, options: LimitOptions<S> = {}): Query<S> {
    const state = states.get(this)!
    const wire: Record<string, unknown> = { do: "limit", rows: wholeNumber(rows, "limit()", "limit(10)") }
    if (typeof options !== "object" || options === null || options instanceof Expression) {
      refuse("limit() takes its options by name. Write limit(3, { per: column }).")
    }
    for (const name of Object.keys(options)) if (name !== "per" && name !== "skip") refuse(`limit() has no option ${quoted(name)}. ${suggest(name, ["per", "skip"])}`)
    if (options.skip !== undefined) {
      const skip = wholeNumber(options.skip, "skip", "limit(10, { skip: 20 })")
      if (skip > 0) wire.skip = skip
    }
    if (options.per !== undefined) {
      needsOlap(state, "limit() with per")
      const per = given<unknown>(options.per, state.step)
      wire.per = (Array.isArray(per) ? per : [per]).map(key => bind(checkRow(key, "per", "limit(3, { per: column })"), state.step).wire)
    }
    return next(state, wire as { do: string })
  }

  /** Each different row once. */
  distinct(): Query<S> {
    const state = states.get(this)!
    needsOlap(state, "distinct()")
    return next(state, { do: "distinct" })
  }

  /** The rows of both, repeated ones included. */
  union<T extends Shape & Alike<S>>(other: Query<T>): Query<United<S, T>> {
    const state = states.get(this)!
    const second = stateOf(other)
    needsOlap(state, "union()")
    if (second === undefined) return refuse("union() needs a query. Write union(db.table(orders)).")
    sameDatabase(state, second)
    const mine = state.step.columns
    if (mine.length !== second.step.columns.length) {
      refuse(`union() needs the same columns on both sides, and there are ${mine.length} here and ${second.step.columns.length} there. Pick them with select() on each side.`)
    }
    // The type of a query has names and no order. So the same names in another order are put in this one, which the server,
    // that goes by position, would not notice.
    const byName = mine.every(({ name }) => second.step.has(name)) && state.step.repeated === null
    const places = mine.map(({ name }, index) => byName ? second.step.named(name) : index)
    const columns = mine.map(({ name, type, why }, index) => {
      const there = second.step.columns[places[index]]
      const wide = widest(type, there.type)
      if (wide === null) {
        return refuse(`union() needs the same types on both sides. Column ${index + 1} is ${quoted(name)}, ${inWords(type)}, here and ${quoted(there.name)}, ${inWords(there.type)}, there. `
          + "Put them in the same order with select() on each side.")
      }
      return stepColumn(name, wide, why ?? there.why)
    })
    const plan = places.every((place, index) => place === index) ? second.plan
      : second.plan.add({ do: "select", columns: mine.map(({ name }, index) => [name, ["col", places[index]]]) })
    return next(state, { do: "union", with: plan }, new Step(columns, state.step.refs, [state.step]))
  }

  /** One row for each item of a list, which takes the place of the list: `explode(s => s.tags)`. An empty list gives no row. */
  explode<P extends keyof S>(list: (step: Lists<S>) => Named<P>): Query<Exploded<S, P>> {
    const state = states.get(this)!
    needsOlap(state, "explode()")
    const column = checkColumn(given<unknown>(list as (step: never) => unknown, state.step), "explode()", "explode(s => s.tags)")
    const { node } = column
    if (node.is !== "here" && node.is !== "name") {
      return refuse("explode() needs a column of this step, not a calculation. Write withColumns({ part: ... }).explode(s => s.part).")
    }
    const index = node.is === "here" ? node.index : state.step.find(node.owner, node.name)
    const { type } = state.step.columns[index]
    if (type.item === undefined) {
      return refuse(`explode() needs a list, and ${label(column)} is ${inWords(type)}. `
        + (type.name === "text" ? 'Write withColumns({ part: column.split(",") }).explode(s => s.part).' : "Leave it out."))
    }
    const columns = state.step.columns.map((each, place) => place === index ? stepColumn(each.name, type.item!) : each)
    return next(state, { do: "explode", column: index },
      new Step(columns, movedRefs(state.step.refs, place => place === index ? null : place), [state.step], true))
  }

  // ---- Asking for rows -------------------------------------------------------------------------------------------

  /** All rows, in memory. For many of them write `for await (const row of query)`. */
  async collect(): Promise<Flat<RowOf<S>>[]> {
    const pages: ResultRow[][] = []
    for await (const page of readPages(states.get(this)!)) pages.push(page)
    return (pages.length === 1 ? pages[0] : pages.flat()) as Flat<RowOf<S>>[]
  }

  /** One row after another, for answers of any size. */
  async *[Symbol.asyncIterator](): AsyncGenerator<Flat<RowOf<S>>, void, undefined> {
    for await (const page of readPages(states.get(this)!)) yield* page as Flat<RowOf<S>>[]
  }

  /** The first row, or null when there is none. */
  async first(): Promise<Flat<RowOf<S>> | null> {
    const [row] = await this.limit(1).collect()
    return row ?? null
  }

  /** How many rows. */
  async count(): Promise<bigint> {
    return ask(states.get(this)!, "query.count", {}, wholeCount)
  }

  /** Print the first rows as a table. */
  async show(rows = 20): Promise<void> {
    const shownRows = wholeNumber(rows, "show()", "show(20)")
    const { step } = checked(states.get(this)!)
    const found = await this.limit(shownRows + 1).collect() as ResultRow[]
    console.log(rowsAsText(step.columns, found.slice(0, shownRows), found.length > shownRows))
  }

  /** What the server will read and do, without doing it. */
  async explain(): Promise<string> {
    return ask(states.get(this)!, "query.explain", {}, data => {
      if (typeof data !== "string") throw new ProtocolError("Expected the explanation as text")
      return data
    })
  }

  /** All rows as an Arrow IPC stream, which `tableFromIPC` of apache-arrow, DuckDB and others read. */
  async toArrow(): Promise<Uint8Array> {
    const state = checked(states.get(this)!)
    needsOlap(state, "toArrow()")
    return arrowOf(state.connection.transport, send =>
      withTables(state.connection, [...state.plan.tables()], tables => send(planOf(state, tables))))
  }

  /**
   * Write the rows to a table inside the database, in one commit, and return how many. "create" needs a new name. "replace",
   * "append" and "merge" change the table, and merge replaces the rows with the same key and adds the others.
   */
  async save(name: string, mode: SaveMode = "create", { job }: SaveOptions = {}): Promise<bigint> {
    const state = checked(states.get(this)!)
    needsOlap(state, "save()")
    const modes = ["create", "append", "replace", "merge"]
    if (!modes.includes(mode)) {
      const known = Object.hasOwn(otherModes, String(mode)) ? otherModes[mode] : undefined
      refuse(known === undefined ? `There is no mode ${shown(mode)}. ${suggest(mode, modes, "There is")}` : `mode ${quoted(mode)} is ${quoted(known)} here.`)
    }
    if (typeof name !== "string" || !/^[A-Za-z_][A-Za-z0-9_]{0,63}$/.test(name)) {
      refuse(`${shown(name)} can't be the name of a table. Use letters, digits and _, such as save("best_countries").`)
    }
    if (job !== undefined && (typeof job !== "string" || job === "")) refuse('job is a text that names this run. Write { job: "2026-12-22" }.')
    return ask(state, "query.save", { name, mode, job: job ?? null }, data => wholeCount((data as { rows?: unknown } | null)?.rows))
  }

  /** Batches of one size, for training. For plain rows write `for await (const row of query)`. */
  stream(options: StreamOptions = {}): BatchStream<Flat<RowOf<S>>[]> {
    const state = checked(states.get(this)!)
    needsOlap(state, "stream()")
    return batchStream<Flat<RowOf<S>>>(state.connection.transport, () => planOfStream(state), state.step.columns, options)
  }

  /** The same batches, each one as an Arrow IPC stream. */
  streamArrow(options: StreamOptions = {}): BatchStream<Uint8Array> {
    const state = checked(states.get(this)!)
    needsOlap(state, "streamArrow()")
    return arrowBatchStream(state.connection.transport, () => planOfStream(state), options)
  }

  /** One moment of this query, for several streams that each read a part of it. */
  streamSnapshot({ shards }: { shards: number }): StreamSnapshot {
    const state = checked(states.get(this)!)
    needsOlap(state, "streamSnapshot()")
    return streamSnapshot(state.connection.transport, () => planOfStream(state), shards)
  }
}

const otherModes: Record<string, string> = {
  overwrite: "replace", upsert: "merge", error: "create", errorifexists: "create", insert: "append",
}
const joinKinds = ["inner", "left", "right", "full", "semi", "anti"]
const otherJoins: Record<string, string> = {
  outer: "full", full_outer: "full", fullouter: "full", left_outer: "left", leftouter: "left", right_outer: "right", rightouter: "right",
  left_semi: "semi", leftsemi: "semi", left_anti: "anti", leftanti: "anti",
}
function joinKind(how: unknown): string {
  if (how === undefined) return "inner"
  if (joinKinds.includes(how as string)) return how as string
  const known = Object.hasOwn(otherJoins, String(how)) ? otherJoins[String(how)] : undefined
  return refuse(known === undefined ? `There is no join ${shown(how)}. ${suggest(how, joinKinds, "There is")}` : `join ${quoted(how)} is ${quoted(known)} here.`)
}

function sameDatabase(one: State, other: State): void {
  if (one.connection.transport !== other.connection.transport) {
    refuse("The two sides come from different Database objects. Take both tables from the same one.")
  }
}

function conditionOf(value: unknown, method: string, state: State, step: Step): readonly unknown[] {
  const condition = checkCondition(value, method)
  if (state.connection.mode === "oltp") {
    const beyond = beyondOltp(condition)
    if (beyond !== null) needsOlap(state, `${beyond} in a condition`)
  }
  return bind(condition, step).wire
}

function side(name: string, step: Step, which: string): number {
  if (!step.has(name)) {
    refuse(`on="${name}" needs that column on both sides, and the ${which} one has ${step.names.join(", ")}. Write orders.customer_id.eq(customers.id).`)
  }
  return step.named(name)
}

/** After a join by name, that column is there once: from the side that is never empty, or from either after a full join. */
function keepOnce<S extends Shape>(state: State, name: string, left: number, right: number, kind: string, mine: StepColumn, theirs: StepColumn): Query<S> {
  const { step } = state
  const wire = kind === "right" ? ["col", right] : kind === "full" ? ["fill_null", ["col", left], ["col", right]] : ["col", left]
  const once = kind === "right" ? theirs
    : kind === "full" ? stepColumn(name, widest(mine.type, theirs.type)!, mine.why ?? theirs.why) : mine
  const kept = step.columns.map((column, index) => [index, index === left ? once : column] as const).filter(([index]) => index !== right)
  const columns = kept.map(([index, column]) => [column.name, index === left ? wire : ["col", index]])
  const refs = movedRefs(step.refs, index => index === right ? left : index > right ? index - 1 : index)
  return next(state, { do: "select", columns }, new Step(kept.map(([, column]) => column), refs, [step]))
}

function checkRepeated(step: Step): void {
  const { repeated } = step
  if (repeated !== null) {
    refuse(`Two tables have a column ${quoted(repeated)}. Pick the columns with select() after the join, and give one of them another name.`)
  }
}

function checked(state: State): State {
  checkRepeated(state.step)
  return state
}

type Tables = ReadonlyMap<Owner, TableDescription>
async function lookUp(connection: Connection, owners: readonly Owner[], again: boolean): Promise<Tables> {
  const found = await Promise.all(owners.map(owner => connection.describe(owner, again)))
  return new Map(owners.map((owner, index) => [owner, found[index]]))
}

const planOf = (state: State, tables: Tables): JsonObject => ({ version: 2, ...state.plan.toWire(tables) })

/** The plan of a stream, which looks up its tables first, because it isn't asked for twice as other queries are. */
const planOfStream = async (state: State): Promise<JsonObject> =>
  planOf(state, await lookUp(state.connection, [...state.plan.tables()], true))

export function wholeCount(data: unknown): bigint {
  if (typeof data === "bigint" && data >= 0n && data < 1n << 64n) return data
  if (typeof data === "string" && /^(?:0|[1-9]\d*)$/.test(data)) return BigInt(data)
  throw new ProtocolError("Expected a number of rows")
}

async function ask<T>(
  state: State, operation: string, options: Record<string, unknown>, decode: (data: unknown) => T, parse?: (body: Buffer) => unknown,
): Promise<T> {
  const { connection } = checked(state)
  return withTables(connection, [...state.plan.tables()],
    tables => connection.transport.request(operation, { plan: planOf(state, tables), ...options }, decode, parse))
}

/** Send something about these tables. One that was dropped and made again has another ID, and gets one more try. */
export async function withTables<T>(connection: Connection, owners: readonly Owner[], send: (tables: Tables) => Promise<T>): Promise<T> {
  const known = owners.some(owner => connection.known(owner))
  const tables = await lookUp(connection, owners, false)
  try {
    return await send(tables)
  } catch (error) {
    if (!known || !(error instanceof NotFoundError || error instanceof ValidationError || error instanceof ProtocolError)) throw error
    // When a model no longer fits its table, this says so better than the server can.
    const now = await lookUp(connection, owners, true)
    now.forEach((table, owner) => fitted(owner, table))
    if (error instanceof ProtocolError || owners.every(owner => now.get(owner)!.id === tables.get(owner)!.id)) throw error
    return send(now)
  }
}

/** The parts of a result. The next one is on its way while this one is used. */
async function* readPages(state: State): AsyncGenerator<ResultRow[], void, undefined> {
  const { transport } = state.connection
  const decode = (data: unknown) => decodePage(data, state.step.columns)
  let page: Page = await ask(state, "query.collect", {}, decode, readResult)
  while (page.next !== null) {
    const following = transport.request("query.collect", { next: page.next }, decode, readResult)
    following.catch(() => undefined)
    yield page.rows
    page = await following
  }
  yield page.rows
}

// What PySpark and pandas call our steps. The answer completes "x() is ... here."
const groups = "select({ country: ..., total: ... }): what isn't a total is a group"
const added = "withColumns({ name: ... })", renamed = "select({ newName: column })", loop = "for await (const row of query)"
const other: Record<string, string> = {
  filter: "where(condition)", query: "where(condition)", having: "where(condition) after select()", groupBy: groups, groupby: groups, group_by: groups,
  agg: groups, aggregate: groups, withColumn: added, with_columns: added, assign: added, withColumnRenamed: renamed, rename: renamed,
  selectExpr: "select({ name: ... })", order_by: "orderBy(column)", sort: "orderBy(column)", sort_values: "orderBy(column)",
  dropDuplicates: "distinct()", drop_duplicates: "distinct()", merge: "join(other, ...)", crossJoin: "join(other, ...)", unionAll: "union(other)",
  unionByName: "union(other)", concat: "union(other)", head: "limit(5)", take: "limit(5).collect()", tail: "orderBy(column.desc()).limit(5)",
  offset: "limit(10, { skip: 20 })", skip: "limit(10, { skip: 20 })", toPandas: "collect()", to_pandas: "collect()", to_arrow: "toArrow()",
  toArray: "collect()", toLocalIterator: loop, iterrows: loop, forEach: loop, map: loop, write: 'save("name")', saveAsTable: 'save("name")',
  to_sql: 'save("name")', cache: "not needed", persist: "not needed", repartition: "not needed", coalesce: "not needed", printSchema: "explain()",
  isEmpty: "first() === null",
}
const own = ["where", "select", "withColumns", "join", "orderBy", "limit", "distinct", "union", "explode", "collect", "first", "count", "show",
  "explain", "toArrow", "save", "stream", "streamArrow", "streamSnapshot"]
Object.setPrototypeOf(Query.prototype, explainMissing(Object.prototype, (query, name) => {
  if (Object.hasOwn(other, name)) refuse(`${name}() is ${other[name]} here.`)
  if (stateOf(query)?.step.has(name)) refuse(`A query has no ${quoted(name)} of its own. Write s => s.${name} for the column.`)
  const found = closest(name, own)
  refuse(`A query has no ${name}(). ${found === null ? `It has: ${own.join(", ")}.` : `Did you mean ${found}()?`}`)
}))

export { baseStep }
