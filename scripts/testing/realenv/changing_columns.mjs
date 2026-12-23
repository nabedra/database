// The program of changing_columns.py in TypeScript: it keeps its models and asks the same questions by the same names.
import { existsSync } from "node:fs"
import { createInterface } from "node:readline"
import { pathToFileURL } from "node:url"

const { Database, count, int, model } = await import(pathToFileURL(process.argv[2]).href)
const known = ["id", "spare", "shop", "price", "cost"]

async function questions(db, suffix, engine, names) {
  const some = () => int().optional()
  const models = {
    Full: [model(`orders_${suffix}`, { id: int(), spare: some(), shop: some(), price: some(), cost: some() }, { key: "id" }),
      model(`shops_${suffix}`, { id: int(), old: some(), rent: some(), size: some() }, { key: "id" })],
    Part: [model(`orders_${suffix}`, { cost: some(), id: int(), price: some(), shop: some() }, { key: "id" }),
      model(`shops_${suffix}`, { rent: some(), id: int() }, { key: "id" })],
  }
  const rows = query => async () => (await query.collect()).map(row => Object.values(row))
  const asked = {}
  for (const [name, [order, shop]] of Object.entries(models)) {
    const orders = db.table(order), shops = db.table(shop)
    const mine = {
      count: () => orders.where(order.price.gt(50)).count(),
      rows: rows(orders.select({ id: order.id, price: order.price, cost: order.cost }).orderBy(order.id)),
      whole: () => orders.orderBy(order.id).collect(),
      get: () => orders.get(3),
    }
    if (engine === "olap") {
      const joined = orders.join(shops, order.shop.eq(shop.id))
      const both = orders.select({ v: order.price }).union(shops.select({ v: shop.rent }))
      const stream = orders.select({ id: order.id, cost: order.cost })
      Object.assign(mine, {
        total: rows(orders.select({ total: order.price.sum(), n: count() })),
        stream: async () => {
          const found = []
          for await (const batch of stream.stream({ batchRows: 5 })) found.push(...batch.map(row => [row.id, row.cost]))
          return found.sort((a, b) => Number(a[0]) - Number(b[0]))
        },
        "join count": () => joined.where(shop.rent.gt(15)).select({ id: order.id }).count(),
        "join total": rows(joined.select({ rent: shop.rent.sum(), cost: order.cost.sum() })),
        "join right side": rows(shops.join(orders, order.shop.eq(shop.id)).select({ price: order.price.sum(), rent: shop.rent.sum() })),
        "union total": rows(both.select(s => ({ total: s.v.sum(), n: count() }))),
        "union count": () => both.where(s => s.v.gt(15)).count(),
      })
    }
    for (const [question, ask] of Object.entries(mine)) asked[`${name} ${question}`] = ask
  }
  const named = await db.table(`orders_${suffix}`)
  asked["Named count"] = () => named.where(s => s.price.gt(50)).count()
  asked["Named rows"] = rows(named.select(s => ({ id: s.id, price: s.price, cost: s.cost })).orderBy(s => s.id))

  // A plan that the program writes itself. It knows the columns from its own text and asks only for the ID.
  const byHand = async (operation, ...steps) => {
    const { id } = await (await db.table(`orders_${suffix}`)).describe()
    const from = names ? { table: id, columns: known } : { table: id }
    const done = await (await db.submit(operation, { plan: { version: 2, from, steps } })).wait({ timeout: 60 })
    if (done.error) throw done.error instanceof Error ? done.error : new Error(JSON.stringify(done.error))
    return done.result
  }
  asked["Hand count"] = () => byHand("query.count", { do: "where", all: [["gt", ["col", 3], ["int", "50"]]] })
  asked["Hand rows"] = async () => {
    const { values } = await byHand("query.collect", { do: "sort", by: [["asc", ["col", 0]]] },
      { do: "select", columns: [["id", ["col", 0]], ["price", ["col", 3]], ["cost", ["col", 4]]] })
    return values[0].map((_, at) => values.map(column => column[at]))
  }
  return asked
}

const plain = (_, value) => typeof value === "bigint" ? Number(value) : value
const print = value => new Promise(done => process.stdout.write(JSON.stringify(value, plain) + "\n", done))
let asked = {}
for await (const line of createInterface({ input: process.stdin })) {
  const said = JSON.parse(line)
  if (said.suffix !== undefined) {
    asked = await questions(new Database(said.url, said.token, { mode: said.engine, timeout: 60 }), said.suffix, said.engine, said.names)
  } else {
    do {
      for (const [question, ask] of Object.entries(asked)) {
        let answer
        try {
          answer = { answer: await ask() }
        } catch (error) {
          answer = { refused: `${error.name}: ${error.message}` }  // Every refusal is judged by the other side.
        }
        await print({ question, ...answer })
      }
    } while (said.until && !existsSync(said.until))
  }
  await print({})
}
