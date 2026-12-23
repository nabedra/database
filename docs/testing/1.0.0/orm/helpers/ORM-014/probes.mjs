// What TypeScript does with an argument a method doesn't take. Not counted: found while judging S15 and D01.
//   CHECK_URL=... node probes.mjs DIR/questions.mjs
import path from "node:path"
import { pathToFileURL } from "node:url"
import { Database, count } from "nabedra"

const { Order, Customer, create } = await import(pathToFileURL(path.resolve(process.argv[2])).href)
await create()
const url = process.env.CHECK_URL
const db = new Database(url, { token: "t".repeat(43), mode: "olap" })
const orders = db.table(Order)

async function probe(written, ask) {
  await fetch(`${url}/reset`, { method: "POST" })
  let said = "no error"
  try { await ask() } catch (error) { said = `${error.constructor.name}: ${error.message}` }
  await new Promise(done => setTimeout(done, 300))
  const sent = (await (await fetch(`${url}/log`)).json()).map(({ operation, payload }) =>
    operation.startsWith("query") ? `${operation} ${JSON.stringify(payload.plan.steps).slice(0, 90)}` : operation)
  console.log(`${written}\n    ${said}\n    sent: ${sent.join(" ; ") || "nothing"}`)
}

await probe('await orders.drop("note")', () => orders.drop("note"))
await probe('await orders.drop(["note"])', () => orders.drop(["note"]))
await probe('orders.drop("note").collect()', async () => { await orders.drop("note").collect() })
await probe('orders.distinct("country")', () => orders.distinct("country").explain())
await probe("orders.union(orders, orders.where(Order.paid))", () => orders.union(orders, orders.where(Order.paid)).explain())
await probe('orders.count("country")', () => orders.count("country"))
await probe('Order.country.isIn(["ES"], "PT")', () => orders.where(Order.country.isIn(["ES"], "PT")).explain())
await probe("select({ a: Order.id }, { b: Order.price })", () => orders.select({ a: Order.id }, { b: Order.price }).explain())
await probe("where(Order.price.gt(10) && Order.paid)", () => orders.where(Order.price.gt(10) && Order.paid).explain())
await probe("join(...).count(), a right question", () => orders.join(db.table(Customer), Order.customer_id.eq(Customer.id)).count())
