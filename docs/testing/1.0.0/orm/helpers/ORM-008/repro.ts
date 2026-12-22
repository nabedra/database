// Not part of the 60: a comparison or a method with a literal gets "| null" when it is written inside
// select(), withColumns() or shape(), though nothing in it can be empty.
import { Database, shape } from "nabedra"
import { orders } from "./shop.js"

const db = new Database("http://127.0.0.1:18608/ts/x", { token: "t", mode: "olap" })

const Flags = shape({ spanish: orders.country.startsWith("E") })
for await (const row of db.table(orders).select(Flags)) {
  const spanish: boolean = row.spanish
  console.log(spanish)
}
for await (const row of db.table(orders).select({ big: orders.price.gt(10) })) {
  const big: boolean = row.big
  console.log(big)
}
// The same calculation made outside is right.
const later = orders.day.addDays(7)
for await (const row of db.table(orders).select({ later })) {
  const due: string = row.later
  console.log(due)
}
for await (const row of db.table(orders).withColumns({ parts: orders.id.split("-") })) {
  console.log(row.parts.length)
}
