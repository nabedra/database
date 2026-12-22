/** What an editor and tsc see. tsc fails if a line under @ts-expect-error compiles. */
import {
  type Database, alias, count, date, decimal, int, model, rank, shape, text, when,
} from "./sketch.js"

type Same<A, B> = (<T>() => T extends A ? 1 : 2) extends (<T>() => T extends B ? 1 : 2) ? true : false
function check<_T extends true>(): void {}

const Order = model("orders", {
  id: text(), customerId: text(), country: text(), price: decimal(12, 2), quantity: int(), at: date(),
  coupon: text().optional(),
}, { key: "id" })
const Customer = model("customers", { id: text(), name: text(), nationkey: int() }, { key: "id" })
const Nation = model("nations", { nationkey: int(), name: text() }, { key: "nationkey" })

const total = Order.price.mul(Order.quantity)
const Sales = shape({
  country: Order.country,
  month: Order.at.trunc("month"),
  revenue: total.sum(),
  buyers: Order.customerId.countDistinct(),
})

export async function right(db: Database): Promise<void> {
  const orders = db.table(Order)
  const rows = await orders.collect()
  check<Same<(typeof rows)[number], {
    id: string; customerId: string; country: string; price: string; quantity: bigint; at: string; coupon: string | null
  }>>()
  await orders.insert({ id: "a", customerId: "c", country: "ES", price: "5.00", quantity: 1, at: "2026-01-01" })

  const sales = await orders.where(Order.price.gt(10), Order.at.ge("2026-01-01")).select(Sales).collect()
  check<Same<(typeof sales)[number], { country: string; month: string; revenue: string; buyers: bigint }>>()

  // Without naming the shape: the names of this step come in as the argument.
  const best = await orders
    .select({ country: Order.country, month: Order.at.trunc("month"), revenue: total.sum() })
    .select(s => ({ ...s, place: rank().over({ per: s.month, orderBy: s.revenue.desc() }) }))
    .where(s => s.place.le(10))
    .collect()
  check<Same<(typeof best)[number], { country: string; month: string; revenue: string; place: bigint }>>()
  orders.select(Sales).orderBy(Sales.revenue.desc()).limit(3, { per: Sales.month })

  const Seller = alias(Nation)
  const names = await orders
    .join(db.table(Customer), Order.customerId.eq(Customer.id), "left")
    .join(db.table(Seller), Customer.nationkey.eq(Seller.nationkey))
    .select({ name: Customer.name.optional(), nation: Seller.name, orders: count() })
    .first()
  check<Same<typeof names, { name: string | null; nation: string; orders: bigint } | null>>()

  const size = when(Order.price.gt(100), "big").when(Order.price.gt(10), "medium").otherwise("small")
  const sized = await orders.withColumns({ size }).collect()
  check<Same<(typeof sized)[number]["size"], string>>()
  for await (const order of orders.where(Order.country.isIn(["ES", "PT"]).or(Order.coupon.isNull()))) {
    check<Same<typeof order.price, string>>()
  }
}

export async function wrong(db: Database): Promise<void> {
  const orders = db.table(Order)
  // @ts-expect-error no such column
  orders.where(Order.contry.eq("ES"))
  // @ts-expect-error a number is not a text
  orders.where(Order.country.eq(5))
  // @ts-expect-error a boolean is not a price
  orders.where(Order.price.gt(true))
  // @ts-expect-error a year is not a date
  orders.where(Order.at.gt(2026))
  // @ts-expect-error a column is not a condition
  orders.where(Order.price)
  // @ts-expect-error no SQL text
  orders.where("country = 'ES'")
  // @ts-expect-error no such column in the answer
  void (await orders.select(Sales).collect())[0]?.revenu
  // @ts-expect-error texts don't add up
  Order.country.sum()
  // @ts-expect-error a price plus a country
  Order.price.add(Order.country)
  // @ts-expect-error a price contains no text
  Order.price.contains("5")
  // @ts-expect-error a quantity has no month
  Order.quantity.trunc("month")
  // @ts-expect-error no such unit
  Order.at.trunc("mounth")
  // @ts-expect-error the coupon can be null
  void (await orders.collect())[0]?.coupon.toUpperCase()
  // @ts-expect-error the customer is missing
  await orders.insert({ id: "a", country: "ES", price: "5", quantity: 1, at: "2026-01-01" })
  // @ts-expect-error a boolean is not a price
  await orders.insert({ id: "a", customerId: "c", country: "ES", price: true, quantity: 1, at: "2026-01-01" })
  // @ts-expect-error no such kind of join
  orders.join(db.table(Customer), Order.id.eq(Customer.id), "lefft")
  // @ts-expect-error no groupBy
  orders.groupBy(Order.country)
  // @ts-expect-error a text or a number, not both
  when(Order.price.gt(1), "big").otherwise(5)
  // @ts-expect-error not in this step any more
  orders.select(Sales).where(s => s.price.gt(1))
  // @ts-expect-error a condition, not a name
  orders.orderBy("price")
}
