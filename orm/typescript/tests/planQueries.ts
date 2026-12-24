/**
 * The questions of orm/contract/olap/plan-vectors.json as TypeScript writes them, by the same names. plan.test.mjs compares
 * the plans, and tsc in strict mode shows that right programs have no complaint.
 */
import {
  alias, bool, buckets, bytes, concat, count, date, decimal, denseRank, float, greatest, int, least, list, model, rank, record, rowNumber,
  shape, text, timestamp, value, when, type Database,
} from "../dist/index.js"

export const Order = model("orders", {
  id: text(),
  customer_id: text(),
  country: text(),
  price: decimal(12, 2),
  quantity: int(),
  at: date(),
  coupon: text().optional(),
}, { key: "id" })

export const Customer = model("customers", { id: text(), name: text(), country: text() }, { key: "id" })

export const Visit = model("visits", {
  id: int(),
  started: timestamp(),
  ended: timestamp().optional(),
  page: text(),
  seconds: float(),
  weight: float().optional(),
  paid: bool(),
  tags: list(text()),
  address: record({ city: text(), zip: text().optional() }),
  body: bytes(),
}, { key: "id" })

export const Reading = model("readings", {
  id: int(), place: int(16), level: int(32), heat: float(32), near: list(int(8)), marks: list(int(8).optional()),
}, { key: "id" })

const Sales = shape({
  country: Order.country,
  month: Order.at.trunc("month"),
  revenue: Order.price.mul(Order.quantity).sum(),
  buyers: Order.customer_id.countDistinct(),
})

export const queries = {
  // Steps
  "whole table": (db: Database) => db.table(Order),
  "where all": (db: Database) =>
    db.table(Order).where(Order.price.gt("10.00"), Order.country.eq("ES")).where(Order.quantity.ge(2)),
  "where any": (db: Database) =>
    db.table(Order).where(Order.country.isIn(["ES", "PT"]).or(Order.coupon.isNull()), Order.price.lt(5).not()),
  "the example of the plan": (db: Database) => db.table(Order)
    .where(Order.at.ge("2026-01-01"))
    .select(Sales)
    .orderBy(Sales.revenue.desc())
    .limit(10, { per: Sales.month }),
  "select columns and calculations": (db: Database) =>
    db.table(Order).select({ id: Order.id, price: Order.price, total: Order.price.mul(Order.quantity) }),
  "select totals without groups": (db: Database) =>
    db.table(Order).select({ orders: count(), revenue: Order.price.sum().optional(), dearest: Order.price.max().optional() }),
  "a column keeps its model after select": (db: Database) =>
    db.table(Order).select({ country: Order.country, orders: count() }).orderBy(Order.country, s => s.orders.desc()),
  "select a model by name": (db: Database) =>
    db.table(Order).select({ id: Order.customer_id, name: Order.country, country: Order.country }).select(Customer),
  "with columns adds and replaces": (db: Database) =>
    db.table(Order).withColumns({ price: Order.price.mul(2), total: Order.price.mul(Order.quantity) }),
  "columns by name": (db: Database) => db.table(Order)
    .where(s => s.price.gt(5), s => s.country.ne("ES"))
    .select(s => ({ country: s.country, revenue: s.price.sum() }))
    .where(s => s.revenue.gt(100)),
  "join inner": (db: Database) => db.table(Order)
    .join(db.table(Customer), Order.customer_id.eq(Customer.id))
    .select({ id: Order.id, name: Customer.name }),
  "join left with an optional answer": (db: Database) => db.table(Order)
    .join(db.table(Customer), Order.customer_id.eq(Customer.id), "left")
    .select({ order: Order.id, name: Customer.name.optional(), known: Customer.name.fillNull("?") }),
  "join right": (db: Database) => db.table(Order)
    .join(db.table(Customer), Order.customer_id.eq(Customer.id), "right")
    .select({ id: Customer.id, price: Order.price.optional() }),
  "join full": (db: Database) => db.table(Order)
    .join(db.table(Customer), Order.customer_id.eq(Customer.id).and(Order.country.eq(Customer.country)), "full")
    .select({ order: Order.id.optional(), customer: Customer.id.optional() }),
  "join semi": (db: Database) =>
    db.table(Order).join(db.table(Customer).where(Customer.country.eq("PT")), Order.customer_id.eq(Customer.id), "semi"),
  "join anti": (db: Database) => db.table(Order).join(db.table(Customer), Order.customer_id.eq(Customer.id), "anti"),
  "join by name keeps the column once": (db: Database) => {
    const people = db.table(Customer).select({ customer_id: Customer.id, name: Customer.name })
    return db.table(Order).select({ customer_id: Order.customer_id, price: Order.price }).join(people, "customer_id")
  },
  "join by name right": (db: Database) => {
    const people = db.table(Customer).select({ customer_id: Customer.id, name: Customer.name })
    return db.table(Order).select({ price: Order.price, customer_id: Order.customer_id }).join(people, "customer_id", "right")
  },
  "join by name full": (db: Database) => {
    const people = db.table(Customer).select({ customer_id: Customer.id, name: Customer.name })
    return db.table(Order).select({ customer_id: Order.customer_id, price: Order.price }).join(people, "customer_id", "full")
  },
  "join by name semi": (db: Database) => db.table(Order).join(db.table(Customer), "country", "semi"),
  "join with itself": (db: Database) => {
    const Other = alias(Order)
    return db.table(Order)
      .join(db.table(Other), Order.country.eq(Other.country).and(Order.price.lt(Other.price)))
      .select({ id: Order.id, dearer: Other.id })
  },
  "order by several": (db: Database) => db.table(Order).orderBy(
    Order.country, Order.price.desc(), Order.coupon.asc({ nullsFirst: true }), Order.at.desc({ nullsFirst: true })),
  "limit and skip": (db: Database) => db.table(Order).orderBy(Order.id).limit(20, { skip: 40 }),
  "limit per several": (db: Database) =>
    db.table(Order).orderBy(Order.price.desc()).limit(3, { per: [Order.country, Order.at.year()] }),
  "distinct rows": (db: Database) => db.table(Order).select({ country: Order.country }).distinct(),
  "union of two": (db: Database) => db.table(Order).select({ place: Order.country, amount: Order.quantity })
    .union(db.table(Customer).select({ place: Customer.country, amount: Customer.name.length() }))
    .distinct(),
  "explode a list": (db: Database) => db.table(Visit)
    .explode(s => s.tags)
    .select(s => ({ tag: s.tags, visits: count() }))
    .orderBy(s => s.visits.desc()),
  "explode split text": (db: Database) => db.table(Visit)
    .withColumns({ word: Visit.page.split("/") })
    .explode(s => s.word)
    .select(s => ({ word: s.word })),
  "two totals in two steps": (db: Database) => db.table(Order)
    .select({ customer_id: Order.customer_id, spent: Order.price.sum() })
    .select(s => ({ average: s.spent.avg().optional(), customers: count() })),
  "filter after a total": (db: Database) =>
    db.table(Order).select(Sales).where(Sales.revenue.gt(1000), Sales.buyers.ge(10)),

  // Files
  "read parquet with a model": (db: Database) => db.read("s3://raw/orders/*.parquet", Order).where(Order.quantity.gt(1)),
  "read csv and skip bad rows": (db: Database) => db.read("s3://raw/orders/*.csv.gz", Order, { badRows: "skip" }),
  "read json and keep bad rows": (db: Database) =>
    db.read("s3://raw/customers/*.jsonl", Customer, { badRows: "keep" }).where(s => s.bad_row.isNull().not()),
  "read with a given format": (db: Database) => db.read("s3://raw/customers/2026", Customer, { format: "csv" }),
  "join files with a table": (db: Database) => db.table(Order)
    .join(db.read("s3://raw/customers.parquet", Customer), Order.customer_id.eq(Customer.id))
    .select({ id: Order.id, name: Customer.name }),

  // Totals over other rows
  "over everything": (db: Database) =>
    db.table(Order).select({ id: Order.id, share: Order.price.div(Order.price.sum().over()) }),
  "over groups": (db: Database) =>
    db.table(Order).withColumns({ usual: Order.price.avg().over({ per: [Order.country, Order.at.year()] }) }),
  "over the rows so far": (db: Database) =>
    db.table(Order).select({ id: Order.id, so_far: Order.quantity.sum().over({ per: Order.country, orderBy: Order.at }) }),
  "over the last rows": (db: Database) =>
    db.table(Order).select({ id: Order.id, recent: Order.price.max().over({ orderBy: [Order.at, Order.id.desc()], last: 7 }) }),
  "over the last days": (db: Database) => db.table(Order)
    .select({ at: Order.at, sold: Order.quantity.sum() })
    .select(s => ({ at: s.at, week: s.sold.sum().over({ orderBy: s.at, last: { days: 7 } }) })),
  ranks: (db: Database) => {
    const dearest = Order.price.desc()
    return db.table(Order).select({
      id: Order.id,
      place: rank().over({ per: Order.country, orderBy: dearest }),
      dense: denseRank().over({ per: Order.country, orderBy: dearest }),
      number: rowNumber().over({ orderBy: Order.id }),
      quarter: buckets(4).over({ orderBy: dearest }),
    })
  },
  neighbours: (db: Database) => {
    const visits = { per: Order.customer_id, orderBy: Order.at }
    return db.table(Order).select({
      id: Order.id,
      before: Order.price.previous().over(visits),
      two_before: Order.quantity.previous(2, 0).over(visits),
      after: Order.price.next().over(visits),
      opening: Order.price.first().over(visits),
      latest: Order.price.last().over(visits),
    })
  },

  // Functions
  "math on decimals and ints": (db: Database) => db.table(Order).select({
    plus: Order.price.add(1), minus: value(1).sub(Order.price), times: Order.price.mul("1.21"), over: Order.price.div(3),
    rest: Order.price.mod(10), half: Order.quantity.floordiv(2), ratio: Order.quantity.div(2), taxed: Order.quantity.mul("0.21"),
    negative: Order.price.neg(), size: Order.price.abs(), whole: Order.price.round(), tenths: Order.price.round(1),
    floor: Order.price.floor(), ceil: Order.price.ceil(), sign: Order.price.sign(),
  }),
  "math on small numbers": (db: Database) => {
    const { place, level, heat } = Reading
    return db.table(Reading).select({
      half: place.floordiv(2), more: place.add(1), less: value(1000).sub(place), times: place.mul(3), rest: place.mod(10), ratio: place.div(2),
      both: level.floordiv(place), part: place.mul(0.5), exact: place.mul("0.05"), total: place.sum().over(),
      most: greatest(place, 5), filled: place.nullIf(100000).fillNull(0), kind: when(place.gt(100000), 1).otherwise(place),
      warm: heat.mul(0.5), warmer: heat.add(1), cold: heat.div(2),
    })
  },
  "rounding a decimal": (db: Database) => db.table(Order).select({
    whole: Order.price.round(), tens: Order.price.round(-1), same: Order.price.round(5), mean: Order.price.round().avg().over(),
    up: Order.price.round().gt(Order.price), either: when(Order.quantity.gt(1), Order.price.round()).otherwise(Order.price),
  }),
  "lists of small numbers": (db: Database) => {
    const { near, marks } = Reading
    return db.table(Reading).select({
      has: marks.listContains(7), never: marks.listContains(300), first: near.listGet(0), same: near.eq(marks), alike: marks.sameAs(near),
      either: when(Reading.place.gt(0), near).otherwise(marks), other: when(Reading.place.gt(0), marks).otherwise(near),
      before: near.listGet(0).previous(1, 0).over({ orderBy: Reading.id }),
    })
  },
  "union of lists": (db: Database) => db.table(Reading).select({ id: Reading.id, seen: Reading.near })
    .union(db.table(Reading).select({ id: Reading.id, seen: Reading.marks })),
  "not a number as a value": (db: Database) => db.table(Visit).select({
    odd: Visit.seconds.isIn([NaN]), visits: count(), most: when(Visit.paid, NaN).otherwise(0).max(),
  }),
  "infinities in totals": (db: Database) => {
    const paid = (yes: number) => when(Visit.paid, yes)
    return db.table(Visit).select({
      up: paid(Infinity).otherwise(Visit.seconds).percentile(0.5).optional(), down: paid(-Infinity).otherwise(Visit.seconds).percentile(0.5).optional(),
      both: paid(Infinity).otherwise(-Infinity).percentile(0.3).optional(), all: paid(Infinity).percentile(0.25).optional(),
      still: Visit.id.sub(Visit.id).correlation(paid(Infinity).otherwise(Visit.seconds)).optional(),
      moves: Visit.id.correlation(paid(Infinity).otherwise(Visit.seconds)).optional(),
    })
  },
  "a filter after what fails": (db: Database) => db.table(Visit)
    .withColumns({ share: Visit.id.div(Visit.id.sub(1)), place: rowNumber().over({ orderBy: Visit.id }) })
    .explode(s => s.tags).where(Visit.id.toFloat().ceil().gt(1)).select(s => ({ share: s.share, place: s.place })),
  "an empty condition before what fails": (db: Database) => db.table(Order).where(Order.coupon.ne("X"))
    .where(Order.quantity.div(Order.coupon.fillNull("").length()).gt(1)).select({ id: Order.id }),
  "a filter on one side of a full join": (db: Database) => db.table(Order)
    .withColumns({ share: Order.quantity.div(Order.quantity.sub(1)) })
    .join(db.table(Customer), Order.customer_id.eq(Customer.id), "full")
    .where(Order.quantity.toFloat().gt(1), Order.quantity.fillNull(0).gt(1)).select(s => ({ id: Order.id.optional(), share: s.share.optional() })),
  "a full join that asks one side only": (db: Database) => db.table(Order)
    .join(db.table(Customer), Order.coupon.eq(Order.country), "full")
    .select({ name: Customer.name.optional(), either: Order.coupon.fillNull(Order.country).optional() }),
  "a value next to a total": (db: Database) => db.table(Order).where(Order.quantity.gt(1000))
    .select({ label: concat("all ", "orders"), revenue: Order.price.sum().optional(), orders: count() }),
  "windows over values": (db: Database) => db.table(Visit).select({
    id: Visit.id, place: rowNumber().over({ orderBy: [Visit.seconds.eq(NaN), Visit.id] }),
    total: Visit.weight.fillNull(NaN).sum().over({ per: Visit.page }),
  }),
  "math on floats": (db: Database) => {
    const x = Visit.seconds
    return db.table(Visit).select({
      root: x.sqrt(), square: x.pow(2), cube: x.pow(3), e: x.exp(), ln: x.ln(), log10: x.log10(), log2: x.log2(), sin: x.sin(),
      cos: x.cos(), tan: x.tan(), angle: x.atan2(1.5), sized: x.abs().mul(0.5).add(1), id_too: Visit.id.mul(0.5),
      weighted: x.mul(Visit.weight),
    })
  },
  comparisons: (db: Database) => db.table(Order).select({
    eq: Order.country.eq("ES"), ne: Order.country.ne("ES"), lt: Order.price.lt(10), le: Order.price.le("9.99"),
    gt: Order.quantity.gt(1), ge: Order.at.ge("2026-01-31"), between: Order.price.between(5, "7.5"),
    one_of: Order.quantity.isIn([1, 2, 3]), empty: Order.coupon.isNull(), same: Order.coupon.sameAs("X"),
    greatest: greatest(Order.price, Order.price.mul(2)), least: least(Order.quantity, 10), coupon: Order.coupon.eq(Order.country),
  }),
  conditions: (db: Database) => {
    const cheap = Order.price.lt(10), spanish = Order.country.eq("ES")
    return db.table(Order).select({
      both: cheap.and(spanish), either: cheap.or(spanish), neither: cheap.or(spanish).not(),
      size: when(Order.price.gt(100), "big").when(Order.price.gt(10), "medium").otherwise("small"),
      maybe: when(spanish, Order.price), money: when(spanish, Order.price).otherwise(0), mixed: when(spanish, 1).otherwise("0.5"),
    })
  },
  "empty values": (db: Database) => db.table(Order).select({
    coupon: Order.coupon.fillNull("none"), first: Order.coupon.fillNull(Order.country), safe: Order.price.div(Order.quantity.nullIf(0)),
  }),
  "text functions": (db: Database) => {
    const { page } = Visit
    return db.table(Visit).select({
      lower: page.lower(), upper: page.upper(), title: page.title(), trim: page.trim(), start: page.trimStart(), end: page.trimEnd(),
      length: page.length(), contains: page.contains("shop"), starts: page.startsWith("/"), ends: page.endsWith(".html"),
      find: page.find("?"), matches: page.matches(/^\/\d+/), extract: page.extract(/\/(\w+)\/(\d+)/, 2), whole: page.extract(/\d+/),
      replace: page.replace("-", " "), digits: page.replaceMatches(/\D+/, ""), slice: page.slice(0, 2), rest: page.slice(1),
      split: page.split("/"), joined: concat(page, "#", Visit.address.field("city")), left: page.padStart(10, "0"), right: page.padEnd(10),
      repeat: page.repeat(2), reverse: page.reverse(), sha: page.sha256(),
    })
  },
  "date functions": (db: Database) => {
    const { at } = Order, { started } = Visit
    return db.table(Order).join(db.table(Visit), Order.quantity.eq(Visit.id)).select({
      year: at.year(), quarter: at.quarter(), month: at.month(), week: at.week(), day: at.day(), weekday: at.weekday(),
      day_of_year: at.dayOfYear(), first: at.trunc("quarter"), last: at.lastDay(), next_week: at.addDays(7), week_ago: at.addDays(-7),
      later: at.addDays(Order.quantity), next_month: at.addMonths(1), days: at.daysUntil("2026-12-31"), months: at.monthsUntil("2026-12-31"),
      text: at.format("dd/MM/yyyy"), hour: started.hour(), minute: started.minute(), second: started.second(),
      hourly: started.truncTime("hour"), started_on: started.trunc("day"), soon: started.addSeconds(90), sooner: started.addSeconds(-300),
      took: started.secondsUntil(Visit.ended), there: started.inZone("Europe/Madrid"), old: started.lt("2026-01-02T03:04:05.678901Z"),
    })
  },
  conversions: (db: Database) => {
    const { page } = Visit
    return db.table(Visit).select({
      text: Visit.id.toText(), number: page.toInt(), number_or_not: page.toInt({ errors: "null" }), real: page.toFloat(),
      money: page.toDecimal(12, 2), money_or_not: page.toDecimal(12, 2, { errors: "null" }), yes: page.toBool(), day: Visit.started.toDate(),
      day_from_text: page.toDate("dd/MM/yyyy", { errors: "null" }), plain_day: page.toDate({ errors: "null" }), moment: page.toTimestamp(),
      since_1970: Visit.id.toTimestamp(),
    })
  },
  "lists and records": (db: Database) => db.table(Visit).select({
    many: Visit.tags.listLength(), news: Visit.tags.listContains("new"), first: Visit.tags.listGet(0), city: Visit.address.field("city"),
    zip: Visit.address.field("zip"), body: Visit.body.eq(new Uint8Array([0, 255])),
  }),
  totals: (db: Database) => db.table(Visit).select({
    page: Visit.page, visits: count(), ended: Visit.ended.count(), days: Visit.started.trunc("day").countDistinct(),
    about: Visit.id.countDistinct({ error: 0.01 }), pairs: Visit.id.countDistinct(Visit.page), total: Visit.seconds.sum(),
    ids: Visit.id.sum(), mean: Visit.id.avg(), shortest: Visit.seconds.min(), longest: Visit.seconds.max(),
    median: Visit.seconds.percentile(0.5), p95: Visit.id.percentile(0.95, { error: 0.01 }), spread: Visit.seconds.stddev(),
    variance: Visit.seconds.variance(), together: Visit.seconds.correlation(Visit.weight), any_paid: Visit.paid.any(),
    all_paid: Visit.paid.all(), first_page: Visit.address.minBy(Visit.started), last_id: Visit.id.maxBy(Visit.started),
    ids_list: Visit.id.toList(),
  }),
  "totals of decimals": (db: Database) => db.table(Order).select({
    country: Order.country, total: Order.price.sum(), mean: Order.price.avg(), median: Order.price.percentile(0.5),
    net: Order.price.mul("0.79").sum().div(count()),
  }),

  // OLTP
  "oltp filter sort and limit": (db: Database) => db.table(Customer)
    .where(Customer.country.isIn(["ES", "PT"]), Customer.name.isNull().not())
    .select({ id: Customer.id, person: Customer.name })
    .orderBy(Customer.id.desc())
    .limit(10, { skip: 20 }),
}
