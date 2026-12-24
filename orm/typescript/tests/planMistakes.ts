/**
 * The wrong questions of orm/contract/olap/plan-vectors.json as TypeScript writes them, by the same names. plan.test.mjs checks
 * what each one says and that the error points at its line here. Where the types refuse a line before it runs, a
 * @ts-expect-error says so, and tsc fails if they stop doing it.
 */
import { bool, concat, count, decimal, greatest, int, model, rank, shape, when, type Database } from "../dist/index.js"
import { Customer, Order, Reading, Visit } from "./planQueries.js"

export const mistakes: Record<string, (db: Database) => unknown> = {
  // Columns
  // @ts-expect-error
  "a misspelled column": db => db.table(Order).where(Order.contry.eq("ES")),
  // @ts-expect-error
  "a column that is not there": db => db.table(Order).where(Order.colour.eq("red")),
  // @ts-expect-error
  "a misspelled name of this step": db => db.table(Order).select({ country: Order.country, revenue: Order.price.sum() }).orderBy(s => s.revenu),
  // @ts-expect-error
  "a name that is not in this step": db => db.table(Order).select({ country: Order.country, revenue: Order.price.sum() }).where(s => s.stock.gt(1)),
  "a table that was not joined": db => db.table(Order).where(Customer.name.eq("Ana")),
  "a column that select left out": db => db.table(Order).select({ country: Order.country, orders: count() }).where(Order.price.gt(5)),
  "a column that was replaced": db => db.table(Order).withColumns({ price: Order.price.mul(2) }).where(Order.price.gt(5)),
  "a name that two tables have": db =>
    // @ts-expect-error
    db.table(Order).join(db.table(Customer), Order.customer_id.eq(Customer.id)).where(s => s.country.eq("ES")),
  "an answer with two equal names": db => db.table(Order).join(db.table(Customer), Order.customer_id.eq(Customer.id)).collect(),

  // Types
  // @ts-expect-error
  "a text compared with a number": db => db.table(Order).where(Order.country.eq(5)),
  // @ts-expect-error
  "a date compared with a year": db => db.table(Order).where(Order.at.ge(2026)),
  // @ts-expect-error
  "two columns of different types": db => db.table(Order).where(Order.price.eq(Order.country)),
  "a float with a decimal": db =>
    // @ts-expect-error
    db.table(Order).join(db.table(Visit), Order.quantity.eq(Visit.id)).select({ both: Visit.seconds.mul(Order.price) }),
  // @ts-expect-error
  "the sum of a text": db => db.table(Order).select({ total: Order.country.sum() }),
  // @ts-expect-error
  "the average of a date": db => db.table(Order).select({ mean: Order.at.avg() }),
  // @ts-expect-error
  "a text function on a number": db => db.table(Order).where(Order.price.contains("5")),
  // @ts-expect-error
  "a date function on a text": db => db.table(Order).select({ year: Order.country.year() }),
  // @ts-expect-error
  "the hour of a date": db => db.table(Order).select({ hour: Order.at.hour() }),
  // @ts-expect-error
  "two texts added": db => db.table(Order).select({ both: Order.country.add(Order.id) }),
  // @ts-expect-error
  "two dates subtracted": db => db.table(Order).select({ days: Order.at.sub("2026-12-31") }),
  // @ts-expect-error
  "a date plus a number": db => db.table(Order).select({ later: Order.at.add(7) }),
  // @ts-expect-error
  "a number joined to a text": db => db.table(Order).select({ label: concat(Order.country, Order.price) }),
  // @ts-expect-error
  "a when with two types": db => db.table(Order).select({ size: when(Order.price.gt(100), "big").otherwise(5) }),
  // @ts-expect-error
  "an empty text filled with a number": db => db.table(Order).select({ coupon: Order.coupon.fillNull(Order.price) }),
  // @ts-expect-error
  "the greatest of two types": db => db.table(Order).select({ most: greatest(Order.country, Order.price) }),
  // @ts-expect-error
  "a list that has other items": db => db.table(Visit).where(Visit.tags.listContains(3)),
  // @ts-expect-error
  "the length of a list that is a text": db => db.table(Visit).select({ many: Visit.page.listLength() }),
  // @ts-expect-error
  "a field that is not there": db => db.table(Visit).select({ town: Visit.address.field("town") }),

  // Options of functions
  // @ts-expect-error
  "a misspelled unit": db => db.table(Order).select({ month: Order.at.trunc("mounth") }),
  // @ts-expect-error
  "the hour as a date": db => db.table(Visit).select({ hour: Visit.started.trunc("hour") }),
  "a percentile out of a hundred": db => db.table(Order).select({ high: Order.price.percentile(95) }),

  "a column with too many digits": db => db.createTable(model("prices", { id: int(), amount: decimal(39, 0) }, { key: "id" })),
  "digits and scale the wrong way round": db => db.table(Order).select({ price: Order.country.toDecimal(2, 12) }),
  "a slice from the end": db => db.table(Order).select({ last: Order.country.slice(-3) }),
  "a pattern with percent signs": db => db.table(Order).select({ day: Order.at.format("%Y-%m-%d") }),
  // @ts-expect-error
  "one value instead of a list": db => db.table(Order).where(Order.country.isIn("ES")),
  // @ts-expect-error
  "an empty value in a list": db => db.table(Order).where(Order.coupon.isIn(["A", null])),

  // Conditions
  // @ts-expect-error
  "equal to nothing": db => db.table(Order).where(Order.coupon.eq(null)),
  // @ts-expect-error
  "different from nothing": db => db.table(Order).where(Order.coupon.ne(null)),
  // @ts-expect-error
  "a column that is not a condition": db => db.table(Order).where(Order.price),
  // @ts-expect-error
  "a condition in sql": db => db.table(Order).where("country = 'ES'"),
  "a total in where": db => db.table(Order).where(Order.price.sum().gt(100)),

  // Totals
  // @ts-expect-error
  "a total in with columns": db => db.table(Order).withColumns({ total: Order.price.sum() }),
  "a total of a total": db => db.table(Order).select({ most: Order.price.sum().max() }),
  "a total with a row": db => db.table(Order).select({ share: Order.price.div(Order.price.sum()) }),
  "totals and over in one step": db =>
    db.table(Order).select({ country: Order.country, total: Order.price.sum(), share: Order.price.max().over() }),
  // @ts-expect-error
  "over without a total": db => db.table(Order).select({ price: Order.price.over({ per: Order.country }) }),
  // @ts-expect-error
  "a rank without an order": db => db.table(Order).select({ place: rank().over({ per: Order.country }) }),
  // @ts-expect-error
  "a rank without over": db => db.table(Order).select({ place: rank() }),
  // @ts-expect-error
  "the last rows without an order": db => db.table(Order).select({ week: Order.price.sum().over({ last: 7 }) }),
  "the last days in the order of a text": db =>
    db.table(Order).select({ week: Order.price.sum().over({ orderBy: Order.country, last: { days: 7 } }) }),

  // Other steps
  // @ts-expect-error
  "an order by text": db => db.table(Order).orderBy("price"),
  "a negative limit": db => db.table(Order).limit(-1),
  // @ts-expect-error
  "a misspelled join": db => db.table(Order).join(db.table(Customer), Order.customer_id.eq(Customer.id), "lefft"),
  // @ts-expect-error
  "a join on a name of one side": db => db.table(Order).join(db.table(Customer), "customer_id"),
  "a table joined with itself": db => db.table(Order).join(db.table(Order), Order.id.eq(Order.id)),
  // @ts-expect-error
  "a join with a model": db => db.table(Order).join(Customer, Order.customer_id.eq(Customer.id)),
  // @ts-expect-error
  "a union with other columns": db => db.table(Order).union(db.table(Customer)),
  "a union with other types": db =>
    // @ts-expect-error
    db.table(Order).select({ id: Order.id, price: Order.price }).union(db.table(Customer).select({ id: Customer.id, name: Customer.name })),
  // @ts-expect-error
  "an explode of a text": db => db.table(Order).explode(Order.country),

  // Empty values in a typed answer
  "a left join in a filled answer": db =>
    db.table(Order).join(db.table(Customer), Order.customer_id.eq(Customer.id), "left").select(shape({ name: Customer.name })),
  "a total of nothing": db => db.table(Order).select(shape({ revenue: Order.price.sum() })),
  "a comparison with an empty value": db => db.table(Order).select({ cheap: Order.coupon.eq("CHEAP") }).select(shape({ cheap: bool() })),

  // Files and saving
  "files of an unknown kind": db => db.read("s3://raw/orders.dat", Order),
  // @ts-expect-error
  "the mode of pyspark": db => db.table(Order).save("orders_copy", "overwrite"),
  "a table name with a space": db => db.table(Order).save("best countries"),

  // The names of PySpark and pandas
  // @ts-expect-error
  "group by": db => db.table(Order).groupBy("country").sum("price"),
  // @ts-expect-error
  "filter ": db => db.table(Order).filter(Order.price.gt(5)),
  // @ts-expect-error
  "with column": db => db.table(Order).withColumn("total", Order.price.mul(2)),
  // @ts-expect-error
  "drop duplicates": db => db.table(Order).dropDuplicates(),
  // @ts-expect-error
  isin: db => db.table(Order).where(Order.country.isin("ES", "PT")),
  // @ts-expect-error
  cast: db => db.table(Order).select({ price: Order.price.cast("double") }),
  // @ts-expect-error
  alias: db => db.table(Order).select({ cost: Order.price.alias("cost") }),
  // @ts-expect-error
  lag: db => db.table(Order).select({ before: Order.price.lag(1) }),
  // @ts-expect-error
  "left semi": db => db.table(Order).join(db.table(Customer), Order.customer_id.eq(Customer.id), "left_semi"),

  "a value too large for the column": db => db.table(Reading).select({ more: Reading.place.add(100000) }),

  // OLTP
  "oltp join": db => db.table(Customer).join(db.table(Order), Order.customer_id.eq(Customer.id)),
  "oltp total": db => db.table(Customer).select({ country: Customer.country, people: count() }),
  "oltp text function": db => db.table(Customer).where(Customer.name.contains("a")),
  "oltp limit per": db => db.table(Customer).limit(3, { per: Customer.country }),
}
