# Coming from PySpark

What you wrote and what you write now. Each group below does the same with the same data in PySpark, Python and
TypeScript, and the rows are the same.

There is no session, no cluster to set up and nothing to `cache` or `repartition`. The server is already running, and
it decides how to divide the work. A query is a list of steps, as before, and nothing runs until you ask for rows.

This page goes on from [Your first query](first-query.md). To run it too, start the server with
`NABEDRA_FILES`, as in [Files](files.md):

```sh
NABEDRA_FILES=s3://practice/files nabedra database serve
```

Then make two files, here and in the bucket:

```sh
mkdir -p shop
cat > shop/customers.csv <<'END'
id,name,country
ana,Ana,ES
rui,Rui,PT
eva,Eva,FR
END
cat > shop/orders.csv <<'END'
id,customer,placed_at,price,tags
1,ana,2026-11-28T23:30:00Z,25.00,new;gift
2,rui,2026-12-01T10:00:00Z,20.00,new
3,ana,2026-12-02T09:15:00Z,7.50,gift
4,ana,2026-12-04T18:00:00Z,,late
5,rui,2026-12-20T12:00:00Z,32.10,late;gift
END
for file in shop/customers.csv shop/orders.csv; do
  curl --fail --silent --show-error -T $file --aws-sigv4 aws:amz:us-east-1:s3 \
    --user practice:only-for-practice http://127.0.0.1:9000/practice/files/$file
done
```

## Open the data

```python pyspark
from pyspark.sql import SparkSession, Window, functions as F

spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").getOrCreate()
customers = spark.read.csv("shop/customers.csv", header=True, schema="id STRING, name STRING, country STRING")
orders = spark.read.csv("shop/orders.csv", header=True,
                        schema="id BIGINT, customer STRING, placed_at TIMESTAMP, price DECIMAL(12,2), tags STRING")
```

```python
from datetime import datetime, timedelta
from decimal import Decimal
from nabedra import Column, Database, Model, col, column, count, rank, when

class Customer(Model):
    id: Column[str]
    name: Column[str]
    country: Column[str]

class Order(Model):
    id: Column[int]
    customer: Column[str]
    placed_at: Column[datetime]
    price: Column[Decimal | None] = column(digits=12, scale=2)
    tags: Column[str]

db = Database("http://127.0.0.1:8000", mode="olap")
customers = db.read("s3://practice/files/shop/customers.csv", Customer)
orders = db.read("s3://practice/files/shop/orders.csv", Order)
```

```typescript
import { count, Database, decimal, int, rank, shape, text, timestamp, when } from "nabedra"

const Customer = shape({ id: text(), name: text(), country: text() })
const Order = shape({
  id: int(), customer: text(), placed_at: timestamp(), price: decimal(12, 2).optional(), tags: text(),
})

const db = new Database("http://127.0.0.1:8000", { mode: "olap" })
const customers = db.read("s3://practice/files/shop/customers.csv", Customer)
const orders = db.read("s3://practice/files/shop/orders.csv", Order)
```

A table is the same with `db.table(Order)`. A column is `Order.price` instead of `F.col("price")`, so your editor
knows it. For a column that a step before made, write `col.revenue`, or `s => s.revenue` in TypeScript.

## Filter and calculate

```python pyspark
cheap = orders.filter((F.col("price") < 10) | F.col("price").isNull()).select("id", "price")
sized = orders.withColumn("size", F.when(F.col("price") > 20, "big").otherwise("small"))
filled = orders.fillna({"price": 0}).select("id", (F.col("price") * 2).alias("double"))
```

```python
cheap = orders.where((Order.price < 10) | Order.price.is_null()).select(Order.id, Order.price)
sized = orders.with_columns(size=when(Order.price > 20, "big").otherwise("small"))
filled = orders.select(Order.id, double=Order.price.fill_null(0) * 2)
```

```typescript
const cheap = orders.where(Order.price.lt(10).or(Order.price.isNull())).select({ id: Order.id, price: Order.price })
const sized = orders.withColumns({ size: when(Order.price.gt(20), "big").otherwise("small") })
const filled = orders.select({ id: Order.id, double: Order.price.fillNull(0).mul(2) })
```

## Add up groups

There is no `groupBy`. In a `select` with a total, the other columns are the groups. A `where` after it looks at the
totals:

```python pyspark
sales = orders.groupBy("customer").agg(F.sum("price").alias("revenue"), F.count("*").alias("orders"))
good = sales.filter(F.col("revenue") > 40)
buyers = orders.agg(F.countDistinct("customer").alias("buyers"), F.max("price").alias("highest"))
```

```python
sales = orders.select(Order.customer, revenue=Order.price.sum(), orders=count())
good = sales.where(col.revenue > 40)
buyers = orders.select(buyers=Order.customer.count_distinct(), highest=Order.price.max())
```

```typescript
const sales = orders.select({ customer: Order.customer, revenue: Order.price.sum(), orders: count() })
const good = sales.where(s => s.revenue.gt(40))
const buyers = orders.select({ buyers: Order.customer.countDistinct(), highest: Order.price.max() })
```

For a `pivot`, write one total for each new column:

```python pyspark
wide = orders.groupBy(F.trunc("placed_at", "month").alias("month")).pivot("customer", ["ana", "rui"]).agg(F.sum("price"))
```

```python
wide = orders.select(
    month=Order.placed_at.to_date().trunc("month"),
    ana=when(Order.customer == "ana", Order.price).sum(),
    rui=when(Order.customer == "rui", Order.price).sum(),
)
```

```typescript
const wide = orders.select({
  month: Order.placed_at.toDate().trunc("month"),
  ana: when(Order.customer.eq("ana"), Order.price).sum(),
  rui: when(Order.customer.eq("rui"), Order.price).sum(),
})
```

## Join

```python pyspark
named = orders.join(customers, orders.customer == customers.id).select(customers.name, orders.price)
silent = customers.join(orders, customers.id == orders.customer, "left_anti")
spent = (customers.join(orders, customers.id == orders.customer, "left")
         .groupBy(customers.name).agg(F.coalesce(F.sum(orders.price), F.lit(0)).alias("spent")))
```

```python
named = orders.join(customers, on=Order.customer == Customer.id).select(Customer.name, Order.price)
silent = customers.join(orders, on=Customer.id == Order.customer, how="anti")
spent = (customers.join(orders, on=Customer.id == Order.customer, how="left")
         .select(Customer.name, spent=Order.price.sum().fill_null(0)))
```

```typescript
const named = orders.join(customers, Order.customer.eq(Customer.id)).select({ name: Customer.name, price: Order.price })
const silent = customers.join(orders, Customer.id.eq(Order.customer), "anti")
const spent = customers.join(orders, Customer.id.eq(Order.customer), "left")
  .select({ name: Customer.name, spent: Order.price.sum().fillNull(0) })
```

## Look at other rows

`over` takes the groups and the order directly, without a `Window`:

```python pyspark
by_time = Window.partitionBy("customer").orderBy("placed_at")
by_seconds = Window.partitionBy("customer").orderBy(F.col("placed_at").cast("long"))
ranked = orders.withColumn("place", F.rank().over(Window.partitionBy("customer").orderBy(F.desc("price"))))
running = orders.withColumn("so_far", F.sum("price").over(by_time))
change = orders.withColumn("before", F.lag("price").over(by_time))
week = orders.withColumn("week", F.sum("price").over(by_seconds.rangeBetween(-7 * 86400 + 1, 0)))
latest = (orders.withColumn("n", F.row_number().over(Window.partitionBy("customer").orderBy(F.desc("placed_at"))))
          .filter("n = 1").drop("n"))
```

```python
ranked = orders.with_columns(place=rank().over(Order.customer, order_by=Order.price.desc()))
running = orders.with_columns(so_far=Order.price.sum().over(Order.customer, order_by=Order.placed_at))
change = orders.with_columns(before=Order.price.previous().over(Order.customer, order_by=Order.placed_at))
week = orders.with_columns(
    week=Order.price.sum().over(Order.customer, order_by=Order.placed_at, last=timedelta(days=7)))
latest = orders.order_by(Order.placed_at.desc()).limit(1, per=Order.customer)
```

```typescript
const byTime = { per: Order.customer, orderBy: Order.placed_at }
const ranked = orders.withColumns({ place: rank().over({ per: Order.customer, orderBy: Order.price.desc() }) })
const running = orders.withColumns({ so_far: Order.price.sum().over(byTime) })
const change = orders.withColumns({ before: Order.price.previous().over(byTime) })
const week = orders.withColumns({ week: Order.price.sum().over({ ...byTime, last: { days: 7 } }) })
const latest = orders.orderBy(Order.placed_at.desc()).limit(1, { per: Order.customer })
```

## Dates, text and lists

```python pyspark
hours = orders.select("id", F.hour(F.from_utc_timestamp("placed_at", "Europe/Madrid")).alias("hour"))
days = orders.select("id", F.date_format("placed_at", "dd/MM/yyyy").alias("day"))
tags = orders.select("id", F.explode(F.split("tags", ";")).alias("tag"))
short = customers.select(F.upper(F.substring("name", 1, 2)).alias("short"))
numbers = orders.select("id", F.col("tags").try_cast("int").alias("number"))
```

```python
hours = orders.select(Order.id, hour=Order.placed_at.in_zone("Europe/Madrid").hour())
days = orders.select(Order.id, day=Order.placed_at.format("dd/MM/yyyy"))
tags = orders.select(Order.id, tag=Order.tags.split(";")).explode(col.tag)
short = customers.select(short=Customer.name.slice(0, 2).upper())
numbers = orders.select(Order.id, number=Order.tags.to_int(errors="null"))
```

```typescript
const hours = orders.select({ id: Order.id, hour: Order.placed_at.inZone("Europe/Madrid").hour() })
const days = orders.select({ id: Order.id, day: Order.placed_at.format("dd/MM/yyyy") })
const tags = orders.select({ id: Order.id, tag: Order.tags.split(";") }).explode(s => s.tag)
const short = customers.select({ short: Customer.name.slice(0, 2).upper() })
const numbers = orders.select({ id: Order.id, number: Order.tags.toInt({ errors: "null" }) })
```

## Whole rows

```python pyspark
countries = customers.select("country").distinct()
twice = countries.union(countries)
best = orders.orderBy(F.desc("price")).limit(2)
fewer = orders.drop("tags", "placed_at")
```

```python
countries = customers.select(Customer.country).distinct()
twice = countries.union(countries)
best = orders.order_by(Order.price.desc()).limit(2)
fewer = orders.select(Order.id, Order.customer, Order.price)
```

```typescript
const countries = customers.select({ country: Customer.country }).distinct()
const twice = countries.union(countries)
const best = orders.orderBy(Order.price.desc()).limit(2)
const fewer = orders.select({ id: Order.id, customer: Order.customer, price: Order.price })
```

## Get the rows and save them

```python pyspark
sales.write.mode("overwrite").saveAsTable("sales")
saved = spark.table("sales")
```

```python
sales.save("sales", mode="replace")
saved = db.table("sales")
```

```typescript
await sales.save("sales", "replace")
const saved = await db.table("sales")
```

| PySpark | Python | TypeScript |
| --- | --- | --- |
| `df.collect()` | `query.collect()` | `await query.collect()` |
| `df.toLocalIterator()` | `for row in query` | `for await (const row of query)` |
| `df.show()`, `df.count()` | The same | The same, with `await` |
| `df.toPandas()` | `query.to_pandas()` | |
| `df.explain()` | `print(query.explain())` | `console.log(await query.explain())` |
| `df.write.mode("append")` | `query.save("t", mode="append", job="2026-12-24")` | `query.save("t", "append", { job: "2026-12-24" })` |
| `MERGE INTO`, with Delta Lake | `query.save("t", mode="merge")` | `query.save("t", "merge")` |
| `df.write.parquet(path)` | `db.table("sales").export(path)` | `(await db.table("sales")).export(path)` |

With a `job`, repeating a daily load adds nothing twice.

## What gives another answer

Read this list before you move a job. PySpark here is version 4.

| | PySpark | Here |
| --- | --- | --- |
| Sorting upwards | Empty values are first | Last, in both directions. `asc(nulls_first=True)` puts them first |
| `substring`, `locate` | Count from 1, and 0 means not found | `slice` and `find` count from 0, and -1 means not found |
| `dayofweek`, `weekday` | Sunday is 1, or Monday is 0 | `weekday` gives 1 for Monday to 7 for Sunday |
| `split` | Cuts at a pattern | Cuts at a text, so `split(".")` cuts at points |
| `regexp_extract` without a match | An empty text | An empty value, which is `None` or `null` |
| Patterns | Those of Java | No looking ahead or behind and no references to groups. `$` is the very end |
| `date_add` of a timestamp | Gives a date | `add_days` keeps the time |
| `floor`, `ceil` of NaN | Give 0 | An error |
| A sum of floats | Can change a little each time | Always the exact sum, rounded once |
| `"2f"` to a float | 2.0 | An error, or empty with `errors="null"` |

A division by zero, a number that doesn't fit and a text that isn't a number are errors, as in PySpark 4. In
PySpark 3 they were empty. `a / b.null_if(0)` and `to_int(errors="null")` give empty values here.

## What has no replacement

- Python functions inside a query (`udf`, `pandas_udf`, `mapInPandas`). Write it with the functions there are, or
  read the rows and calculate in your program.
- SQL text (`spark.sql`).
- Changing the plan while the query runs, from what its first part saw (adaptive execution).
- Tables of Iceberg, Hudi or Delta Lake as a source. Parquet, CSV and JSON files can be read.
- Machine learning (`pyspark.ml`). [Batches for training](../../orm/python/docs/streaming.md) go to PyTorch.
- Reading a stream without an end (`readStream`). Load new files with `load` as often as you need.
