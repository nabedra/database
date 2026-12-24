# Nabedra Python ORM

This is the Python client for a running Nabedra Database server. You describe a
table once as a class, and your editor then knows every column, every
calculation and every row that comes back. It needs Python 3.11 or newer and
nothing else.

## Get started

[Your first query](https://github.com/nabedra/database/blob/main/docs/guides/first-query.md)
starts a database on your computer, and the
[server guide](https://github.com/nabedra/database/blob/main/server/README.md)
one for others to use. Then install the client in a virtual environment and export the token you
gave the server:

```sh
python3.11 -m venv .venv
.venv/bin/python -m pip install 'nabedra[database]==0.5.1'
export NABEDRA_TOKEN='<same-token-configured-on-your-server>'
```

A whole program:

```python
from datetime import date
from decimal import Decimal
from nabedra import Column, Database, Model, count

class Order(Model, table="orders", key="id"):
    id: Column[str]
    customer: Column[str]
    country: Column[str]
    price: Column[Decimal]
    day: Column[date]

db = Database("http://127.0.0.1:8000", mode="olap")
orders = db.create_table(Order)
orders.insert(
    Order(id="a", customer="ana", country="ES", price=Decimal("25.00"), day=date(2026, 12, 1)),
    Order(id="b", customer="rui", country="PT", price=Decimal("20.00"), day=date(2026, 12, 2)),
)

for order in orders.where(Order.price > 22):
    print(order.id, order.price)
```

`key=` names the column that is different in every row. `create_table` makes the
table the first time. In later programs write `orders = db.table(Order)`.

A server is one of two kinds, and `mode=` says which one yours is. `"olap"`
answers questions over many rows, as here. `"oltp"`, the default, is for reading
and changing single rows, and takes only the simple steps:
`where`, `select` of plain columns, `order_by` and `limit`.

## Ask questions

A query is a list of steps, read from top to bottom. Each step sees the columns
that the step before it left.

```python
best = (
    orders
    .where(Order.day >= date(2026, 1, 1))
    .select(Order.country, revenue=Order.price.sum(), orders=count())
)
best.show()
```

```text
country  revenue  orders
-------  -------  ------
ES       25.0000       1
PT       20.0000       1
```

`select` with a total, such as `sum()` or `count()`, makes one row for each
different value of the other columns. There is no separate step for groups.

Building a query sends nothing. It runs when you ask for rows:

| Write | Get |
| --- | --- |
| `for row in query` | One row after another, for answers of any size |
| `query.collect()` | A list with every row |
| `query.first()` | The first row, or `None` |
| `query.count()` | How many rows |
| `query.show()` | A printed table of the first 20 |
| `query.save("name")` | A new table in the database |
| `query.to_pandas()`, `to_polars()`, `to_arrow()` | A table of that library. Install the library first |
| `query.explain()` | What the server will do |

If you know PySpark:

| PySpark | Here |
| --- | --- |
| `F.col("price")` | `Order.price` |
| `df.filter(...)` | `orders.where(...)` |
| `df.groupBy("country").agg(F.sum("price").alias("revenue"))` | `orders.select(Order.country, revenue=Order.price.sum())` |
| `df.withColumn("double", ...)` | `orders.with_columns(double=...)` |
| `df.orderBy(F.desc("price"))` | `orders.order_by(Order.price.desc())` |
| `F.rank().over(Window.partitionBy("country").orderBy("price"))` | `rank().over(Order.country, order_by=Order.price)` |
| `df.write.mode("overwrite").saveAsTable("best")` | `query.save("best", mode="replace")` |

When you write a name of PySpark or pandas, the error says the name here.

## Calculate

Columns work with `+ - * /` and have a method for everything else. Your editor
lists what each one has:

```python
from nabedra import when

orders.with_columns(
    with_tax=Order.price * Decimal("1.21"),
    rest=100 - Order.price,
    size=when(Order.price > 100, "big").otherwise("small"),
)
```

`with_columns` keeps the columns there are and adds these.

## Name the columns of an answer

A class without `table=` describes an answer. Your editor then knows its columns
too, and the next step can use them:

```python
class Sales(Model):
    country = Order.country
    month = Order.day.trunc("month")
    revenue = Order.price.sum()

sales = orders.select(Sales).where(Sales.revenue > 10)
for row in sales:
    print(row.country, row.month, row.revenue)  # str, date, Decimal
```

## Compare a row with others

`over` puts a total or a rank next to each row and keeps every row. This finds the
three best countries of each month:

```python
from nabedra import col, rank

winners = (
    orders
    .select(Sales)
    .with_columns(place=rank().over(Sales.month, order_by=Sales.revenue.desc()))
    .where(col.place <= 3)
)
```

The first arguments of `over` say which rows belong together. `col.place` is a
column of the step before, for one that no class has.

## Join tables

```python
class Customer(Model, table="customers", key="id"):
    id: Column[str]
    name: Column[str]

customers = db.table(Customer)
named = orders.join(customers, on=Order.customer == Customer.id).select(Customer.name, Order.price)
```

`how=` says which rows stay when there is no match:

| `how=` | Keeps |
| --- | --- |
| `"inner"`, the default | Only the pairs that match |
| `"left"`, `"right"`, `"full"` | Also the rows of that side, or of both, without a match |
| `"semi"`, `"anti"` | Only the left rows that have a match, or that have none |

When both sides have the column under one name, `on="country"` is enough.

## Change rows and tables

```python
orders.update("a", {"price": Decimal("26.00")})
orders.upsert(Order(id="c", customer="eva", country="FR", price=Decimal("7.50"), day=date(2026, 12, 3)))
found = orders.get("a")  # the row, or None
orders.delete("b")
```

`upsert` adds the row, or replaces the one with its key. `insert_many(rows)` adds a
list of up to 10,000 rows, all or none.

A table can get a new column. Add it to the model as `Column[str | None]`, then call
`orders.add_column(Order.note)`. `orders.drop()` deletes the whole table, and in an
OLAP one `orders.drop_column("note")` deletes a column. `orders.describe()` says what the server knows
about it: its id, its key and its columns.

## Files

The server reads Parquet, CSV and JSON files from its bucket:

```python
raw = db.read("s3://raw/orders/*.parquet", Order)
raw.where(Order.price > 0).save("clean_orders", mode="replace")

orders.load("s3://raw/2026-12-22.csv")  # adds the rows of a file to a table
```

Without a class, name the columns with `col`:

```python
db.read("s3://raw/visits/*.json").select(col.page, visits=count()).show()
```

`orders.export("s3://shared/orders")` writes a table as Parquet files that pandas, DuckDB
and Spark read. Whoever runs the server says which places it may use, with
`NABEDRA_FILES=s3://raw,s3://shared`.

## When something is wrong

Mistakes are found while the query is built, before anything is sent, and the
error points at your line:

```python
orders.where(Order.contry == "ES")
```

```text
nabedra.errors.QueryError: Order has no column "contry". Did you mean "country"?
report.py, line 12: orders.where(Order.contry == "ES")
```

The type checkers mypy and pyright find most of them before you run the program,
without a plugin.

A column that can be empty is `Column[str | None]`. A column of a left join can be
empty too, and so can a total without groups, which may have no rows to add up. In
a class for the answer write `.optional()` or `.fill_null(0)` there. The error says
when.

## Types

| Column | In your program |
| --- | --- |
| `Column[str]` | `str` |
| `Column[int]` | `int` of 64 bits. `column(bits=32)`, `16` or `8` takes less room |
| `Column[float]` | `float` of 64 bits, or `column(bits=32)` |
| `Column[Decimal]` | `Decimal`, with every digit. `column(digits=12, scale=2)` has 12 digits, 2 after the point |
| `Column[bool]` | `bool` |
| `Column[date]` | `date` |
| `Column[datetime]` | `datetime` with its time zone |
| `Column[bytes]` | `bytes` |
| `Column[list[str]]`, `Column[Address]` | A list, and an object of another model |

The options go after the annotation: `price: Column[Decimal] = column(digits=12, scale=2)`.

## Asynchronous programs

`AsyncDatabase` is for programs with `asyncio`, such as web servers. The names are the
same, and you write `await` where the program waits for the server:

```python
import asyncio
from nabedra import AsyncDatabase

async def main() -> None:
    db = AsyncDatabase("http://127.0.0.1:8000", mode="olap")
    orders = db.table(Order)
    async for order in orders.where(Order.price > 22):
        print(order.id, order.price)
    print(await asyncio.gather(orders.count(), orders.get("a")))

asyncio.run(main())
```

Models, columns and queries are the same objects in both. All requests share up to
24 connections. Cancel a task and its request stops at once.
[The guide](https://github.com/nabedra/database/blob/main/docs/guides/async.md) has more.

## Connect

The client reads the token from `NABEDRA_TOKEN` unless you pass `token=`. Use HTTPS
for any server that isn't on your machine. The client checks the certificate and
the name of the host, and `ca_file=` names the file of a certificate authority of
your own. AWS credentials stay on the server.

The client sends each write once. If its answer is lost you get an
`UnknownOutcomeError`, because the server may have saved it, and
[the reference](https://github.com/nabedra/database/blob/main/orm/python/docs/reference.md#errors-and-uncertain-writes)
says how to find out. A read changes nothing, and `read_retries=3` sends it again
for you.

## Cache

`Cache` connects to a Nabedra Cache server. Use it as a context manager: it
opens a connection pool on entry and closes it on exit.

```python
from nabedra.cache import Cache

with Cache.connect("rediss://cache.example.com:6379", username=user,
                   password=secret, namespace="catalog", ca_file="/path/to/ca.pem") as cache:
    cache.set("sku:42", b"in stock", ttl_ms=30_000, when="absent")
    value = cache.get("sku:42")
```

You can also import `Cache` from `nabedra`. The same handle has `delete`,
`expire`, `persist`, `ttl_ms` and `increment`. `get` returns the stored bytes
unchanged, or `None` when the key is missing.

For a cluster, pass `cluster=True` and a list of seed endpoints. If the cluster
nodes have different hostnames from the seeds, list them in `allowed_nodes` or
give their common DNS suffix in `allowed_node_suffix`. The
[shared Cache contract](https://github.com/nabedra/database/tree/main/orm/cache-contract)
describes deadlines, routing and errors.

## More documentation

- [Guides](https://github.com/nabedra/database/blob/main/docs/guides/README.md): your first query, files, asynchronous programs, errors, more machines, and coming from PySpark
- [Every method, the command line, receipts and limits](https://github.com/nabedra/database/blob/main/orm/python/docs/reference.md)
- [Batches for training, with PyTorch](https://github.com/nabedra/database/blob/main/orm/python/docs/streaming.md)
- [Events](https://github.com/nabedra/database/blob/main/orm/python/docs/events.md)
- [A tutorial that builds a task tracker](https://github.com/nabedra/database/blob/main/server/TUTORIAL.md)
- [An endpoint of your application in front of the database](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md#host-an-application-endpoint)
- [Contribution guide](https://github.com/nabedra/database/blob/main/CONTRIBUTING.md)

## Develop from this checkout

From the repository root:

```sh
python3.11 -m venv orm/python/.venv
orm/python/.venv/bin/python -m pip install -e './orm/python[gateway]'
orm/python/.venv/bin/python -m unittest discover -s orm/python/tests -v
```

The `gateway` extra installs HTTPX, which the application gateway tests need.
Plain ORM use needs no extras. The package doesn't include the Rust server.
To install both, use the
[repository installer](https://github.com/nabedra/database/blob/main/scripts/install_nabedra.py).
