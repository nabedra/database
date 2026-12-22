# Nabedra Python ORM

This is the Python client for a running Nabedra Database server. You describe a
table once as a class, and your editor then knows every column, every
calculation and every row that comes back. It needs Python 3.11 or newer and
nothing else. The package also ships the `nabedra` CLI and optional application
gateway integrations.

## Get started

First start a database with the
[server guide](https://github.com/nabedra/database/blob/main/server/README.md).
Then install the client in a virtual environment and export the token you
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
    country: Column[str]
    price: Column[Decimal]
    day: Column[date]

db = Database("http://127.0.0.1:8000", mode="olap")
orders = db.create_table(Order)
orders.insert(
    Order(id="a", country="ES", price=Decimal("25.00"), day=date(2026, 12, 1)),
    Order(id="b", country="PT", price=Decimal("20.00"), day=date(2026, 12, 2)),
)

for order in orders.where(Order.price > 22):
    print(order.id, order.price)
```

`create_table` makes the table the first time. In later programs write
`orders = db.table(Order)`.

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
| `query.to_pandas()`, `to_polars()`, `to_arrow()` | Their data frame. Install the library first |
| `query.explain()` | What the server will do |

## Give an answer its own class

With a class for the answer, your editor knows its columns too, and the next
step can use them:

```python
from nabedra import rank

class Sales(Model):
    country = Order.country
    month = Order.day.trunc("month")
    revenue = Order.price.sum()

class Ranked(Model):
    month = Sales.month
    country = Sales.country
    place = rank().over(Sales.month, order_by=Sales.revenue.desc())

winners = orders.select(Sales).select(Ranked).where(Ranked.place <= 3)
for row in winners:
    print(row.month, row.place, row.country)  # date, int, str
```

`over` computes a total or a rank next to each row and keeps every row. Its
first arguments say which rows belong together.

## Join tables

```python
class Customer(Model, table="customers", key="id"):
    id: Column[str]
    country: Column[str]
    name: Column[str]

customers = db.table(Customer)
named = orders.join(customers, on=Order.country == Customer.country).select(Customer.name, Order.price)
```

`how=` can be `"inner"`, `"left"`, `"right"`, `"full"`, `"semi"` or `"anti"`. When both
sides have the column under one name, `on="country"` is enough.

## Files

```python
raw = db.read("s3://raw/orders/*.parquet", Order)
raw.where(Order.price > 0).save("clean_orders", mode="replace")

orders.load("s3://raw/2026-12-22.csv")  # adds the rows of a file to a table
```

Without a class, name the columns with `col`:

```python
from nabedra import col

db.read("s3://raw/visits/*.json").select(col.page, visits=count()).show()
```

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

mypy and pyright find most of them before you run the program, both in strict
mode and without a plugin.

A column that can be empty is `Column[str | None]`. So is a total that can have no
rows to add up. The error says when that matters and what to write.

## Connect

The client reads the token from `NABEDRA_TOKEN` unless you pass `token=`.
Use letters, digits and `._~+/-`, with optional `=` padding at the end.
AWS credentials stay on the server. Use HTTPS for
any server that isn't on your machine. The client checks the certificate and
hostname, and `ca_file=` lets you trust a private CA.

`mode="olap"` is for questions over many rows. `mode="oltp"` is the default, for
reading and changing rows by key. An OLTP table uses the same classes, with
`where`, `select` of plain columns, `order_by` and `limit`. The rest is refused
with a message that says it needs an OLAP table. The server at the URL must be of
the same kind.

Reads can retry with `read_retries`. The client sends each write once. If a
write loses its response, keep its request identity and
follow the
[guidance on uncertain writes](https://github.com/nabedra/database/blob/main/orm/python/docs/reference.md#errors-and-uncertain-writes).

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

## More documentation

- [OLAP query streaming and PyTorch](https://github.com/nabedra/database/blob/main/orm/python/docs/streaming.md)
- [Python API, CLI, receipts and limits](https://github.com/nabedra/database/blob/main/orm/python/docs/reference.md)
- [Task tracker tutorial](https://github.com/nabedra/database/blob/main/server/TUTORIAL.md)
- [Application gateway setup](https://github.com/nabedra/database/blob/main/server/docs/cli-and-serverless.md#host-an-application-endpoint)
- [Contribution guide](https://github.com/nabedra/database/blob/main/CONTRIBUTING.md)
