# Nabedra Python ORM

This is the Python client for a running Nabedra Database server. It creates
tables, reads and writes rows, and builds queries. The client is synchronous,
needs Python 3.11 or newer, and uses only the standard library at runtime. The
package also ships the `nabedra` CLI and optional application gateway
integrations.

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

Run this with the virtual environment's Python. It creates a table with a new
random name each time, and it doesn't delete the table afterwards:

```python
import uuid
from nabedra import Database, col

db = Database(url="http://127.0.0.1:8000", mode="olap")
users = db.create_table(
    "users_" + uuid.uuid4().hex,
    {"id": str, "age": int},
    key="id",
)
users.insert_many([
    {"id": "alice", "age": 24},
    {"id": "bob", "age": 17},
])
adults = users.where(col("age") >= 18).select("id", "age").collect()
assert adults == [{"id": "alice", "age": 24}]
```

On an OLAP server, aggregates feed a dashboard without collecting the rows:

```python
from nabedra import agg

orders = db.create_table(
    "orders_" + uuid.uuid4().hex,
    {"id": str, "country": str, "amount": float},
    key="id",
)
orders.insert_many([
    {"id": "a", "country": "ES", "amount": 25.0},
    {"id": "b", "country": "ES", "amount": 15.0},
    {"id": "c", "country": "PT", "amount": 20.0},
])
revenue_by_country = (
    orders.where(col("amount") > 0.0)
    .group_by("country")
    .aggregate(revenue=agg.sum("amount"), orders=agg.count())
    .order_by("revenue", desc=True)
    .limit(10)
    .collect()
)
assert revenue_by_country == [
    {"country": "ES", "revenue": 40.0, "orders": 2},
    {"country": "PT", "revenue": 20.0, "orders": 1},
]
```

The [aggregates reference](https://github.com/nabedra/database/blob/main/orm/python/docs/reference.md#aggregates)
lists the functions, result types and limits.

## Dataclass rows and table columns

Python can derive the schema from a standard dataclass. Nullable annotations
such as `float | None` declare nullable columns. Reads still return dictionaries.
An explicit `nullable_columns=` may repeat these optional fields; marking a
non-optional field nullable is rejected, including when binding an existing table.

```python
from dataclasses import dataclass

@dataclass
class Order:
    id: str
    country: str
    amount: float | None
    paid: bool

orders = db.create_table('orders_' + uuid.uuid4().hex, Order, key='id')
orders.insert_many([
    Order('a', 'ES', 25.0, True),
    {'id': 'b', 'country': 'ES', 'amount': None, 'paid': True},
])
c = orders.columns
totals = (orders.where(c.paid == True).group_by(c.country)
          .aggregate(revenue=c.amount.sum(), valued=c.amount.count(), rows=c.id.count())
          .order_by('revenue', desc=True).collect())
assert totals == [{'country': 'ES', 'revenue': 25.0, 'valued': 1, 'rows': 2}]
```

The declared model is the accepted dataclass row type; dictionary rows remain
supported and receive the same schema validation. Columns also support `avg()`,
`min()`, `max()`, `is_null()` and `is_not_null()`. Use `columns['amount']` when
the name is held in a variable. `column.count()` counts non-null values;
terminal `query.count()` executes the query and counts its result rows or groups.
Columns belong to their table handle, so use columns from the handle that builds
the query. The existing `col()` and `agg` functions remain available.

Reconnect with `db.table(name, model=Order)` or
`db.table_by_id(table_id, model=Order)` to bind the model after checking it against
the server descriptor. Without `model=`, discovered tables accept dictionary rows;
their columns are still available at runtime.

For static checking, install mypy and enable the packaged plugin:

```ini
[mypy]
plugins = nabedra.mypy
```

The plugin checks model rows and known column names when the table schema is
available to mypy. Server descriptors remain authoritative at runtime.

The client reads the token from `NABEDRA_TOKEN` unless you pass `token=`.
Use letters, digits and `._~+/-`, with optional `=` padding at the end.
AWS credentials stay on the server. Use HTTPS for
any server that isn't on your machine. The client checks the certificate and
hostname, and `ca_file=` lets you trust a private CA.

`mode` records a workload preference. The server at the URL determines the
engine for both settings.

Reads can retry with `read_retries`. The client sends each write once. If a
write loses its response, keep its request identity and
follow the
[guidance on uncertain writes](https://github.com/nabedra/database/blob/main/orm/python/docs/reference.md#errors-and-uncertain-writes).

## Native inner join preview

Use the 0.5.0 Python SDK with an OLAP server built with
`olap-join-preview`. Both tables must come from the same database connection.
For the SQLite-backed HTTP object store, follow the
[preview setup](https://github.com/nabedra/database/blob/main/docs/releases/v0.5.0.md#native-inner-join-preview).

For example, given suppliers with a nation key and sales in cents, and a
nation table with a key and name, group the matching sales by nation:

```python
sales = suppliers.inner_join(
    nations,
    left_on="nation", right_on="nation",
    group_by=[("right", "name")],
    aggregates={"orders": ("count",), "total": ("sum", "left", "cents")},
).collect()
```

Each group has a `key` list and a `values` dictionary. Supply just the keys
to collect individual matches:

```python
matches = suppliers.inner_join(nations, left_on="nation", right_on="nation").collect()
```

Each match contains a left tuple and a right tuple, with all columns on each
side sorted by identifier. Set `left_columns` or `right_columns` to select
columns on that side in the order you provide.
Duplicate keys produce every matching pair. A null join key matches no row.
The server returns the complete collection, or raises `LimitExceededError` when
the result exceeds its collection budget. Use `.limit(n)` to request at most
`n` pairs or finished groups. Join streaming is under development.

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
