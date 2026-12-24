# Your first query

You start a database on your computer, save three rows and add them up.

You need Linux (on Windows, use WSL), 4 GiB of memory, Docker, [Rust](https://rustup.rs) and Python 3.11 or
newer. For TypeScript you also need Git and Node.js 22.18 or newer from [nodejs.org](https://nodejs.org). The Node.js
that Debian and Ubuntu install can't run TypeScript files.

## 1. Make a place for the data

Nabedra keeps its tables in a bucket, which is a folder in S3 or in a program that works like it. This starts
such a program on your computer and makes a bucket called `practice`:

```sh
docker run -d --name nabedra-practice -p 127.0.0.1:9000:9000 \
  -e RUSTFS_ACCESS_KEY=practice -e RUSTFS_SECRET_KEY=only-for-practice rustfs/rustfs:1.0.7

export AWS_ACCESS_KEY_ID=practice AWS_SECRET_ACCESS_KEY=only-for-practice AWS_REGION=us-east-1
export AWS_ENDPOINT_URL_S3=http://127.0.0.1:9000 NABEDRA_S3_FORCE_PATH_STYLE=true
curl --retry 9 --retry-all-errors --fail --silent --show-error -X PUT \
  --aws-sigv4 aws:amz:us-east-1:s3 --user practice:only-for-practice http://127.0.0.1:9000/practice
```

If you have a bucket in AWS, skip this step and write its name instead of `practice` below. The server finds your
AWS credentials by itself.

## 2. Start the server

The first line builds the server. That takes five to ten minutes, once, and everything else on this page about five.

```sh
cargo install nabedra-database --locked
python3 -m venv .venv
. .venv/bin/activate
pip install nabedra
nabedra database init --storage s3://practice/database
```

`init` runs once. It writes three small files in this folder, and one of them has the password for your programs,
called the token. Now start the server. It stays in this terminal, and Ctrl-C stops it:

```sh
nabedra database serve
```

## 3. Ask a question

Open a second terminal in the same folder and give it the token:

```sh
. .venv/bin/activate
export NABEDRA_TOKEN=$(python3 -c 'import json; print(json.load(open("nabedra-database.auth.json"))["data_token"])')
```

For TypeScript, build the client too. It isn't on npm yet:

```sh
git clone --quiet --depth 1 https://github.com/nabedra/database nabedra-source
(cd nabedra-source/orm/typescript && npm ci --silent && npm pack --silent)
npm install --silent ./nabedra-source/orm/typescript/nabedra-*.tgz
```

Save this as `first.py` and run `python first.py`, or save the other as `first.mts` and run `node first.mts`:

```python
from datetime import date
from decimal import Decimal
from nabedra import Column, Database, Model, column, count

class Order(Model, table="orders", key="id"):
    id: Column[int]
    country: Column[str]
    price: Column[Decimal] = column(digits=12, scale=2)
    day: Column[date]

db = Database("http://127.0.0.1:8000", mode="olap")
orders = db.create_table(Order)
orders.insert(
    Order(id=1, country="ES", price=Decimal("25.00"), day=date(2026, 12, 1)),
    Order(id=2, country="PT", price=Decimal("20.00"), day=date(2026, 12, 1)),
    Order(id=3, country="ES", price=Decimal("7.50"), day=date(2026, 12, 2)),
)

sales = orders.select(Order.country, revenue=Order.price.sum(), orders=count()).order_by(Order.country)
sales.show()
```

```typescript
import { count, Database, date, decimal, int, model, text } from "nabedra"

const Order = model("orders", {
  id: int(),
  country: text(),
  price: decimal(12, 2),
  day: date(),
}, { key: "id" })

const db = new Database("http://127.0.0.1:8000", { mode: "olap" })
const orders = await db.createTable(Order)
await orders.insert(
  { id: 1, country: "ES", price: "25.00", day: "2026-12-01" },
  { id: 2, country: "PT", price: "20.00", day: "2026-12-01" },
  { id: 3, country: "ES", price: "7.50", day: "2026-12-02" },
)

const sales = orders.select({ country: Order.country, revenue: Order.price.sum(), orders: count() }).orderBy(Order.country)
await sales.show()
```

```text
country  revenue  orders
-------  -------  ------
ES         32.50       2
PT         20.00       1
```

The class, or `model`, describes the table once. After that your editor knows every column and its type, and
tells you when a name is wrong before you run anything.

`key` is the column that is different in every row. `create_table` makes the table the first time. In your next
program write `db.table(Order)`, which is `createTable` and `db.table(Order)` in TypeScript.

## 4. Use the rows

A query is a list of steps. Nothing is sent until you ask for the rows:

```python
cheap = orders.where(Order.price < 22).order_by(Order.price)
for order in cheap:
    print(order.id, order.country, order.price)

print(cheap.count(), "of", orders.count())
```

```typescript
const cheap = orders.where(Order.price.lt(22)).orderBy(Order.price)
for await (const order of cheap) {
  console.log(Number(order.id), order.country, order.price)
}

console.log(Number(await cheap.count()), "of", Number(await orders.count()))
```

```text
3 ES 7.50
2 PT 20.00
2 of 3
```

An `int()` has 64 bits, which is a `bigint` in TypeScript. That is why this program writes `Number(order.id)`.

## Next

- [Read your own files](files.md)
- [Every step of a query](../../orm/python/README.md#ask-questions), also [in TypeScript](../../orm/typescript/README.md#ask-questions)
- [What to do when something fails](errors.md)

To remove everything, stop the server, delete the folder and run `docker rm -f nabedra-practice`.
