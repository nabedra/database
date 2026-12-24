# Files

You read files from a bucket, load them into a table and write a table as files. This page goes on from
[Your first query](first-query.md): the server runs, and your second terminal has the token.

## Say which places the server may use

The server reads and writes files with its own permissions, so it only uses the places that you name. Stop it
with Ctrl-C in the first terminal and start it again like this:

```sh
NABEDRA_FILES=s3://practice/files nabedra database serve
```

Several places go with commas between them.

Now make a file in the second terminal and put it in the bucket. One of its rows has a mistake:

```sh
cat > monday.csv <<'END'
id,country,price,day
1,ES,25.00,2026-12-01
2,PT,20.00,2026-12-01
3,ES,seven,2026-12-02
4,FR,7.50,2026-12-02
END
curl --fail --silent --show-error -T monday.csv --aws-sigv4 aws:amz:us-east-1:s3 \
  --user practice:only-for-practice http://127.0.0.1:9000/practice/files/orders/monday.csv
```

## Look at a file

Without a model, the server looks at the file for its columns:

```python
from nabedra import Database

db = Database("http://127.0.0.1:8000", mode="olap")
db.read("s3://practice/files/orders/*.csv").show()
```

```typescript
import { Database } from "nabedra"

const db = new Database("http://127.0.0.1:8000", { mode: "olap" })
await (await db.read("s3://practice/files/orders/*.csv")).show()
```

```text
id  country  price  day
--  -------  -----  ----------
 1  ES       25.00  2026-12-01
 2  PT       20.00  2026-12-01
 3  ES       seven  2026-12-02
 4  FR       7.50   2026-12-02
```

The price is text, because `seven` isn't a number.

## Ask with exact types

With a model, every value must have the type of its column. `bad_rows="keep"` puts the rows that don't fit in
the column `bad_row`, with the file and the line:

```python
from datetime import date
from decimal import Decimal
from nabedra import Column, Model, col, column

class Order(Model, table="orders", key="id"):
    id: Column[int]
    country: Column[str]
    price: Column[Decimal] = column(digits=12, scale=2)
    day: Column[date]

files = db.read("s3://practice/files/orders/*.csv", Order, bad_rows="keep")
for row in files.where(~col.bad_row.is_null()):
    print(row.bad_row)
```

```typescript
import { date, decimal, int, model, text } from "nabedra"

const Order = model("orders", {
  id: int(),
  country: text(),
  price: decimal(12, 2),
  day: date(),
}, { key: "id" })

const files = db.read("s3://practice/files/orders/*.csv", Order, { badRows: "keep" })
for await (const row of files.where(s => s.bad_row.isNull().not())) {
  console.log(row.bad_row)
}
```

```text
s3://practice/files/orders/monday.csv:4: 3,ES,seven,2026-12-02
```

`"stop"`, which is the default, ends with an error that says the same. `"skip"` leaves those rows out.

## Load files into a table

A table answers faster than files. `load` adds the rows of the files, and remembers which ones it has loaded:

```python
orders = db.create_table(Order)
for _ in range(2):
    loaded = orders.load("s3://practice/files/orders/*.csv", bad_rows="skip")
    print("files:", loaded.files, "rows:", loaded.rows, "bad rows:", loaded.bad_rows)
```

```typescript
const orders = await db.createTable(Order)
for (const _ of [1, 2]) {
  const loaded = await orders.load("s3://practice/files/orders/*.csv", { badRows: "skip" })
  console.log("files:", Number(loaded.files), "rows:", Number(loaded.rows), "bad rows:", Number(loaded.badRows))
}
```

```text
files: 1 rows: 3 bad rows: 1
files: 0 rows: 0 bad rows: 0
```

So a program that runs every hour can load the whole folder each time, and only new files are added.

## Save an answer

`save` writes the answer of a query to a table, without bringing the rows to your program:

```python
sales = orders.select(Order.country, revenue=Order.price.sum())
print(sales.save("sales", mode="replace"), "rows")
```

```typescript
const sales = orders.select({ country: Order.country, revenue: Order.price.sum() })
console.log(Number(await sales.save("sales", "replace")), "rows")
```

```text
3 rows
```

| Mode | What happens to the table |
| --- | --- |
| `"create"`, the default | It must be new |
| `"replace"` | It has only these rows afterwards |
| `"append"` | These rows are added |
| `"merge"` | Rows with the same key are replaced, and the others are added |

For a job that runs each day, give it a name: `save("sales", mode="append", job="2026-12-24")`, or
`save("sales", "append", { job: "2026-12-24" })`. When you repeat a job that finished, nothing is added twice.

## Write files for other programs

`export` writes a table as Parquet files to an empty folder. pandas, DuckDB and Spark read them:

```python
print(orders.export("s3://practice/files/shared"), "rows")
print(db.read("s3://practice/files/shared/*.parquet", Order).count(), "read back")
```

```typescript
console.log(Number(await orders.export("s3://practice/files/shared")), "rows")
console.log(Number(await db.read("s3://practice/files/shared/*.parquet", Order).count()), "read back")
```

```text
3 rows
3 read back
```

[The reference](../../orm/python/docs/reference.md#files) has the kinds of files and the patterns of a path.
