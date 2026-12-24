# Asynchronous programs

An asynchronous program does other things while it waits, such as answering other people. This page goes on from
[Your first query](first-query.md): the server runs, and your terminal has the token.

In Python use `AsyncDatabase` instead of `Database`. The names are the same, and you write `await` where the
program waits for the server. In TypeScript there is only one `Database`, which always works this way.

```python
import asyncio
from nabedra import AsyncDatabase, Column, Model

class Item(Model, table="items", key="id"):
    id: Column[int]
    name: Column[str]

db = AsyncDatabase("http://127.0.0.1:8000", mode="olap")
items = db.table(Item)

async def fill() -> None:
    await db.create_table(Item)
    print(await items.insert_many(Item(id=n, name=f"item {n}") for n in range(1000)), "rows")

asyncio.run(fill())
```

```typescript
import { Database, int, model, text } from "nabedra"

const Item = model("items", { id: int(), name: text() }, { key: "id" })

const db = new Database("http://127.0.0.1:8000", { mode: "olap" })
const items = await db.createTable(Item)
const rows = Array.from({ length: 1000 }, (_, n) => ({ id: n, name: `item ${n}` }))
console.log(Number(await items.insertMany(rows)), "rows")
```

```text
1000 rows
```

A query is built without `await`, because building it sends nothing. You wait for its rows:

```python
async def read() -> None:
    few = items.where(Item.id < 3).order_by(Item.id)
    async for item in few:
        print(item.name)
    print(await few.count(), "rows")

asyncio.run(read())
```

```typescript
const few = items.where(Item.id.lt(3)).orderBy(Item.id)
for await (const item of few) {
  console.log(item.name)
}
console.log(Number(await few.count()), "rows")
```

```text
item 0
item 1
item 2
3 rows
```

## Many requests at once

Start them together and wait for all:

```python
async def together() -> None:
    found = await asyncio.gather(*(items.get(n) for n in range(20)))
    print(len(found), "items, the last one is", found[-1].name if found[-1] else None)

asyncio.run(together())
```

```typescript
const found = await Promise.all(Array.from({ length: 20 }, (_, n) => items.get(n)))
console.log(found.length, "items, the last one is", found.at(-1)?.name)
```

```text
20 items, the last one is item 19
```

Make one database object for your whole program and use it everywhere. Its requests share 24 connections, and the
others wait for their turn. One that waits longer than `timeout`, 30 seconds unless you change it, ends with a
`TransportError` that says that nothing was sent.

## Stop waiting

In Python, cancel the task or give it a time limit. In TypeScript, use a signal. The request stops at once, and
the database object goes on working:

```python
async def impatient() -> None:
    try:
        async with asyncio.timeout(0.001):
            await items.count()
    except TimeoutError:
        print("too slow")
    print(await items.count(), "rows")

asyncio.run(impatient())
```

```typescript
try {
  await db.withSignal(AbortSignal.timeout(1)).table(Item).count()
} catch (error) {
  if (!(error instanceof DOMException)) throw error
  console.log("too slow")
}
console.log(Number(await items.count()), "rows")
```

```text
too slow
1000 rows
```

A read changes nothing, so you can stop it at any moment. A write that was already sent may still be saved.
[Errors](errors.md#a-write-without-an-answer) says how to find out.

## Don't mix the two in Python

`Database` stops the whole program while it waits, and in an asynchronous program nothing else runs meanwhile. Use
`AsyncDatabase` there. `Database` is the right one for scripts, notebooks and programs with threads.
