# Errors

What each error means and what to do. This page goes on from [Your first query](first-query.md): the server runs,
and your terminal has the token.

Every error is a `NabedraError`. The message says what is wrong, and `error.code` is a short name for your
program to compare.

| Error | What happened | What to do |
| --- | --- | --- |
| `QueryError` | The query or the model has a mistake. Nothing was sent | Correct the line that the message shows |
| `ValidationError` | The server refused a value, a type or a name | Correct what the message names. Nothing was changed |
| `NotFoundError` | The table doesn't exist, or it was deleted | Check the name, or make it with `create_table` |
| `ConflictError` | The table or the key already exists, or someone else changed the table at that moment | Use `db.table(...)` for a table and `upsert` for a row. Otherwise try again |
| `AuthenticationError` | The token is missing or wrong | Set `NABEDRA_TOKEN` to the `data_token` of the server |
| `LimitExceededError` | Too much at once, such as 10,001 rows in one insert | Send it in parts |
| `OverloadedError` | The server has too much work. It didn't take yours | Wait a little and try again |
| `StorageError` | The server can't reach its bucket. Nothing was changed | Try again. If it stays, look at the bucket and its permissions |
| `TransportError` | No answer came to a read, or a request waited too long for a free connection. Nothing was changed | Try again. If it stays, look at the address and at the server |
| `UnknownOutcomeError` | A write was sent and no answer came. It may be saved | [Send it again safely](#a-write-without-an-answer) |
| `ProtocolError` | The answer isn't from a Nabedra server of this version | Check the address, and use the same version on both sides |
| `StreamExpiredError`, `StreamAbandonedError` | A stream wasn't read for too long, or its server stopped | Start the query again |
| `StreamUnsupportedError` | This server can't stream that query | Use `collect` |

## A mistake in a query

You find most of them before the program runs, because your editor and the type checkers know the columns. The
others are found while the query is built:

```python
from nabedra import Column, Database, Model, QueryError

class City(Model, table="cities", key="name"):
    name: Column[str]
    people: Column[int]

db = Database("http://127.0.0.1:8000", mode="olap", read_retries=3)
cities = db.create_table(City)
try:
    cities.where(City.people > "many")  # type: ignore[operator]
except QueryError as error:
    print(error)
```

```text
"people" is an int, so it can't be compared with "many". Write an int.
```

```typescript
import { Database, int, model, QueryError, text } from "nabedra"

const City = model("cities", { name: text(), people: int() }, { key: "name" })

const db = new Database("http://127.0.0.1:8000", { mode: "olap", readRetries: 3 })
const cities = await db.createTable(City)
try {
  // @ts-expect-error The compiler finds it too.
  cities.where(City.people.gt("many"))
} catch (error) {
  if (!(error instanceof QueryError)) throw error
  console.log(error.message)
}
```

```text
"people" is an int, so it can't be compared with "many". Write a whole number, such as 10.
```

## Something exists already, or doesn't

```python
from nabedra import ConflictError, NotFoundError

lisbon = City(name="Lisbon", people=545_000)
cities.insert(lisbon)
try:
    cities.insert(lisbon)
except ConflictError as error:
    print(error.code)

try:
    db.table("villages")
except NotFoundError as error:
    print(error.code)
```

```typescript
import { ConflictError, NotFoundError } from "nabedra"

const lisbon = { name: "Lisbon", people: 545_000 }
await cities.insert(lisbon)
try {
  await cities.insert(lisbon)
} catch (error) {
  if (!(error instanceof ConflictError)) throw error
  console.log(error.code)
}

try {
  await db.table("villages")
} catch (error) {
  if (!(error instanceof NotFoundError)) throw error
  console.log(error.code)
}
```

```text
conflict
not_found
```

## A read without an answer

A read changes nothing, so it can always be sent again. `read_retries=3`, or `readRetries: 3`, does it for you up
to three times, with a pause in between. The first example on this page has it.

## A write without an answer

The program sends each write once. When the connection breaks before the answer comes, it can't know if the server
saved it, and you get an `UnknownOutcomeError`. Send the same write again:

| Write | What the second one does |
| --- | --- |
| `insert` | Adds the row, or gives a `ConflictError` when the first one had saved it |
| `update`, `upsert`, `delete` | The same as the first, so the result is the same |
| `load` | Loads only the files that the first one didn't |
| `save` with `"replace"` or `"merge"` | The same as the first |
| `save` with `"append"` | Adds the rows twice, unless you give it a `job` |

This function saves a row once, whatever happens to the connection:

```python
from nabedra import UnknownOutcomeError

def add(city: City) -> None:
    for attempt in range(5):
        try:
            cities.insert(city)
            return
        except UnknownOutcomeError:
            if attempt == 4:
                raise
        except ConflictError:
            if attempt == 0:
                raise  # Somebody else had added it.
            return  # The one before had arrived.

add(City(name="Porto", people=231_000))
print(cities.count(), "cities")
```

```typescript
import { UnknownOutcomeError } from "nabedra"

async function add(city: { name: string; people: number }) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await cities.insert(city)
    } catch (error) {
      if (error instanceof ConflictError && attempt > 0) return // The one before had arrived.
      if (!(error instanceof UnknownOutcomeError) || attempt === 4) throw error
    }
  }
}

await add({ name: "Porto", people: 231_000 })
console.log(Number(await cities.count()), "cities")
```

```text
2 cities
```

It is the same when you stop a write yourself. In TypeScript a write that was already sent ends with an
`UnknownOutcomeError`, and its `cause` is your reason for stopping. In Python the task ends with `CancelledError`,
as always, and its `__cause__` is an `UnknownOutcomeError` if the write was already sent. In both, a write that
wasn't sent yet changes nothing.

To follow one long write instead of sending it again, use a [receipt](../../orm/python/docs/reference.md#queue-receipts).
