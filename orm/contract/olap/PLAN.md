# The query a client sends

Both ORMs build this and the server reads it. Whoever changes it changes all three in the same PR.
[functions.json](functions.json) lists every function. `plan-vectors.json` holds queries with the exact
JSON both ORMs must send, and the server's tests read the same file.

```json
{"version": 2,
 "from": {"table": "6f1c…"},
 "steps": [
   {"do": "where", "all": [["gt", ["col", 3], ["decimal", "10.00"]]]},
   {"do": "select", "columns": [["country", ["col", 2]], ["revenue", ["sum", ["mul", ["col", 3], ["col", 4]]]]]},
   {"do": "sort", "by": [["desc", ["col", 1]]]},
   {"do": "limit", "rows": 10}]}
```

It goes to `query.collect`, `query.count`, `query.explain`, `query.save` and the streams as `{"plan": …}`.

## Where rows come from

| `from` | Rows |
| --- | --- |
| `{"table": id}` | The newest version of the table when the query starts |
| `{"files": path, "format": "parquet", "csv" or "json", "columns": {name: type}, "bad_rows": "stop", "skip" or "keep"}` | Files in the bucket. `files.describe` gives the ORM their columns first |

All sources of one query are read at one moment.

## Steps

Each step sees only the columns the step before it left. A column is its position, from 0. Names exist
in the result and in messages, so two tables can have the same names.

| Step | Leaves |
| --- | --- |
| `{"do": "where", "all": [condition…]}` | The same columns, the rows for which every condition is true |
| `{"do": "select", "columns": [[name, expression]…]}` | These columns. If one holds a total, those without a total are the groups |
| `{"do": "join", "with": {"from", "steps"}, "on": condition, "how": "inner", "left", "right", "full", "semi" or "anti"}` | The left columns, then the right ones. `semi` and `anti` leave the left ones. In `on`, the right columns come after the left ones |
| `{"do": "sort", "by": [["asc" or "desc", expression, "first"?]…]}` | The same, in order. Empty values are last unless `"first"` |
| `{"do": "limit", "rows": n, "skip": n?, "per": [expression…]?}` | The first rows, or the first for each value of `per` |
| `{"do": "distinct"}` | Each different row once |
| `{"do": "union", "with": {"from", "steps"}}` | The rows of both, repeated ones too. Same number and types of columns |
| `{"do": "explode", "column": n}` | One row for each item of a list |

`with_columns` is a `select` that names every column. It is not a step of its own.

## Expressions

| Form | Means |
| --- | --- |
| `["col", 3]` | The fourth column of this step |
| `["text", "ES"]` `["int", "24"]` `["float", 0.5]` `["decimal", "10.00"]` `["bool", true]` `["date", "2026-12-22"]` `["timestamp", "2026-12-22T10:00:00.000000Z"]` `["bytes", base64]` `["null", type]` | A value |
| `["mul", a, b]` | A function of `functions.json` with its arguments. Options such as a unit or a pattern are plain JSON values |
| `["over", total, {"per": […], "order": […], "last": {"rows": 7} or {"seconds": 604800}}]` | A total or a rank over other rows, without joining them into one. All three options can be left out |

A `last` in rows counts this row too. Without `last`, an order means from the first row to this one, with
equal rows included, as in SQL.

## Types

`text`, `int` (64 bits, or `int32`, `int16`, `int8`), `float` (64 bits, or `float32`), `decimal(digits, scale)`
up to 38 digits, `bool`, `date`, `timestamp` (microseconds, UTC), `bytes`, `list(type)`, `record{name: type}`.
A type followed by `?` can be empty.

## Tables and rows

| Operation | Takes |
| --- | --- |
| `table.create` | `{"name", "columns": [[name, type]…], "key", "format": "parquet"}`. `table.describe` gives the same back, in the same order |
| `table.insert_many` | `{"table_id", "columns": [name…], "values": [[…]…]}`, by column as in a result |
| `table.add_column` | `{"table_id", "column": [name, type]}`. The type ends with `?`, because the old rows have no value |

- A column whose type has no `?` refuses an empty value, and the message names it.
- An OLTP table takes `text`, `int`, `float` and `bool`, and refuses the others by name.
- These replace `schema`, `rows`, `utf8`, `int64` and `float64`. The server takes both forms until both ORMs
  send the new one.

## Results

```json
{"columns": [["country", "text"], ["revenue", "decimal(38,2)"]], "values": [["ES", "PT"], ["1234.50", "20.00"]], "next": null}
```

- Values go by column, not by row. It is smaller and quicker to turn into objects.
- Integers are JSON numbers with every digit. Decimals, dates and timestamps are text, in the forms above.
- Bytes are base64, a list is a JSON list and a record is a JSON object. A float that JSON has no number for is
  `"NaN"`, `"Infinity"` or `"-Infinity"`.
- `next` is null at the end. Otherwise it asks for the next part of the same result, from the same moment.
- An ORM that can read Arrow asks for `"format": "arrow"` and gets Arrow batches.

## Rules

These are the documented rules the records ask for. Where PySpark 4 and DuckDB differ, PySpark's holds.

- A number that doesn't fit, a division by zero and a text that isn't a number are errors that name the
  column. `errors: "null"` on a conversion gives an empty value instead, and `null_if(0)` avoids the division.
- `sum`, `avg`, `min` and `max` of nothing are empty. Counts are 0.
- Sums are exact. For floats that means the exact sum, rounded once, so it doesn't depend on the order.
- An empty value equals nothing in a condition or a join, and is one value of its own in a group, a
  `distinct` and a sort.
- Different from both: empty values sort last in either direction.
- Texts compare by their UTF-8 bytes.
- The server checks every type again. A plan it doesn't accept is refused before any file is read, with
  the step, the column's name and what would be right.
- A table in an OLTP database takes `where`, `select` of plain columns, `sort` and `limit`. Any other step
  is refused with a message that says it needs an OLAP table.
