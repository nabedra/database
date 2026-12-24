# The query a client sends

Both ORMs build this and the server reads it. Whoever changes it changes all three in the same PR.
[functions.json](functions.json) lists every function. [plan-vectors.json](plan-vectors.json) holds queries
with the exact JSON both ORMs must send, and the server's tests read the same file. Its format is in
[the README](../README.md#plan-vectors).

```json
{"version": 2,
 "from": {"table": "6f1c…", "columns": ["id", "customer_id", "country", "price", "quantity"]},
 "steps": [
   {"do": "where", "all": [["gt", ["col", 3], ["decimal", "10.00"]]]},
   {"do": "select", "columns": [["country", ["col", 2]], ["revenue", ["sum", ["mul", ["col", 3], ["col", 4]]]]]},
   {"do": "sort", "by": [["desc", ["col", 1]]]},
   {"do": "limit", "rows": 10}]}
```

| Operation | Takes | Gives |
| --- | --- | --- |
| `query.collect` | `{"plan"}`, or `{"next"}` for the next part. `"format": "arrow"` for Arrow | [A result](#results) |
| `query.count` | `{"plan"}` | The number of rows |
| `query.explain` | `{"plan"}` | Text |
| `query.save` | `{"plan", "name", "mode": "create", "append", "replace" or "merge", "job": text or null}` | `{"rows": n}` |
| `files.describe` | `{"files", "format"}` | `{"columns": [[name, type]…]}` |
| `table.export` | `{"table_id", "path"}` | `{"files": n, "rows": n}` |
| `/v1/streams` and `/v1/stream-snapshots` | `"plan"` in place of `table_id` and `query` | Batches as `{"columns", "values"}`, or Arrow |

`create` refuses a name that exists. `merge` replaces the rows with the same key and adds the others. A job
that already finished changes nothing when it is sent again.

`table.export` writes the table, as it is at one moment, to a folder that is empty or doesn't exist: ordinary Parquet
files, and then `_delta_log/00000000000000000000.json`, the list of them in the form of Delta Lake. An export without
that list was cut off. Repeating it completes it, and an export that finished answers the same as long as the table
didn't change.

## Where rows come from

| `from` | Rows |
| --- | --- |
| `{"table": id, "columns": [name…]}` | The newest version of the table when the query starts, with the columns that the program knows |
| `{"files": path, "format": "parquet", "csv" or "json", "columns": {name: type}, "bad_rows": "stop", "skip" or "keep"}` | Files in the bucket. `files.describe` gives the ORM their columns first |

**The columns of a table** are the names in the model, in the order of the model, or those of `table.describe` when
there is no model. Positions count in this list and not in the table, so nothing that others do to a table moves a
column of a program that is already running:

- The server finds each column by its name, and reads only those.
- More columns in the table, or another order, change nothing.
- One that is missing is a `validation_error` with its name, also when no step uses it. The ORM then describes the
  table again and says which model has the column, and what to change.
- One that was dropped and added again is the new column, with its new type and without the old values. When a step or
  a value of the plan doesn't fit the new type, the server refuses it. When only the result has the new type, the ORM
  refuses it, because its model says another one.
- The list is required, with 1 to 128 different names.

All sources of one query are read at one moment. Files are listed when the query starts, and one that changes before
it was read is an error that says to run the query again.

- **A path** is `s3://bucket/` and the key of a file, of a folder, or a pattern with `*`, `?`, `[a-c]`, `{a,b}` and
  `**` for any folders. Files and folders whose names start with `_` or `.` are left out, unless the path names them.
  Only the places that the server allows can be used.
- **Compression** is known by the contents. CSV and JSON files can be gzip or zstd, and Parquet files snappy, gzip, zstd
  or none.
- **Columns** go by name, in any order. One that a file lacks is empty when its type ends with `?`, and an error
  otherwise. Others that the file has are left out. `files.describe` puts the columns of all files together.
- **Old dates in Parquet** files of Spark 2 follow another calendar before October 15, 1582, and the end of the file says
  so. They are read as the day that Spark wrote. A timestamp in such a file that can't be known exactly, one before 1900 in
  a zone whose clock changed, is an error with the name of its column.
- **Parquet columns without a type here**, such as a duration, a period or an interval, are an error with their name and
  not the number that the file keeps. Leave the column out of `columns`, or write it as an `int` in what makes the file.
- **CSV and JSON** follow DuckDB in what a value is. A row that doesn't fit the types of `columns` is a bad row.

## Steps

Each step sees only the columns the step before it left. A column is its position, from 0. Names exist
in the result and in messages, so two tables can have the same names.

| Step | Leaves |
| --- | --- |
| `{"do": "where", "all": [condition…]}` | The same columns, the rows for which every condition is true |
| `{"do": "select", "columns": [[name, expression]…]}` | These columns. If one holds a total, those without a total are the groups. What reads no column is the same for all rows and is no group |
| `{"do": "join", "with": {"from", "steps"}, "on": condition, "how": "inner", "left", "right", "full", "semi" or "anti"}` | The left columns, then the right ones. `semi` and `anti` leave the left ones. In `on`, the right columns come after the left ones |
| `{"do": "sort", "by": [["asc" or "desc", expression, "first"?]…]}` | The same, in order. Empty values are last unless `"first"` |
| `{"do": "limit", "rows": n, "skip": n?, "per": [expression…]?}` | The first rows, or the first for each value of `per` |
| `{"do": "distinct"}` | Each different row once |
| `{"do": "union", "with": {"from", "steps"}}` | The rows of both, repeated ones too. Same number and types of columns |
| `{"do": "explode", "column": n}` | One row for each item of a list |

Each call in the ORM is one step, in the order it was written. Nothing is joined together or left out, and
`steps` is there also when it is empty. Two calls are written with `select`:

- `with_columns` names every column. A column with the name of another takes its place, and new ones go last.
- A join `on` a name is a `join` with `eq`, then a `select` that keeps the column once, in its place on the
  left. Its value is the left one for `inner` and `left`, the right one for `right`, and
  `["fill_null", left, right]` for `full`. `semi` and `anti` need no `select`.

What a step can hold:

- Totals and `over` go in `select` only. One `select` has totals or `over`, not both. Outside the total, a
  column with a total has only values and other totals: `sum(a) / sum(b)`, but not `a / sum(b)`.
- `explode` puts the item in the place of the list, with its name. An empty list gives no row.
- `union` goes by position and keeps the names of the left side. Numbers of different size become the wider.
- `skip` leaves out the first rows, with `per` those of each value.
- `"bad_rows": "keep"` adds a last column `bad_row`, `text?`, with the text of the row. The other columns are
  empty in that row, so the ORM sends all their types with `?`. The text starts with where the row is, as in
  `s3://raw/orders/a.csv:12: 7,ten,ES`.

## Expressions

| Form | Means |
| --- | --- |
| `["col", 3]` | The fourth column of this step |
| `["text", "ES"]` `["int", "24"]` `["float", 0.5]` `["decimal", "10.00"]` `["bool", true]` `["date", "2026-12-22"]` `["timestamp", "2026-12-22T10:00:00.000000Z"]` `["bytes", base64]` `["null", type]` | A value |
| `["mul", a, b]` | A function of `functions.json` with its arguments. Options such as a unit or a pattern are plain JSON values |
| `["over", total, {"per": […], "order": […], "last": {"rows": 7} or {"seconds": 604800}}]` | A total or a rank over other rows, without joining them into one. All three options can be left out |

A value takes the type of the column it meets: with a decimal column `10` is `["decimal", "10"]`, and with a
float one `["float", 10]`. It takes its size too, so an `int16` divided with `floordiv` by `2` is an `int16`. A whole
number too large for that size is refused where it would be part of the answer. The item that `list_contains` looks for
and the `default` of `previous` and `next` are such values too. A decimal or a float that meets an int column keeps
its own type. Without a column, as in `when(a, 1).otherwise(0)`, the values decide together. `"NaN"`, `"Infinity"` and `"-Infinity"` are floats.

**Arguments and options.** What can be a column is an expression, such as the length in `slice`. The rest are
plain values after the arguments: a unit, a pattern, a zone, the name of a field, the new text in
`replace_matches`, the part in `percentile`, the number in `buckets`, the digits and scale in `to_decimal`. The
ones that can be left out go last, together in one object, which is only there when it has something:

| Functions | Object |
| --- | --- |
| `round` | `{"digits": 1}`. Without it, 0 |
| `extract` | `{"group": 2}`, and 0 is the whole match. Without it, the first group, or the whole match when the pattern has none |
| `count_distinct`, `percentile` | `{"error": 0.01}` |
| `previous`, `next` | `{"offset": 2, "default": expression}`. Without them, 1 and empty |
| `to_date`, `to_timestamp` | `{"pattern": "dd/MM/yyyy", "errors": "null"}` |
| `to_int`, `to_float`, `to_decimal`, `to_bool` | `{"errors": "null"}` |

- `["when", condition, value, condition, value, otherwise?]` is flat. `["is_in", a, value, value…]` too.
- `over` always has its object, `{}` when it is the whole result. `order` is written as `by` in `sort`.
- Patterns of dates are PySpark's: `yyyy-MM-dd HH:mm:ss`.
- A date plus a number of days is `add_days`, and a timestamp plus seconds is `add_seconds`.

A `last` in rows counts this row too. Without `last`, an order means from the first row to this one, with
equal rows included, as in SQL.

## Types

`text`, `int` (64 bits, or `int32`, `int16`, `int8`), `float` (64 bits, or `float32`), `decimal(digits, scale)`
up to 38 digits, `bool`, `date`, `timestamp` (microseconds, UTC), `bytes`, `list(type)`, `record{name: type}`.
A type followed by `?` can be empty. A decimal without digits in the model is `decimal(18,4)`, which fits in 64
bits.

**Results of functions.** `functions.json` has the kind. This is the exact type:

| Of | Type |
| --- | --- |
| Two ints | The larger size. `div` gives `float` |
| An int or a float with a float | `float`, or `float32` when both are |
| `add`, `sub` of decimals `(p1,s1)`, `(p2,s2)` | scale `s = max(s1,s2)`, digits `max(p1-s1, p2-s2) + s + 1` |
| `mul` | scale `s1+s2`, digits `p1+p2+1` |
| `div` | scale `s = max(6, s1+p2+1)`, digits `p1-s1+s2+s` |
| `mod` | scale `s = max(s1,s2)`, digits `min(p1-s1, p2-s2) + s` |
| `when`, `fill_null`, `greatest`, `least`, `union` | The type that holds all: scale `s = max(s1,s2)`, digits `max(p1-s1, p2-s2) + s`. Past 38 digits the scale gives way, and the digits before the point stay |
| `round(d)` of a decimal `(p,s)` | scale `min(s, d)`, digits `p-s + min(s, d) + 1`, because 9.99 rounds to 10.0. With `d` below 0, scale 0 and digits `max(p-s, -d) + 1` |
| `sum` | `int` for any int, `float` for any float, `decimal(38, same scale)` |
| `avg`, `percentile` | `float`, or a decimal with 4 more digits and 4 more scale, up to 38 |

- An int that meets a decimal counts as `(20,0)`, `int32` as `(10,0)`, `int16` as `(5,0)` and `int8` as `(3,0)`. A
  value has the digits it is written with: `0.05` is `(2,2)`.
- With more than 38 digits, the scale becomes `max(38 - (digits - scale), min(scale, 6))` and the digits 38. The
  value is rounded, a half away from zero. These rules are PySpark's.
- Two lists of the same items are one type, whether or not an item can be empty, and the result says that it can.
  The same holds for the fields of a record.

**When a result can be empty.** When an argument can, apart from these:

| Function | Can be empty |
| --- | --- |
| `null_if`, `ln`, `log10`, `log2`, `extract`, `list_get`, anything with `"errors": "null"`, `when` without a last value | Always |
| `list_contains` | Also when an item of the list can be: when no item is the value and one is empty, nobody knows |
| `previous`, `next` | Always without a `default`. With one, as their column |
| `stddev`, `variance`, `correlation` | Always, because they need two values |
| `fill_null` | As its second argument |
| `greatest`, `least` | Only when all their arguments can |
| `count_rows`, `count`, `count_distinct`, `to_list`, `is_null`, `same_as`, ranks | Never |
| Other totals | Also when the `select` has no group, because there can be no rows |

After a join, the columns of the side that can be missing can be empty: the right ones for `left`, the left ones
for `right` and all for `full`. The column that a full join on a name keeps, `["fill_null", left, right]` of the two
keys, can be empty only when one of them could be before the join.

## Tables and rows

| Operation | Takes |
| --- | --- |
| `table.create` | `{"name", "columns": [[name, type]…], "key", "format": "parquet"}`. `table.describe` gives the same back, in the same order |
| `table.insert_many` | `{"table_id", "columns": [name…], "values": [[…]…]}`, by column as in a result |
| `table.load` | `{"table_id", "files", "format", "bad_rows": "stop" or "skip"}`. Gives `{"files": n, "rows": n, "bad_rows": n}`, of the files that weren't loaded before. A file is known by its name and its version, so one that changed is loaded again |
| `table.add_column` | `{"table_id", "column": [name, type]}`. The type ends with `?`, because the old rows have no value |

- A description is `{"id", "name", "columns", "key", "format"}`. `key` is null in a table that `query.save` made.
- `table.get`, `table.update`, `table.upsert` and `table.insert` keep their rows as JSON objects, with the values in
  the forms below.
- A column whose type has no `?` refuses an empty value, and the message names it.
- An OLTP table takes `text`, `int`, `float` and `bool`, and refuses the others by name.
- These replaced `schema`, `rows`, `utf8`, `int64` and `float64`. Both engines refuse those with a message that
  says the new form.

## Results

```json
{"columns": [["country", "text"], ["revenue", "decimal(38,2)"]], "values": [["ES", "PT"], ["1234.50", "20.00"]], "next": null}
```

- Values go by column, not by row. It is smaller and quicker to turn into objects.
- Integers are JSON numbers with every digit. Decimals, dates and timestamps are text, in the forms above.
- Bytes are base64, a list is a JSON list and a record is a JSON object. A float that JSON has no number for is
  `"NaN"`, `"Infinity"` or `"-Infinity"`.
- `next` is null at the end. Otherwise it asks for the next part of the same result, from the same moment.
- The next part is `query.collect` with `{"next": text}` and nothing else. A `next` can be asked for twice, so a
  lost answer costs one more request.
- An ORM that can read Arrow asks for `"format": "arrow"` and gets Arrow batches: the body is one Arrow stream of
  type `application/vnd.apache.arrow.stream`, and the header `X-Nabedra-Next` has `next`. Errors are JSON as always.

## Rules

These are the documented rules the records ask for. Where PySpark 4 and DuckDB differ, PySpark's holds.

- A number that doesn't fit, a division by zero and a text that isn't a number are errors that name the
  column. `errors: "null"` on a conversion gives an empty value instead, and `null_if(0)` avoids the division.
- `sum`, `avg`, `min` and `max` of nothing are empty. Counts are 0.
- Sums are exact. For floats that means the exact sum, rounded once, so it doesn't depend on the order.
- An empty value equals nothing in a condition or a join, and is one value of its own in a group, a
  `distinct` and a sort.
- A row that a filter removes gives no error either, wherever the server works the filter out.
- Different from both: empty values sort last in either direction.
- Texts compare by their UTF-8 bytes.
- The server checks every type again. A plan it doesn't accept is refused before any file is read, with
  the step, the column's name and what would be right.
- A table in an OLTP database takes `where`, `select` of plain columns, `sort` by plain columns, and `limit` with
  `skip`. Its conditions are `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `between`, `is_in`, `is_null`, `and`, `or` and `not`. Any
  other step or function is refused with a message that says it needs an OLAP table.

### Where a function differs from PySpark

| Function | Here |
| --- | --- |
| A value next to a `float32` column | Is a `float32` too, so `where(col.h == 0.1)` finds the rows that were written as `0.1`, and `col.h + 0.1` is a `float32`. PySpark compares with the 64-bit `0.1`, which no `float32` is. For that, write `col.h.to_float() == 0.1` |
| A value next to a small int column | Has the column's size, so `col.e * 100` of an `int8` is an error when it doesn't fit, never another number. PySpark works it out as an `int`. For that, write `col.e.to_int() * 100` |
| Comparing decimals, and decimals with ints | Is exact. PySpark rounds both to one type of 38 digits first, so there `1 < 1.0000000001` can be false |
| `percentile` between two floats whose distance no float holds | Is the value between them. PySpark gives `Infinity` |
| `stddev`, `variance`, `correlation` of floats whose squares no float holds | Are the right number, or an error when no float holds it either. PySpark gives `Infinity`, `NaN` or 0 |
| `floor`, `ceil`, `sign` | Give an `int`, and refuse a float that has none, such as `NaN` or `1e300` |
| `extract` without a match, `list_get` outside the list | An empty value |
| `split` | Cuts at a text, not at a pattern |
| `add_days`, `add_months` | A timestamp keeps its time |
| `to_text` | Writes the shortest digits that give the same float back |
| `to_float` | Refuses texts that only Java reads as a number: `1d`, `2f` and `0x1p3` |
| `to_timestamp` | Refuses a time without a day, such as `12:30`. PySpark takes the day on which it runs, so its answer changes. For a day of your own, write `concat("2026-12-22 ", col.s).to_timestamp()` |
| `to_decimal` | Refuses `NaN` and infinity |
| `lower`, `upper` | Both are done when both are written: `upper().lower()` of `ß` is `ss`. PySpark leaves the first one out |
| Patterns of text | `$` is the very end. Looking ahead or behind, group references and possessive repetition are refused |
| `in_zone` | Uses the time zone rules of 2024a |
| `floordiv` | Keeps the size of its ints, and refuses the one answer that doesn't fit: the smallest number by -1 |
| `div` of two `float32` | Gives a `float32` |

`ln`, `log10` and `log2` of 0 or less are empty, as in PySpark.

## Mistakes

Both ORMs find these while the query is built, and give the same message. `plan-vectors.json` has them.

- An answer whose type says it can't be empty is refused when the table above says it can. `.optional()` or
  `.fill_null()` settles it. An answer without a model or a shape isn't checked.
- A misspelled name gets the closest one: the fewest letters to add, remove or change, without looking at
  capitals, and at most one in three of what was written, or one. The first one wins a tie. When none is close,
  the message lists them all.
