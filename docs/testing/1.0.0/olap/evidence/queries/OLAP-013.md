# OLAP-013: It has the types analysis needs

**FAIL**, 2026-12-23. Round trips of every type held and 946 of 950 queries agreed. Sentences 2, 3 and 4
each have cases that are false. The negative control failed as it must.

## What ran

- Product: `26c60f49` (the branch changes no product code). Server built from it, sha256 `64e60779…5ed9`.
  The control's server `aa0070e0…c437`.
- GitHub `ubuntu-24.04` runner, zone `Asia/Kathmandu` (+05:45), a local S3 bucket (rustfs) in a container,
  Spark 4.3.0, DuckDB 2.0.1, pandas 3.1.2, pyarrow 27.0.0.
- Types: int 64, 32, 16, 8; float 64, 32; bool; text; bytes; date; timestamp; decimal (38,0) (38,38)
  (38,10) (18,4) (9,2); a list of each; a record of all of them; `list(list(int8))`, `list(record)` and a
  record holding a list and a record. Each table: boundary rows, 100,000 random values, 10,000 empty.
- Run 1, [51354139565](https://github.com/nabedra/database/actions/runs/51354139565) at `7c564cf6`:
  everything. Run 2, [51363096253](https://github.com/nabedra/database/actions/runs/51363096253) at
  `5e98b8e9`: sentences 1, 2 and the control again, after correcting two mistakes of the check. It did not
  send again the refusals that the reference calls retryable, and its control also passed when a read ended
  in an error. These are corrections of the check, not a second attempt. An earlier run, 51338036775, only
  built the servers.
- Raw: [run 1](assets/OLAP-013/run1-results.json) (sentences 3 and 4), [run 2](assets/OLAP-013/run2-results.json),
  [the smallest programs' output](assets/OLAP-013/findings.txt).

## Sentences

| Sentence | Observed |
| --- | --- |
| 1. Round trip through each ORM, Parquet and Arrow | **Held.** 80 of 80 cases, value by value and float bits: Python ORM (with a model, by name, `get`), TypeScript ORM (both directions across the two), Arrow out and back, `export` then `db.read` and `table.load`, and after `SIGKILL` and a restart. |
| 2. Filter, group, join, sort agree with DuckDB | **False.** 950 Python ORM queries on 100,000 rows of 36 columns: 946 agree (40 order comparisons of lists and records by PySpark's rule, see Readings), 4 are refused (F4). |
| 3. Files of Spark, pandas and DuckDB, and the reverse | **False.** 211 cases, 14 fail: 8 Spark old-calendar (F1), 6 DuckDB version 2 (F5). All others read equal. DuckDB, pandas and Spark read our exports equal, with our types. |
| 4. Refused with the column's name before anything is written | **False.** 299 cases, 39 fail (F2, F3, F6, F7). |
| Negative control | **Failed as it must.** A build reading zoneless timestamps as local time gives each one 5 h 45 min early: Spark INT96 (100,000 rows), Spark `timestamp_ntz`, pandas and DuckDB zoneless. Files that name UTC still read equal. |

Sentence 3 wrote, per tool: Spark INT96, micros, millis, `ntz`, dictionary off, version 2 pages, large
pages, gzip, zstd, none, legacy format, legacy calendar; pandas its usual and Arrow types, dictionary off,
gzip, zstd, none, INT96, millis, nanos, zoneless, format 1.0, version 2 pages, delta encodings, large
pages, many row groups; DuckDB usual, zoneless, `TIMESTAMP_S`, `_MS`, `_NS`, gzip, zstd, none, version 2
(with and without zstd), dictionary off and on, large and small row groups. The usual settings had
100,000 random values, the others 5,000. Large pages held texts and bytes of megabytes. Each variant's
codec and encodings are in the raw results. lz4 and brotli (6 files) were refused with nothing loaded.

## Findings

Each runs in [findings.py](../../helpers/OLAP-013/findings.py).

**F1. Spark's old calendar reads as other days.** With `datetimeRebaseModeInWrite=LEGACY` (and the INT96
setting), Spark writes `DATE '1000-01-01'` and reads it back. We give `1000-01-06`, date and timestamp,
without a word. Right: `1000-01-01`, or a refusal. `0001-01-01` is refused as outside years 1 to 9999.

**F2. What is no record is stored as an empty record.** Right: refused, naming the column.

```typescript
const Shop = model("s", { k: int(), at: record({ name: text().optional() }).optional() }, { key: "k" })
await shops.insert({ k: 1n, at: new Map([["name", "Main"]]) })   // stored { name: null }; Set, Date, RegExp too
```

```python
class Other:
    def __init__(self): self.zzz = 1
shops.insert(Shop(k=1, at=Other()))              # stored Street(name=None)
shops.insert(Shop(k=2, at={"nmae": "Main"}))     # stored Street(name=None): the unknown field is dropped
```

**F3. Durations, periods and intervals are read as bare integers**, by `db.read` and `table.load`.
`pa.array([1], pa.duration("s"))` and `pa.duration("ns")` both give `1`; a pandas daily period of
2026-01-01 gives `20454`; Spark's `INTERVAL '1-2' YEAR TO MONTH` gives `14`. There is no type for them, so
right is a refusal naming the column.

**F4. `list_contains` is refused on every list of int8, int16, int32 and float32**, in both ORMs:
`n.list_contains(1)` on `list(int8)` answers `"n" (list(int8)) has items of type int8, and the number 1
isn't`. DuckDB answers it.

**F5. A DuckDB version 2 file with a wide int32 column can't be read.**
`COPY (SELECT unnest([-2147483648, 2147483647]::INTEGER[])) TO 'a.parquet' (FORMAT parquet, PARQUET_VERSION V2)`
gives `'min_delta' too large`. DuckDB reads it back; pyarrow 27 can't open it either, so DuckDB's deltas
are probably wider than the column. `scripts/testing/realenv/olap_types.py` halves its int32 values to
avoid this.

**F6. A model with a type there is none of is refused without the column's name**, before anything is
written. `column(digits=39)`, `decimal(39, 0)`: `A decimal has 1 to 38 digits, … 39 and 0 don't fit.` The
same for scale over digits, 0 digits, and in TypeScript `int(128)`, `int(24)`, `float(16)`, `list()` and
`record({})` (the last two lack a type rather than name an unsupported one).

**F7 (minor). A lone surrogate** in a Python text is refused without the column:
`Operation payload must encode as finite UTF-8 JSON`. TypeScript names it. It is a value, not a type.

## Readings

- **Compressions.** The task of this check asks for the writers' compressions; `orm/contract/olap/PLAN.md`
  says "snappy, gzip, zstd or none". Read: another codec has to be refused clean, and was.
- **Order of lists and records in a condition.** The record says "agree with DuckDB"; PLAN.md says "Where
  PySpark 4 and DuckDB differ, PySpark's holds". An empty item is smallest to PySpark and to us, largest to
  DuckDB. Read: PySpark's holds; our 40 such comparisons equal it and leave DuckDB only on rows with an
  empty item or field.
- **Sorting them.** Our sort equals DuckDB and differs from PySpark, which "empty values sort last in either
  direction" covers if it includes items. Read so. The owner should know the result: `[1, None] < [1, 2]`
  is true in a filter, and an ascending sort puts `[1, 2]` first.

## Also seen, not judged

- Large results are often refused and succeed when sent again: in run 2, 136 reads got `StorageError`
  ("stream authority or storage is unavailable") and 17 `OverloadedError`, at most 3 collects in a row.
  `read_retries` is 0 unless set. 8 TypeScript `insertMany` calls got `OverloadedError` ("request replica
  capacity exhausted") under the sustained load.
- A Python model can't declare `list(int8)`, `list(float32)` or a list of decimals other than (18,4)
  (`bits= is for int and float`); TypeScript can. The check made those tables with `table.create`.
- No ORM call takes an Arrow table: the way back from Arrow was through rows.

## Not observed

Queries of sentence 2 and file reading of sentence 3 through TypeScript; more than one server; S3 itself;
Spark's `lzo`; the statistics in our files' footers, which the implementers' `olap_types.py` checks.

## Run it again

Dispatch `nabedra-build.yml` with `checks=olap-013`, or on Linux with Docker, Java 17, Node 22 and Python
3.11: `bash docs/testing/1.0.0/olap/helpers/OLAP-013/run.sh`. `OLAP013_ONLY=1,2,control` runs a part.
The smallest programs: `PYTHONPATH=orm/python/src python findings.py --binary <nabedra-db> --typescript
<built orm/typescript>`.
