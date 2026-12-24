# OLAP-006: the same query gives the same answer as DuckDB and PySpark

**FAIL.** Sentence 1 is false: of 50,000 queries 423 differ somewhere, and 337 of them come from 11 product
defects. Two more defects, met only by hand-written programs, make 13. Sentence 3 is false: two queries are
refused after 25 s on 3 workers and answer on 1. Sentences 2 and 4 and the negative control held.

| | |
| --- | --- |
| Product | `26c60f49` of `main`, `nabedra-db 0.5.1 olap`, SHA-256 `64e60779bc9de3c5fc940020dcfbcf1836571118bee91508a56910be8ca66ed9`. All 24 jobs built the same bytes |
| Check | [`olap-006`](../../../../checks/olap-006.toml), [helpers](../../helpers/OLAP-006/). The jobs ran commits `5bc9f9fc`, `e10040f8`, `d85d3296` and `d9386dca`. The queries and the data are the same in all of them |
| Record run | 24 jobs of `nabedra-build.yml`, [run numbers](assets/OLAP-006/runs.txt). [Merged results](assets/OLAP-006/merged.json) |
| Negative control | [GitHub Actions 51386212230](https://github.com/nabedra/database/actions/runs/51386212230), check `30f86324`, control build SHA-256 `ce8b156c54c84057532d01bc3e7757e9441e147669591094fe0a39563e8fafc1`. [Results](assets/OLAP-006/control.txt) |
| Machines | `ubuntu-24.04` runners with 24 GiB of added swap, RustFS in Docker, DuckDB 2.0.1, PySpark 4.3.0, PyArrow 27.0.0, Python 3.11. Replays and hand programs on a 16-thread laptop (WSL Ubuntu), with the same server binary |
| Attempts | 1 of 2 |

## What was observed

The 200 data sets have 0 to 1,000,000 rows, 8,644,202 in all: 8 are empty and 4 have a million. Each set got
250 queries built with the Python ORM. Each query was asked of one server restarted with cold caches, again
warm, twice of 3 workers, of DuckDB and of PySpark, with the question for the two references written apart
from the ORM's plan.

| Sentence | Result | Measured |
| --- | --- | --- |
| 1. No difference that is not on the list | **Failed** | 423 failures, table below. The rest: 45,765 equal in all answers, 3,411 equal to PySpark where DuckDB differs, 199 float or approximate totals decided by their exact value or error bound, 193 errors that PySpark raises too, 7 where PySpark 4.3 itself fails on `abs` of a 38-digit decimal and DuckDB agrees with us, 2 compared with DuckDB only |
| 2. Every operator, type and pair at least 100 times | Held | 135 operators (16 steps, 119 functions), least `avg` 3,083. 14 types, least `record` 8,152. 9,045 pairs, least `buckets` with `union` 118, median 358. Only queries that both we and PySpark answered count |
| 3. 1 and 3 workers give equal rows | **Failed** | No query gave different rows. 3 of 50,000 differ: 2 are refused on 3 workers with `StorageError: read result unavailable` after 25 s (finding 2), and 1 first answer of the 3 workers was lost (`TransportError: Response lost during HTTP I/O`), which 72 repeats on 12 new clusters did not show again. Every worker did work in every set of 10,000 rows or more |
| 4. A failing case shrinks and replays | Held | 169 cases cut down by the jobs, none failed to; the 157 that keep their rows have at most 4. `run.sh replay --dataset 11 --query 45` rebuilds the set from its seed, fails the same way and cuts it to one short query: [output](assets/OLAP-006/replay-11-45.txt) |
| Negative control: a file skipped by a wrong minimum | Failed as it should | 800 queries over 8 sets, 116 failures, 108 of them not in the record run. 26 have fewer rows than PySpark. `db.table(Fact).where((col.k == 20))` answered `[]` |

The 423 failures, each put to one cause ([merge.py](../../helpers/OLAP-006/merge.py)):

| Failures | Cause |
| --- | --- |
| 337 | Product defects: findings 1, 2, 4 to 7 and 9 to 13 |
| 44 | Read as a documented difference (readings 4 to 7) |
| 32 | No difference: 23 float totals where ours is the exact value and a reference's is not, 5 approximate totals within their error ([each](assets/OLAP-006/adjudicated.txt)), 4 mistakes in the check's references |
| 9 | PySpark's own defects and optimizer rewrites (reading 8) |
| 1 | The lost response of sentence 3 |

## Findings

`T` has `id`, `h float32`, `g float`, `e int8`, `n decimal(7,4)`, `s text`, `tags list(text)?`, `raw bytes`
and `big decimal(38,10)`, and `t = db.table(T)`. Its three rows:

| id | h | g | e | n | s | tags | raw | big |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 0.1 | 1.0 | 100 | 999.9999 | `١٢` | empty | `b'abc'` | -52.8914028108 |
| 2 | 2334.0 | 2.0 | -128 | 1.2345 | `straße` | `['x']` | `b'\xff'` | 1.0000000001 |
| 3 | 0.5 | 3.0 | 1 | 2 | `a` | `[None, 'a']` | `b'a'` | 2 |

[findings.py](../../helpers/OLAP-006/findings.py) runs every program on 1 and 3 workers, DuckDB and PySpark:
[output](assets/OLAP-006/findings.txt). Ours is the same on 3 workers except where said. "Rule" is in
`orm/contract/olap/PLAN.md`. "Failures" counts the record run.

| # | Program | Ours | DuckDB | PySpark | Rule broken | Failures |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | `t.select(col.id, r=row_number().over(order_by=col.g == float("nan")))`, or `col.g.fill_null(float("nan")).sum().over()` | The request's task panics, `src/engine/plan/tree.rs:451` "each came from a column" ([log](assets/OLAP-006/server-panic.txt)). 1 worker: `TransportError`, 3 workers: `StorageError: cluster exchange failed` | `[1, 2, 3]` | `[1, 2, 3]` | An answer, not a crash | 16 with the next |
| 1b | `t.select(g=col.g.is_in([float("nan")]), n=count())` | `ValidationError`: "g" is next to a total and is neither a total nor a group | `[False]` | `[(False, 3)]` | A column without a total is a group | |
| 2 | 400,000 rows with 2 keys, joined with itself on the key, `.count()` | 3 workers: `StorageError: read result unavailable` at 25 s. 1 worker: `80000000000` after 69 to 98 s | | | Sentence 3. The limit is `OPERATION_TIMEOUT` in `server/src/cluster/receipt_observation.rs`, and the ORM's docs don't name it | 2 |
| 3 | `t.where(col.h == 0.1)`; `t.select(col.h + 0.1)` | Row 1; `0.20000000298023224` | No row; `0.20000000149011612` | As DuckDB | A difference that is not on the list (reading 1) | by hand |
| 4 | `col.n.round(2)` then `.distinct()`; `col.n.round(0).avg()`; `col.big.round() < col.big` | `ValidationError: a decimal has more than 7 digits` (999.9999 rounds to 1000.00); `334.33333333`; `[True, True, False]` | `1000.00`; `334.333…`; as ours | `1000.00`; `334.3333`; `[True, False, False]` | `round` keeps the input's type here, so a result can't hold what it rounds to and later types differ | 28 |
| 5 | `col.s.to_decimal(10, 2, errors="null")` | Empty for `١٢` | Empty | `12.00` | PySpark's holds | 87 |
| 6 | `col.raw.to_text()` | `ValidationError`: not a text in UTF-8, for the whole query | `\xFF` | `�` | PySpark's holds | 27, and 11 more (see "Not observed") |
| 7 | `col.tags.fill_null(col.s.split(' '))`, also with `when()`, a comparison or `union` | The ORM refuses: "Compare columns of one type" | `[['١٢'], ['x'], [None, 'a']]` | As DuckDB | Two lists of text are one type; only whether an item can be empty differs | 161 |
| 8 | `col.e * 100` (`int8`) | `LimitExceededError`: does not fit its type | Error | `[10000, -12800, 100]` | A difference that is not on the list (reading 1) | by hand |
| 9 | `t.with_columns(r=col.id / (col.id - 1)).explode(col.tags).where(col.id.to_float().ceil() > 1).select(col.r)` | `column "r": division by zero` | `[2.0, 1.5, 1.5]` | As DuckDB | The plan never changes a result: both references drop the row before they divide | 1 |
| 10 | `t.where(col.id <= 2).select(r=when(col.id == 1, float("-inf")).otherwise(col.g).percentile(0.5))` | `-inf` | `-inf` | `NaN` | PySpark's holds | 6 |
| 11 | `col.s.replace('a', '1d').to_float(errors='null')` | Empty | Empty | `1.0` | PySpark's holds; only `2f` and `0x1p3` are listed | 4 |
| 12 | `col.s.replace('a', '12:30').to_timestamp(errors='null')` | Empty | Empty | Today at 12:30 | PySpark's holds; its answer changes with the day | 3 |
| 13 | `(col.id - col.id).correlation(when(col.id == 1, float("inf")).otherwise(col.g))` | `NaN` | `NaN` | Empty | PySpark's holds: a side that is constant gives no correlation | 2 |

Fixes are somebody else's. Findings 3 and 8 can also be closed by putting the sizing rule on the list.

## Readings

Where the record and the product's texts could be read two ways:

1. **What the list is.** Record: "No difference that is not on the list." Read as PLAN.md's "Rules" and "Where
   a function differs from PySpark". The sizing of a literal is said elsewhere ("Expressions": "It takes its
   size too") and names no difference, so what it does is counted (findings 3 and 8). A filter that silently
   keeps another row is what a user must be told. The verdict is the same either way.
2. **Two references that disagree.** Record: "what DuckDB and PySpark give". PLAN.md: "Where PySpark 4 and
   DuckDB differ, PySpark's holds." Equal to PySpark is no difference.
3. **Float totals.** Record: "floats within 1 part in 10^12". PLAN.md: "For floats that means the exact sum,
   rounded once." The references add floats one at a time, so where ours differs and equals the exact value of
   every row, it is no difference. Chosen for reliability.
4. **A total beyond the largest float** (26): ours is an error, the references give `Infinity`. PLAN.md: "A
   number that doesn't fit … [is an] error".
5. **Empty values inside a list or a record** (11), as in `col.tags.max()`, which gives `[None, 'a']` here and
   in DuckDB, `['x']` in PySpark. PLAN.md: "empty values sort last in either direction", read to hold inside
   too.
6. **A row over 8 MiB** (6), from `to_list`: refused. The ORM's reference: "each part of a result are capped at
   8 MiB".
7. **`to_float` of `2F`** (1): refused like the listed `2f`.
8. **PySpark against itself** (9). Where PySpark gives our answer once the step that changes it is off, or
   DuckDB gives it, the difference is PySpark's: skipping cached rows and Parquet files by min and max around
   `NaN`; a condition worked out before the types of a `union`; `lower(upper(x))` rewritten to `lower(x)`;
   work left out under an offset or the sort of one row, so a bad value raises nothing; `abs` and negation of
   a 38-digit decimal failing.

## Not observed

- The 3 workers were not restarted between queries, so their caches were cold only when a worker first read a
  file of a set. The single server was restarted before every query.
- Above 3,000 rows of facts, a query with a row for each is cut to the first rows of a total order, so those
  answers are compared on at most some thousand rows. Totals go over every row. Windows that cost the square
  of the rows are not built over large sets.
- 2 queries were compared with DuckDB only: PySpark's process died in one and another ran over 120 s.
- 53 queries with a date outside the years 1 to 9999 raised while Python read the answer, ours and PySpark's.
  Our message is then `ProtocolError: The server sent a value that is not date`.
- 11 queries where PySpark could not hand bytes that are not UTF-8 to Arrow counted as agreeing with our
  error. They are finding 6.
- The references write a literal in the size of the column, so the run does not measure the sizing rule.
  Findings 3 and 8 come from reading and are shown by hand.
- A correlation with a constant side counts as equal to `NaN` or empty where its exact value decides, so
  finding 13 can have more cases than 2.
- Jobs cut down failures of sets of at most 20,000 rows. Jobs at `d85d3296` and earlier could drop every
  total of a grouped `select` while cutting, which leaves a small case that says little. `replay` cuts it
  again with the check as it is now.

## Outside this record

Seen while building the check, for whoever owns the writes:

- A table with a record column: after a row whose record is empty, 3 workers refuse the next `insert` with
  `ValidationError: invalid prepared payload`, and 1 worker answers the third with `UnknownOutcomeError` after
  231 s.
- `table.load` of 1,000,000 rows on the 3 workers answered `UnknownOutcomeError` after 25 s and finished later.

## Corrections to the check

Mistakes of the check were corrected without counting as attempts. The ones that touch results:

- PySpark numbers rows with 32 bits: `row_number`, `rank`, `dense_rank` and `ntile` are now cast to 64 (3
  failures in jobs that ran before).
- `atan2` with a literal got a `float32` literal in the references, where PySpark keeps a double (1).
- The first jobs ran out of memory, and PySpark's `count_distinct` of records over a whole group never ended.
  Jobs without a result were run again; none had reported.

## Run it again

```bash
SHA=$(git rev-parse nabedra/check-olap-006)
for k in $(seq 0 23); do gh workflow run nabedra-build.yml --ref nabedra/check-olap-006 -f sha=$SHA \
  -f request_id=t06-run-$k-${k}of24 -f base=false -f checks=olap-006; done
# the negative control: request_id=t06-control
python docs/testing/1.0.0/olap/helpers/OLAP-006/merge.py */evidence/olap-006/summary.json
bash docs/testing/1.0.0/olap/helpers/OLAP-006/run.sh replay --dataset 11 --query 45
```

`merge.py` and `findings.py` need the Python of [run.sh](../../helpers/OLAP-006/run.sh) with
`PYTHONPATH=orm/python/src:docs/testing/1.0.0/olap/helpers/OLAP-006`.

The implementers' own comparisons don't cover this: `scripts/testing/olap_plans_against_duckdb.py` asks
DuckDB only, on small tables and one shape at a time, without PySpark, extreme values, or 1 against 3 workers,
and `columnar_functions_against_pyspark.py` compares the functions of a crate without the ORM.
