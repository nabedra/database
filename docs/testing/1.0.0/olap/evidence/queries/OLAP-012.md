# OLAP-012: It answers all 22 TPC-H questions

**PARTIAL_PASS.** The record wants scale 1 on the laptop, and that has not been seen yet. The five sentences and the negative control were observed, on a GitHub runner rather than the
laptop, in two runs. Loading at scale 10 has a defect: `save()` answers "outcome unknown" after 25 s
(see [Findings](#findings)). The verdict depends on reading "No query fails" as "none of the 22"
(see [Readings](#readings)).

| | |
| --- | --- |
| Product | `26c60f49` of `main` (the commits after it add only this check), `nabedra-db 0.5.1 olap`, SHA-256 `64e60779bc9de3c5fc940020dcfbcf1836571118bee91508a56910be8ca66ed9`, the same in both runs |
| Check | [`olap-012`](../../../../checks/olap-012.toml), [helpers](../../helpers/OLAP-012/) |
| First run | [GitHub Actions 51344720041](https://github.com/nabedra/database/actions/runs/51344720041) at `a3cef3ad`, every part: sentences 1 to 4 and the control held, sentence 5 did not. [Results](assets/OLAP-012/full-run.json) |
| Second run | [GitHub Actions 51353524640](https://github.com/nabedra/database/actions/runs/51353524640) at `b6ddcb5d`, the three machines only, after a correction of the check: sentence 5 held. [Results](assets/OLAP-012/three-machines-run.json) |
| Machine | An `ubuntu-24.04` runner: 4 processors, 15 GiB. DuckDB 2.0.1 (data and answers), PySpark 4.3.0 on OpenJDK 17, Python 3.11.18, Node 22.23.5 |
| Bucket | RustFS in a container on the same runner |

The questions were written from the text of the specification, before reading the implementers' versions:
[queries.py](../../helpers/OLAP-012/queries.py) and [queries.ts](../../helpers/OLAP-012/queries.ts).

## What was observed

| Sentence | Result | Measured |
| --- | --- | --- |
| 1. All 22 answers equal the reference answers | Held | Scale 1 (6,001,215 order lines): 88 of 88 answers (22 questions, both ORMs, from Parquet files and from own tables) pass the tolerances of specification 2.1.3.5. Every value is equal except averages and quotients, which differ by at most 1.2e-5 of the value (`mkt_share`) |
| 2. The same rows in Python and TypeScript | Held | 44 of 44 pairs equal at scale 1. In the second run also 22 of 22 at scale 10 |
| 3. No intermediate result kept by the app | Held | Each question is one query and one `collect()`. All 22 Python queries are built against a server address where nothing listens, so no step can have asked for rows |
| 4. At most 1.2 times PySpark's time | Held | Median of 3 sums of the 22 at scale 1: **6.52 s against 28.69 s, 0.23 times**. Sums: nabedra 6.52, 6.54, 6.27; PySpark 28.77, 28.69, 26.82 |
| 5. No query fails at scale 10 on 3 workers with 4 GB each | Held in the second run | 59,986,052 order lines in own tables, three containers limited to 4 GiB: 44 of 44 answers (22 questions, both ORMs), 0 differ from DuckDB's over the same files. Python's 22 take 124.6 s together, TypeScript's 118.1 s. No server ended and none was killed for memory |
| Negative control | Failed as it should | Question 6 without `l_quantity < 24` answers 568264314.8435, the reference has 123141078.2283. With the filter it passes |

### Sentence 4: where each side read from

Both read the same Parquet files, one for each table, from the same bucket: nabedra with
`db.read("s3://…/*.parquet", Model)`, PySpark over `s3a` (`hadoop-aws` 3.5.0). Both had 4 processors and
8 GiB: nabedra its defaults (4 compute threads, 8 GiB worker budget), PySpark `local[4]` with
`spark.driver.memory` 8g. Peak memory was 2.08 GiB for the server and 9.22 GiB for Spark's JVM. Each of
four rounds ran all 22 on one side and then on the other; the first round warmed both up and is not
counted (6.03 s against 40.21 s).

| Also measured, median of 3 | Sum of the 22 |
| --- | --- |
| nabedra from its own tables | 7.98 s |
| PySpark from the runner's disk, not the bucket | 27.00 s |
| nabedra from the files, restarted before each run | 6.59 s |

PySpark's answers in the first counted round pass the reference too.

### Time of each question

Seconds. Scale 1 is the median of 3 on one machine (first run, Python ORM). Scale 10 is one run on three
machines that share the runner's 4 processors (second run).

| Question | nabedra, files | PySpark, bucket | nabedra, tables | PySpark, disk | Scale 10, Python | Scale 10, TypeScript |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 0.26 | 2.51 | 0.43 | 2.67 | 7.25 | 6.97 |
| 2 | 0.07 | 0.63 | 0.17 | 0.64 | 1.61 | 1.24 |
| 3 | 0.46 | 1.42 | 0.53 | 1.20 | 7.95 | 7.17 |
| 4 | 0.17 | 0.94 | 0.20 | 1.02 | 4.69 | 4.36 |
| 5 | 0.33 | 1.76 | 0.37 | 1.59 | 5.57 | 5.23 |
| 6 | 0.12 | 0.20 | 0.17 | 0.33 | 3.71 | 3.63 |
| 7 | 0.30 | 1.51 | 0.31 | 1.51 | 6.57 | 6.70 |
| 8 | 0.33 | 0.97 | 0.35 | 0.99 | 5.15 | 4.91 |
| 9 | 0.56 | 1.69 | 0.66 | 1.65 | 9.76 | 9.28 |
| 10 | 0.37 | 1.61 | 0.46 | 1.39 | 8.01 | 7.41 |
| 11 | 0.05 | 0.64 | 0.11 | 0.55 | 0.77 | 0.60 |
| 12 | 0.26 | 1.19 | 0.32 | 0.90 | 5.58 | 5.33 |
| 13 | 0.33 | 1.31 | 0.23 | 1.16 | 3.44 | 3.10 |
| 14 | 0.20 | 0.48 | 0.22 | 0.43 | 4.02 | 3.70 |
| 15 | 0.13 | 0.79 | 0.17 | 0.86 | 4.19 | 3.95 |
| 16 | 0.09 | 0.74 | 0.17 | 0.92 | 1.56 | 1.39 |
| 17 | 0.19 | 1.77 | 0.18 | 1.69 | 3.28 | 2.84 |
| 18 | 0.31 | 2.78 | 0.29 | 2.72 | 6.48 | 6.48 |
| 19 | 0.36 | 0.64 | 0.50 | 0.40 | 7.66 | 7.67 |
| 20 | 0.35 | 0.85 | 0.45 | 0.70 | 8.69 | 7.99 |
| 21 | 1.07 | 3.12 | 0.99 | 3.02 | 17.61 | 17.29 |
| 22 | 0.10 | 0.67 | 0.10 | 0.54 | 1.00 | 0.86 |

### Sentence 5: the two runs

Loading was `db.read(files, Model).save(table)` for each of the 8 tables, one after the other. In both runs
`save` of `lineitem` answered `UnknownOutcomeError` after 25.0 s.

- **First run.** The check went on to ask at once. Question 1 answered `NotFoundError: table not found`
  after 8.64 s, because the write had not committed. From the Parquet files the same question was right.
  Questions 2 to 22 were right, from the tables.
- **The correction.** A write of unknown outcome may still commit, and the
  [reference](../../../../../../orm/python/docs/reference.md#errors-and-uncertain-writes) says to
  reconcile it before going on. The check now looks until each table holds its rows, and asks from
  TypeScript too. No question changed.
- **Second run.** All eight tables held all their rows when the check looked, 3 s after the last `save`
  answered, which is about a minute after `lineitem`'s began. All 44 answers were right.

All three machines read from the bucket (question 6: 604, 615 and 618 MB). Questions 11 and 13 were read
almost only by the first machine. The first machine also did the loading (3.4 GB from the bucket, the
others 4 MB each) and reached its 4 GiB limit, which counts the page cache, with no kill; the others
reached 0.48 GiB.

## Findings

1. **A save that takes over 25 s answers "outcome unknown".** At scale 10, `save("lineitem")`, and in the
   first run also the saves of `nation` (25 rows) and `region` after it, answered
   `UnknownOutcomeError: logical request outcome unavailable` after exactly 25.0 s, although the
   connection had `timeout=1800`. All rows committed later. In the second run `nation` answered the same,
   and `region` saved in 3.8 s: a small write waits behind the large one. Expected: the count of rows
   that `save` returns. The limit is the server's (`server/src/cluster/receipt_observation.rs`,
   `OPERATION_TIMEOUT`). From the same code, a read over 25 s would end in "Read did not complete"; this
   was not observed (the slowest took 17.6 s).
2. **TypeScript refuses four questions that Python accepts.** Questions 6, 14, 17 and 19 total without a
   group. `tsc --strict` accepts them, and building the query throws `QueryError`: "“revenue” can be empty
   when there are no rows. Add .optional() or .fillNull(0)." Python accepts the same `select` without
   either. The Python reference asks for it only for "an answer in a model".
3. **A helper that returns a condition can't be typed.** Question 19 wants one. With the exported
   `Condition`, TypeScript has no `.or` (TS2339), and mypy and pyright reject `Condition | Condition`,
   although it runs.
4. **TypeScript's `alias()` is in no document.** Questions 7, 8 and 21 compare a table with itself. The
   Python reference shows `Model.alias()`; the TypeScript README and reference don't mention `alias`.
5. **Comparing with a total of the whole result is in no document.** Questions 11, 15 and 22 use
   `.over()` with nothing in it. Neither language's README or reference shows it.
6. **Averages and quotients of decimals come back rounded to 6 decimals**, which neither reference says.
   Within what the specification allows.
7. **Own tables were slower than the Parquet files they came from** at scale 1: 7.98 s against 6.52 s.

## Writing the 22 questions

All 22 Python queries built at the first try and pass mypy and pyright. TypeScript needed findings 2
and 3 worked around.

What took thought:

- **2, 17**: the correlated subquery becomes a total `over` the part, then a filter. This reads well.
- **11, 15, 22**: the scalar subquery becomes `.over()` with nothing in it (finding 5).
- **7, 8, 21**: a second name for a table (finding 4). In 21, `EXISTS` and `NOT EXISTS` become a `semi`
  and an `anti` join whose conditions aren't only equalities. It worked at once.
- **13**: `NOT LIKE '%special%requests%'` is `~matches("special.*requests")`.
- **3, 10**: Python allows no positional column after a keyword, so a total between plain columns in the
  answer means naming all of them, or a class for the answer.
- **Dates**: no month intervals, so ends of ranges are worked out by hand. Python's `timedelta` does the
  days; TypeScript writes dates as text.
- **11, 17, 20** in TypeScript: a decimal in arithmetic is text (`x.mul("0.2")`).

Against the implementers' versions (`orm/python/tests/plan_tpch.py`, `orm/typescript/tests/planTpch.ts`),
which declare an answer class for most steps, filter in one `where` after the joins and use shorter
column names:

- **3, 5, 10** read better in theirs: the answer's columns stand in order with their names.
- **11, 15, 17, 22** read better in these: `with_columns` does what theirs needs a second class for.
- The others have the same shape. One `where` after the joins reads more like SQL; a filter beside its
  table says sooner what each join takes.

## Readings

- **"No query fails."** The record's specification says "The 22 queries of TPC-H … in one query each", so
  sentence 5 is taken to be about those. Read as every call of the run, `save()` included, it failed
  (finding 1), and the record would be a FAIL.
- **"On the laptop."** Others were using it, so both engines were measured in one job on a runner. The
  margin of sentence 4 is 0.23 against 1.2.
- **"Reference answers."** At scale 1, the answers DuckDB's `tpch` extension ships (`tpch_answers()`). No
  set is shipped for scale 10, so DuckDB's own answers over the same files stand in, with question 11's
  fraction at 0.0001 / 10, as the specification says.

## Not observed

- Anything on the laptop itself.
- Times of the TypeScript ORM at scale 1 (its answers were observed).
- At scale 10 from Parquet files, any question but 1.
- A single run with every part in its final form: sentences 1 to 4 and the control come from the first run,
  sentence 5 from the second, with the same server binary.

## Attempts

A pilot at scale 0.1 ([51340592469](https://github.com/nabedra/database/actions/runs/51340592469)) held
sentences 1 to 4 and the control. Its three machines failed by a mistake of the check (it spoke plain HTTP
to the server from another network). The two runs above are the record's two attempts.

## Again

```sh
gh workflow run nabedra-build.yml --ref <branch> -f sha=<commit> -f request_id=<id> -f base=false -f checks=olap-012
```

Or on Linux with Docker, Node 22, Java 17 or 21 and Python 3.11:
`bash docs/testing/1.0.0/olap/helpers/OLAP-012/run.sh`.
