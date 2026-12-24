# OLAP-007: Sums, counts and averages are exact or an error

**FAIL.** No total came out wrong or rounded. Sentence 2 is false in one place: on 2 or 3 machines,
`save()` of a total over a table of 68 MB answers `UnknownOutcomeError` after 25 s, so an overflow there
names no column. Totals that fit cannot be saved there either. Sentences 1, 3, 4 and the negative control
held.

| | |
| --- | --- |
| Product | `26c60f49` of `main`, `nabedra-db 0.5.1 olap` |
| Binaries (SHA-256) | release `64e60779bc9de3c5fc940020dcfbcf1836571118bee91508a56910be8ca66ed9`, with `test-hooks` `5493f013e93b21b0c45f63f595125c88af2e0728bb0021ad0aa1ef7f23cfd265`, negative control `0d14b995898cde2311315fbf79f8de7e10512fd3d4c6a0c58a43cb8add515e68`. Built with LTO off and 16 codegen units |
| Check | [`olap-007`](../../../../checks/olap-007.toml) at `e2bead74`, [helpers](../../helpers/OLAP-007/) |
| Record run | [GitHub Actions 51356077778](https://github.com/nabedra/database/actions/runs/51356077778), request `olap007-e2bead7-142754`, 4-processor Ubuntu 24.04 runner, 5,654 s. [Results](assets/OLAP-007/record-run.json), [log](assets/OLAP-007/record-run.log), [envelope](assets/OLAP-007/record-run-envelope.json) (`tree_clean` is false because the run writes its untracked `evidence/` folder) |
| Machines | 1, 2 and 3 machines of a database as processes on one computer, each with its own folder, key and port, over loopback, and a RustFS bucket in Docker. Not containers with their own limits |

## What was observed

The reference is Python's `int` and `Fraction`, and for the large tables whole numbers cut into pieces that
NumPy adds without loss. No other database takes part.

The data: 1,000 data sets (885,037 rows, the largest 19,614) of every integer size, decimals of up to 38
digits, `float` and `float32` with NaN, infinities, -0.0, subnormals and values that cancel, empty tables,
empty groups and groups of nulls only. Besides them, three tables of 10,000,000 rows. `sum`, `avg`,
`count`, `count()` of rows and `count_distinct`, with and without groups, and totals over windows.

| Sentence | Result | Measured |
| --- | --- | --- |
| 1. Integer and decimal results equal unlimited precision | Held | 334,560 results and 631,029 counts, none differs. Over nothing, `sum` and `avg` are empty and counts are 0, as [PLAN.md](../../../../../../orm/contract/olap/PLAN.md) says |
| 2. Every overflow is an error with the column's name | **Failed** | 4,355 overflows were errors naming the column. 27 ways to reach an overflow (collect, first, show, iteration, Arrow, sorted, filtered, arithmetic on totals, windows, union, join, paged, save) on 1, 2 and 3 machines: 79 of 81 right. The two others are `save()` on 2 and 3 machines. The same twice on the 10,000,000 rows, with the release build |
| 3. Float sums are the same bytes on 1, 2 and 3 workers, within 1 in 10^12 | Held | 444,608 values (floats and others) compared between 1, 2 and 3 machines, repeated runs and two layouts of the same rows: none differs. All 496,410 float results were the exact value rounded once, which is stronger than 1 in 10^12 |
| 4. Counts above 2^53 are right in both ORMs | Held | 112 comparisons, see below |
| Negative control | Failed as it should | 40 float data sets on 3 machines: 36 gave different bytes between six runs. 65 comparisons of sums and 65 of averages were off by more than 1 in 10^12 |

**The work was divided.** `explain` does not show this: its text has the same form on 1 and 3 machines
and names no machine. So the check gives the machines one forwarder to the bucket and records which of
them asked for which file. Of 1,391 tables, 609 had several files; 2 or more machines read 599 of those
with 2 machines and 605 with 3. The other 782 had one file, and their comparison between numbers of
machines says nothing about divided work. The three large tables were read by every machine (for example
`large_numbers`: 146, 150 and 112 files on 3).

**How the files and the order of loading vary.** Each float data set is in two tables, under other ids, in
other batches and with rows of another width. Of the 10,000,000 floats, one table was loaded from 8 files at
once and the other from 37 files one by one in another order. Machines were restarted between rounds.

**(4).** No table that fits has 2^53 rows. Two things stand in for it, in Python and TypeScript:

- Sums of large counts, computed by the real server: 2^53+1, 2^53+3, 2^60+1, 2^63-1 and -(2^53+1) reached
  `collect`, iteration, `first`, a running window, Arrow and `show` with every digit. This shows that whole
  numbers above 2^53 travel from the engine to the program.
- 100 real answers to counts, with the number replaced on the way by a proxy: `count()`, rows of counts,
  iteration, `first`, windows, groups, `show`, `save`, `load` and `export`. This shows what the ORMs do with
  such a count. It says nothing about the server's counting. Counts in Arrow answers were not replaced.

**Negative control.** A temporary copy of the source, changed by
[`control.py`](../../helpers/OLAP-007/control.py): partial sums of other machines are added in the order
they arrive, and two partial sums of floats are added as floats. The branch was not changed.

## What failed

**Did:** two machines, a table of 300,000 rows (68 MB by `explain`, one Parquet file loaded), then
[`save_on_two_machines.py`](assets/OLAP-007/save_on_two_machines.py):

```python
t.select(total=M.over.sum()).collect()      # LimitExceededError: column "total": the result of sum does not fit its type
t.select(total=M.over.sum()).save('out')    # after 25 s: UnknownOutcomeError: logical request outcome unavailable
t.select(total=M.fits.sum()).save('out2')   # the same, although the total is 300,000
```

**Expected:** the first `save` gives the error that `collect` gives. The exact total is
9,223,372,036,855,075,806 (2^63-1 plus 299,999 ones), which `int` cannot hold. The second saves one row.

**Happened:** [output](assets/OLAP-007/save_on_two_machines.txt). On 1 machine all three are right. On 2
machines a table of 200,000 rows (46 MB) is right too. No table was made by a failed `save`. A `save` of
ten rows of a large table worked. The server divides a query between machines from 48 MiB, which
fits where it starts to fail; that this is the cause was not shown.

## Seen only with the test hook

The small data sets and the 27 ways use the `test-hooks` build with `NABEDRA_TEST_OLAP_PIECE_BYTES=1`, which makes every
table of 2 files or more worth dividing. With it, on the laptop, a total with 60,000 groups (120,000 rows,
many small files) took 16 to 25 s on 2 and 3 machines and 0.3 to 1.6 s on 1, whether it fit or not, and in
trial runs some ended at 25 s in `StorageError: read result unavailable` in place of the overflow error. In
the record run all of these passed. It was not seen with the release build and is not part of the verdict.

## Corrections of the check

Before the record run, trials on the laptop showed mistakes of the check, which were corrected: it looked
for the column in single quotes and the message has double quotes; the TypeScript program lacked
`.optional()`; a `load` of a folder lacked `format`; running and sliding sums over the large tables did
overflow on the way, which the server rightly refused; a "total of a product" overflowed the product and not
the total. The `save` of large totals was added after the trials showed that `save` fails. A first run on
GitHub (51338058019) only built the servers. The record used one of its two attempts, the record run; the
failure was then looked at on the laptop with the same release binary.

## Not observed

- A count above 2^53 made by the server's own counting.
- Machines on separate computers or containers, and a real object store.
- A machine lost while a total is computed, and totals short of memory beyond what the large tables need.
- `UnknownOutcomeError` from `save` of anything but totals of large tables.

## What the implementers' comparison does not cover

[`columnar_operators.py`](../../../../../../scripts/testing/columnar_operators.py) compares the engine
alone: no server, no second machine, no ORM and no count above 2^53. Its integer overflow is one `int64`
column, its decimals stay far below 38 digits, so no decimal overflows, and a decimal average of 10^28 or
more units of its last place is compared with itself (`if whole < 10**28 else got`).

## Run it again

```bash
bash docs/testing/1.0.0/olap/helpers/OLAP-007/run.sh        # builds three servers; output in evidence/olap-007
gh workflow run nabedra-build.yml --ref <branch> -f sha=<sha> -f request_id=<id> -f base=false -f checks=olap-007
```
