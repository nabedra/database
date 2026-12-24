# OLAP-016: I can write the result of a query to a table

**FAIL.** With 10,000,000 rows read, 15 of the 20 jobs never finish: every one that groups, every merge and one
replace of a filtered result. The program is told that nobody knows what happened, and the table never changes. A
save that has to fail can be answered as done with 0 rows. An index page of a failed job is not removed.

| | |
| --- | --- |
| Product | `26c60f49` (main), `nabedra-db 0.5.1 olap`, SHA-256 `64e60779bc9de3c5fc940020dcfbcf1836571118bee91508a56910be8ca66ed9` |
| Negative control | The same source changed by [`control.py`](../../helpers/OLAP-016/control.py), SHA-256 `f1f6d47ff084df839ea8548d2a54abdd64ac8b1ca0bb40301f302c9e23e8ac95` |
| Check | [`olap-016`](../../../../checks/olap-016.toml), [helpers](../../helpers/OLAP-016/) |
| Record run | [GitHub Actions 51461990320](https://github.com/nabedra/database/actions/runs/51461990320) at `1b8759fb`. [Results](assets/OLAP-016/record-run.json) |
| Cases it had no time for | [GitHub Actions 51511597354](https://github.com/nabedra/database/actions/runs/51511597354) at `2cbf2b6f` with `--only plain,again,together,client` on the 5 jobs that finish. [Results](assets/OLAP-016/rest-run.json) |
| Machines | A 4-processor runner. Three machines of one database, each a container with 2 processors and 4 GiB, a RustFS bucket, programs in Python and TypeScript |

The source has 10,000,000 rows. A job writes 10,000,000 (row by row), 1,000,000 (`where`), or 100,000, 1,000 or 1
(grouped), in `create`, `replace`, `append` and `merge`: 20 jobs, half through each ORM. The table is compared
with what PySpark 4.3.0 writes for the same job, by an export and `EXCEPT ALL` both ways in DuckDB.

## What was observed

| Sentence | Result | Measured |
| --- | --- | --- |
| 1. The table equals PySpark's | **Failed** | Without a kill: 5 of 20 equal (`create` of 1,000,000 and 10,000,000, `replace` of 10,000,000, `append` of 1,000,000 and 10,000,000), done in 1.6 to 5.5 s. 15 never finished. With a kill: 13 of 20 runs made; the 5 jobs that finish equalled PySpark after the repeat, the 8 others did not finish. 7 runs were not made, all of jobs that had not finished without a kill |
| 2. Readers see the old table or the new one | Held | 69 saves and failures watched by one reader on each machine: 135,487 reads of the old table, 1,215 of the new one, 0 mixtures, 0 old after new. No `merge` ever finished, so its new table was never read |
| 3. A repeated job with the same ID changes nothing | Held where a job finishes. Not observed for `merge` | Repeats after success (other language), after a kill, after somebody else changed the table, after all servers were killed: nothing changed. The program killed and the job repeated by the other ORM: 5 of 5 once. Two programs at the same moment: 12 of 12 once, but see below |
| 4. A failed job leaves no visible rows, files gone within 24 h | **Failed** | 12 failing jobs and 3 jobs whose servers were all killed among the writes: table as before. 805 data files of failed jobs removed 60.5 min after the clock moved; 812 unnamed data files, none left; 42 tables read as before afterwards. **One index page (1,352 bytes) stayed** |
| 5. The client receives less than 100 KB | Held | A counting proxy in front of every program that saved: 248 programs, at most 1,335 bytes |
| Negative control | Failed as it should | The build that writes before it has finished its checks: an `append` that failed left the table with 1,075,000 rows instead of 200,000, a `create` left 875,000 rows, and readers saw both (9 and 8 reads of a mixture). Its `replace` of a keyed table left the table as before: the change does not reach that path |

The clock: the product removes a file once it is 18 hours old by the bucket's dates and still unnamed an hour
later. A proxy took 19 hours off the dates in the bucket's list of versions, every server was restarted, and the
hour was waited for in full. By the code, not observed: a look every 2 hours makes the worst case 21 hours, and
what a look found is kept in memory, so servers that restart more than once an hour would remove nothing.

The kills of the 20 runs came at a random moment. In none of the 5 jobs that finish did a kill stop a job before
its commit. The 3 forced cuts do: the bucket is slow to answer a write of the job, and every server is killed
then. A `merge` could not be cut, because it had written no file after 200 s.

## What failed

### 1. A save that groups, or merges, does not finish

**Did:** `query.save(table, mode, job=id)` of a grouped result over the 10,000,000 rows, for example one row of
totals into a new table. Also every `merge`, and a `replace` of 1,000,000 filtered rows, both into a table with a key.

**Happened:** `UnknownOutcomeError: logical request outcome unavailable` after 25 s, on every repeat too. The
table never changes. **The same query read by the program answers in 1.0 to 1.2 s** (the 8 jobs of 1 and 1,000
rows). With one job alone on freshly started servers and nothing repeated for 10 minutes, the rows never came and
the servers were at 1 to 9% of a processor ([diagnosis](assets/OLAP-016/diagnosis-alone.json),
[run](https://github.com/nabedra/database/actions/runs/51447754684): 5 such jobs never, 2 row-by-row ones in 1.4
and 3.9 s). The failing jobs of sentence 4 that append at this size are also answered this way, so the program
never learns why they failed.

**Expected:** the rows are in the table after about the time the query takes.

Not found at 100,000 rows, nor in a trial with 1,000,000 rows in 140 files on a laptop.

### 2. A save that has to fail is answered "done, 0 rows"

**Did:** `append` into a keyed table a result in which one key is there already, with `job=`, while one program
asks the table for `count()`. 100,000 rows. `python done_with_no_rows.py` in the helpers does this.

**Happened:** some answers are success with 0 rows, on the first send or on the repeat, and the job is recorded as
done. In three runs of five trials each: 4, 3 and 2 trials with such an answer; 0 of 5 each time with nobody else
using the table. `load()` of a file with one clashing key does the same (`Loaded(files=1, rows=0)`), and the file
then counts as loaded, so its rows are not added by loading it again
([one run](assets/OLAP-016/done-with-no-rows.txt)). With one program writing other rows: 3 of 5 in the first run,
none in the other two.

**Expected:** `ConflictError` every time, and nothing recorded. A program that believes the 0 loses the rows.

At 10,000,000 rows this job was answered `UnknownOutcomeError` (finding 1), so it was not seen there.

### 3. Two programs send the same `create` job at once: one is told it failed

**Did:** a Python and a TypeScript program send the same job ID at the same moment, mode `create`.

**Happened:** one gets the rows, the other `ConflictError: table name already exists`, in 4 of 4 trials with
1,000,000 and 10,000,000 rows. The job happens once. In `replace` and `append` both are told that it was done.

**Expected:** both are told what the job did.

### 4. A repeat of a job that still runs does the work again

**Did:** the bucket held the answer to the write of the data file; the same job was sent three times, 27 s apart
(100,000 rows, laptop, `create` and `append`).

**Happened:** the first program got `UnknownOutcomeError` after 25 s, the two others
`StorageError: read result unavailable`. Three data files were written, and one commit was made.

**Expected:** a program waits for its save as long as it takes, or a repeat joins the job that runs.

### 5. An index page of a failed job is never removed

**Did:** all servers killed while an `append` wrote its files, then the clean-up as above.

**Happened:** its data files went. A page under `tables/<id>/index/` stayed: the clean-up only looks at data
files (`server/src/storage/unused.rs`).

**Expected:** "its files are removed within 24 hours".

## A reading of sentence 4

The record says "A failed job leaves no visible rows and its files are removed within 24 hours."

- Reading A, used here: everything the job wrote for the table, index pages too.
- Reading B: its data files. This part of sentence 4 then holds.

A was chosen: the words say "its files", pages that nobody names add up for as long as the database lives, and
they hold key bounds of the user's rows after the job that wrote them is gone.

## What was not observed

- `merge` never finished, so its result, repeats and readers of its new table were not observed, nor a `merge` cut
  among its writes.
- 7 of the 20 kill runs: the time of the run went to jobs that do not finish.
- A day that passes for the servers themselves: only the dates of the files were moved.
- Machines that are not containers on one runner, and a bucket in AWS.

## How the check was run

The first full run ([51373351208](https://github.com/nabedra/database/actions/runs/51373351208), `7df5d5f4`) was
cut off at its time limit and does not count: it stopped its first phase at the first table that did not exist and
repeated running jobs every 20 s. The check was corrected (it waits for the rows before it repeats, a job that
does not finish costs minutes, the kill runs of jobs that finish come first), a run of single jobs showed that the
hang is the product's, and the record run was made once. It left no time for the cases with two programs and a
killed program, which were then run once for the 5 jobs that finish.

The implementer's check (`scripts/testing/olap_files.py`) kills one server after each write to the bucket, with
20,000 rows and DuckDB. It has one machine, no job of this size, no reader during a save, no program that sends the
same job at the same time, and no PySpark, client traffic or negative control.

## Seen on the way, outside the record

While a save waited for the bucket to answer one read of its source, `count()` of another table and `tables()`
failed on all three machines with `StorageError` after 25 s, for as long as the read was held; without the hold
they took 0.1 to 0.2 s (three trials, 100,000 rows). The hung jobs of finding 1 did not do this: readers were
answered during them. Not looked into.

## Run it again

```sh
python3 scripts/testing/run_check.py olap-016     # build, reference, all cases: about 5 hours, Linux with Docker
```

On GitHub Actions: `nabedra-build.yml` with `checks=olap-016`.
