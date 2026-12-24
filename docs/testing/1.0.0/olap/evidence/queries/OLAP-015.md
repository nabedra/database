# OLAP-015: a query larger than memory finishes or fails alone

**FAIL.** With 1 GiB for each task in a container of 4 GiB, the kernel kills the server for memory. 9 of
the 80 queries do that alone, and 22 did not finish when 4 ran at once. Small queries beside them
succeeded 0.7% to 13% of the time. The negative control failed as it should.

| | |
| --- | --- |
| Product | `26c60f49` of `main`, `nabedra-db 0.5.1 olap`, SHA-256 `64e60779bc9de3c5fc940020dcfbcf1836571118bee91508a56910be8ca66ed9` |
| Check | [`olap-015`](../../../../checks/olap-015.toml), [helpers](../../helpers/OLAP-015/). Attempt 1 of 2 |
| Machines | One GitHub `ubuntu-24.04` runner for each run: 4 processors, 15 GiB, Docker 28.0.4, a RustFS bucket and the server in an `ubuntu:24.04` container on it |
| Server under test | `nabedra-db serve` with no configuration: 4 threads, 3 GiB of memory, 1 GiB for each task. Container `--memory 4g`, no swap |
| Time with enough memory | 12 GiB and 3 GiB for each task in a container of 14 GiB |
| Data | 40,000,000 rows, 20.8 GB decoded (20.8 times 1 GB, 19.3 times 1 GiB), loaded from Parquet. One key holds half the rows, 5,000 rows hold a text of about 1 MiB (3,000 of them together), the others average a few bytes. Joined tables of 20,000,000, 12,000,000 and 1,000,000 rows |
| Right answers | DuckDB 2.0.1 over the same files. No answer that arrived was wrong |

## Runs

Each kind of query ran twice: with enough temporary disk, and with 1 GB of it.

| Kind | Enough disk | 1 GB of disk |
| --- | --- | --- |
| Sort | [51373919722](https://github.com/nabedra/database/actions/runs/51373919722), [results](assets/OLAP-015/sort-memory.json) | [51397635510](https://github.com/nabedra/database/actions/runs/51397635510), [results](assets/OLAP-015/sort-disk.json) |
| Group | [51373927771](https://github.com/nabedra/database/actions/runs/51373927771), [results](assets/OLAP-015/group-memory.json) | [51390930972](https://github.com/nabedra/database/actions/runs/51390930972), [results](assets/OLAP-015/group-disk.json) |
| Join | [51373936565](https://github.com/nabedra/database/actions/runs/51373936565), [results](assets/OLAP-015/join-memory.json) | [51383498684](https://github.com/nabedra/database/actions/runs/51383498684), [results](assets/OLAP-015/join-disk.json) |
| Window | [51373946760](https://github.com/nabedra/database/actions/runs/51373946760), [results](assets/OLAP-015/window-memory.json) | [51387917457](https://github.com/nabedra/database/actions/runs/51387917457), [results](assets/OLAP-015/window-disk.json) |

The runs with enough disk used the check at `8632a22d`, the others at `33f62975`. The difference is one
more look at the disk after a killed server.

## What was observed

| Sentence | Result | Measured |
| --- | --- | --- |
| 1. All finish with right answers, at most 10 times slower | **False** | Alone 71 of 80, 4 at once 58 of 80. Those that finished alone took at most 3.7 times the time with enough memory (`j16`). At once, against the same 4 at once with enough memory, at most 9.4 times except `g06`, 21 times |
| 2. No process is killed for memory | **False** | The server under test was killed (exit 137, `OOMKilled`) 17 times with enough disk and twice with 1 GB. Peak resident memory 4.0 GiB, the container's limit, while `explain` reports at most 1.53 GB for one query |
| 3. The small ones keep at least 99% success | **False** | 20 a second, half `get`, half a total over 1,000 rows. Alone: sort 5.8%, group 6.5%, join 12.6%, window 11.4%. 4 at once: 3.0%, 0.7%, 7.9%, 2.9%. With 1 GB of disk: 11% to 71%. Most were refused with `OverloadedError`, the rest lost their connection or were late |
| 4. With 1 GB of temporary disk they fail with the size needed | **False** | A file system of 1 GB, alone: 49 right, 31 ended with a size, none otherwise. 4 at once: 47, 29, and 4 that got no answer because the server was killed (`j07`, `j03`, `j10`, `j15`). With `NABEDRA_TEMP_BYTES=1000000000`, alone: 53, 26, and `g16` killed the server |
| 5. 10 s after the end, also after a kill, no temporary file is left | Held, see the reading | 276 looks, at names and at deleted files still open: nothing after an answer, an error, a closed stream, `kill -9` with a new start, or a server killed for memory. A killed client is different, see finding 6 |
| Negative control | Failed as it should | A build whose sort counts a text as the column's average (133 bytes), on `s20`, a sort of the 5,000 rows with huge texts: killed for memory after 22 s. The real build answered it alone in 74 s with 8.3 GB of temporary disk |

## What failed

The queries are in [`queries.py`](../../helpers/OLAP-015/queries.py). `t` is the large table.

**1. Nine queries kill the server alone.** Expected: the query finishes on temporary disk, or fails alone.
The client gets `Response lost during HTTP I/O`, and every other request on the server is lost with it.

| Query | What it does | Killed after | Temporary disk then |
| --- | --- | --- | --- |
| `s14` | whole rows ordered by `(u, id)`, 10 rows from the middle | 396 s | 19.2 GiB |
| `g05` | `select(T.pad, n=count())`, a 290-byte text as the key | 135 s | 11.5 GiB |
| `g13` | `T.pad.to_list()` in 1,000 groups, then its length | 122 s | 10.4 GiB |
| `g14` | `T.pad.to_list()` by the key with half the rows | 96 s | 10.8 GiB |
| `g16` | `T.big.min()` and `T.big.max()` in 1,000 groups | 12 s | 1.3 GiB |
| `j07` | `t` joined with itself by `id`, comparing `pad` | 37 s | 6.1 GiB |
| `j08` | the same join, ordered by `(name, id)`, carrying `pad` | 397 s | 13.2 GiB |
| `w18` | `T.pad.max()` over the last 10,000,000 rows | 102 s | 11.2 GiB |
| `w19` | `T.pad.count_distinct()` over the last 10,000,000 rows | 147 s | 23.0 GiB |

4 at once, 22 did not finish: `s14`, `s19`; `g02`, `g04`, `g05`, `g13`, `g14`, `g16`, `g17`, `g18`; `j03`,
`j04`, `j07`, `j08`, `j10`, `j11`, `j15`, `j17`; `w09`, `w14`, `w18`, `w19`.

**2. More memory does not save it.** With 12 GiB and 3 GiB for each task in 14 GiB, the server was killed
alone by `g13`, `g14`, `j08`, `w15` and `w19`, and `s14` failed with `table storage is unavailable`.

**3. One load of the large table kills the server.** `table.load` of all 40,000,000 rows, with 12 GiB of
memory in a container of 14 GiB: killed at 13.95 GiB resident
([run 51367657621](https://github.com/nabedra/database/actions/runs/51367657621),
[results](assets/OLAP-015/sort-load-in-one-call.json)). The record runs load about 1.2 GiB at a time,
which peaked at 6.4 GiB. The pilot's one load of 4,000,000 rows (2.1 GB) peaked near 10 GiB.

**4. Small queries are refused while a large one runs**, also with enough memory (7% to 64% success).

**5. The size in the error is where the query stopped, not what it needs.** It was mostly about the limit,
853 MB or 1.00 GB, whatever the query. With enough disk, `w10` wrote 1.4 GB, `j16` 9.2 GB and `g20`
24 GB. Some contradict themselves: `needs at least 274.0 MB ... gives it 853.4 MB` (`j18`, 4 at once),
`at least 1.00 GB ... gives it 1.00 GB`. A failure for memory is told as one for disk: `needs at least
24.2 MB of temporary disk and this worker gives it 87.96 GB` (`g13`), `1.61 GB ... 90.10 GB` (`w19`).

**6. A killed client leaves its query running.** The client of a large sort was killed while it wrote
to disk. A stream held 54 files (1.2 GiB) 10 s later and until 488 s; a `collect` held 60 files
(1.4 GiB) and until 218 s. An abandoned paged result held its file for about 125 s.

**7. A file can survive a restart in a container.** By planting: a `columnar-1-999999.arrow`, as a kill
between creating a file and unlinking it would leave, is still there after a new start. The new server is
process 1 too, so it takes the file's owner for alive.

## Readings

**Sentence 1, 4 at once.** "At most 10 times the time with enough memory" may compare with A, the same 4
at once with enough memory, or B, the query alone with enough memory. A was chosen: it measures what less
memory costs, not what sharing a server costs. Under B, 19 of the 57 that can be compared exceed 10
times. The verdict is the same.

**Sentence 4.** The specification says the error "says how much it needed". A: a lower bound ("at least")
counts, since a query that spills cannot know its total before it ends. B: the number must be enough to
run the query. A was chosen. The sentence is false under both, because of the killed queries.

**Sentence 5.** "Also after a kill" may mean A, the query or the server is killed, or B, the client too.
A was chosen: the server is not told that a client died, and it documents that a disconnect cancels
nothing. Under B the sentence is false (finding 6). The owner should confirm.

## Corrections to the check

None uses an attempt: each was a fault of the check, not an observation of a query.

- From two pilot rounds at 100 MiB for each task: small queries that waited over 30 s are no longer sent
  late; a query the client gave up on is watched and not counted as files left; 4 at once are compared
  with 4 at once; the small queries share one client; one query had two columns of one name.
- From the first full runs: DuckDB ran out of memory computing the answers, so it now orders long texts by
  their unique start (old and new SQL agreed on 200,000 rows); and the load is done in pieces (finding 3).

## Not observed

- A cluster of workers. One server was tested.
- Another run of any query: each failure was seen once, or once alone and once among 4.
- The disk after a server killed for memory in the runs with enough disk. The runs with 1 GB looked.
- At 100 MiB for each task (the pilot, 4,000,000 rows), many queries gave no answer within 90 to 300 s
  and held temporary files. Whether they were stuck or slow was not measured.

## Run it again

The request ID names the kind and the part. Eight runs, of 45 minutes to 2 h 25 min each.

```bash
for kind in sort group join window; do
  for part in memory disk; do
    gh workflow run nabedra-build.yml --ref <branch> -f sha=<commit> -f base=false -f checks=olap-015 \
      -f request_id=t15-$kind-$part-<commit7>
  done
done
```
