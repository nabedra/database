# OLAP-040: I add a machine with one command

**FAIL.** Sentence 3 is false with machines of 16 processors and 4 GiB: when 20 of them join 5, almost
every query fails. With machines of 2 processors, all seven sentences and the negative control held.

| | |
| --- | --- |
| Product | `f271af09` (end of PR #233), `nabedra-db 0.5.1 olap`, SHA-256 `0de145e2a10f029ae12224f7a4c466f46736399334157c30ec123f234e21d6a1` |
| Check | [`olap-040`](../../../../checks/olap-040.toml) at `d9a31a57`, [helpers](../../helpers/OLAP-040/) |
| Record run | [GitHub Actions 51287777079](https://github.com/nabedra/database/actions/runs/51287777079): 4-processor runner, Docker 28.0.4, each machine a container with 2 processors and 4 GiB (one with 1 and 5) holding the program and the Python package, a RustFS bucket. [Results](assets/OLAP-040/record-run.json) |
| 16-processor run | The same binary and check, `--only join,twenty --machine-cpus 0`, on a 16-processor laptop. [Results](assets/OLAP-040/twenty-16-processors.json) |

## What was observed

| Sentence | Result | Measured |
| --- | --- | --- |
| 1. One machine to 5, the two printed lines | Held | Typed as printed, each token from the machine that joined before. Joined in 1.15 to 1.20 s, part of a query done 1.73 to 1.87 s after the command, listed as working at 1.99 to 2.08 s. The machine limited to 1 processor and 5 GiB measured 1 thread and 3.75 GiB |
| 2. Refusals within 10 s, reason and what to do, nothing left | Held, with one weak message | Used, revoked, changed, cut and unknown tokens, an expired one (`--until`, and 15.5 minutes after it was made): 0.12 to 0.41 s. Seven wrong addresses: 0.16 to 3.21 s. No, wrong, read-only and other-prefix credentials: 0.17 to 0.23 s. Bucket unreachable or dropping packets: 9.17 s. Version 0.5.2: 0.47 s. Nothing new in the bucket, the list of machines, the files, processes or ports of the new machine |
| 3. 20 at once, one reusable token, no query fails | **Failed on 16 processors** | 2 processors: 20 joined in 3.0 s, all working at 7.8 s and did part of a query by 10.5 s; 30 queries, 0 failed, slowest 15.2 s. 16 processors: joined in 3.2 s, listed working at 8.0 s; **1,020 of 1,032 queries failed**, and 9 of the 20 read no data in 180 s |
| 4. A leaving machine finishes or hands over, no query fails | Held | A joined machine and the first one left in 4.1 s with 3 queries of their own running and 40 accepted requests. The other machines: 16 and 17 queries, 0 failed. The running queries and all 40 requests ended right. In this run the 40 had ended before the command. In a [local run of the same binary](assets/OLAP-040/leave-with-unfinished-requests.json) 11 and 28 had not, and all ended right |
| 5. A restart, back without a token | Held (see the reading below) | `serve` again after Ctrl-C, `kill -9`, a reboot, on the first machine and with a new IP address: did part of a query 1.4 to 15.0 s after `serve`. All five killed at once: listening after 10.8 s, first answer after 12.3 s, then 25 queries, 0 failed |
| 6. No token, key or bucket credential in logs, processes or packets | Held | 106 outputs of commands and servers, 447 processes (`cmdline` and `environ`), 2.27 GB captured between machines with 68,057 UDP datagrams. Nothing found. Values planted in a command line, an environment and a packet were found. 170,305 of 170,316 TCP directions with data were TLS, and the rest were the check's own traffic |
| 7. A removed machine is refused | Held | After `leave`, with its old key put back, after `leave --machine` while it was down, and with every other machine stopped: refused in 0.2 s. One taken out while frozen stopped by itself 53 s after waking |
| Negative control | Failed as it should | The build that does not check whom it talks to joined the impostor at the first machine's address (exit 0, 1.1 s). The real build refused it in 0.13 s |

## What failed

**Did:** 5 machines working, one reusable token, the two lines on 20 new machines at once, queries running.
Nothing limited processors, so each machine saw all 16 and had 4 GiB, the least the server's README asks.

**Happened:** the 20 joined and were listed as working, and queries answered
`coordinator control_memory_reserve_bytes must be at least 606076928 for the advertised worker capacity`.
6 queries in the 5 s before the joins all answered. In another run the queries still failed 4 minutes after the
load stopped.

**Expected:** queries keep answering, or the machine that would break them is not let in and says why. No
user sets this value: each machine measures it (`server/src/cluster/machine/measure.rs`), as a sixth of
its database memory, at most 2 GiB.

The numbers follow `server/src/node/queue_runtime.rs`: with 4 GiB machines the limit is 341 threads in
the database, so the 22nd machine of 16 passes it. By the same arithmetic, not observed, more memory stops
helping at 1,365 threads, which 22 machines of 64 processors pass. Whether taking machines out brings the
database back was not tried. A GitHub runner has 4 processors, so the record run cannot show this.

## A reading of sentence 5

The record says "A machine that restarts is back by itself without a token", and its specification
"Nobody writes a file, copies a certificate or restarts anything". The product installs no service:
`serve` is a foreground command.

- Reading A, used here: the program is started again and rejoins with no token and no other step.
  Starting programs at boot belongs to the system's supervisor.
- Reading B: the machine reboots and returns with no one acting. This fails, because the user has to
  write a service file, and no document says how.

A was chosen because a program that installs a service on `join` would take rights it does not need. The
owner should confirm it. The docs need the service part under either reading.

## By hand, as a first-time user

Containers, the documentation and `--help` only, with the check's binary. The
[raw output](assets/OLAP-040/by-hand.txt). Joining itself is short: `invite`, paste two lines, about 2 s.
These are the moments I did not know what to do, or a message misled me.

1. The README installs the published 0.5.1 and `nabedra` 0.5.0, which have no `invite` or `join`.
2. `init` prints two file names in JSON and no next step.
3. `serve` says `bound_url: http://127.0.0.1:8000`. I read that as "no other machine can reach me".
4. `invite` in another folder says to run `nabedra database invite` "on a machine of it", which I was
   doing. It does not say to go to the database's folder or pass `--config`.
5. The second printed line, `serve`, holds the terminal. Nothing says how to keep a machine running after
   closing SSH or after a reboot.
6. With an S3-compatible store and no `AWS_ENDPOINT_URL_S3` on the new machine, `join` said it "may not
   read" the bucket and to give it its own access. The access was fine. Denials also say "Storage is
   unavailable".
7. `serve` before `join` says to run it where the database was made or joined, or to run `init`. It does
   not mention `join`.
8. After `leave`, `machines` and `leave` say "This machine has not run yet. Start it first". It had run.
   `serve` then says it has no key, and `join` says the configuration "is already there".
9. Ctrl-C ends `serve` without a word. The others show that machine as `starts`, then `does not answer`.
   A killed machine still shows as `works` right after,
   and as `does not answer` half a minute later.
10. `leave --machine` for a dead machine says "Waiting until the machine has finished its work."
11. "The machine at X is not the one that made the token ... made by the machine at X": the same address
    twice and nothing to do. This is the weak message of sentence 2. With two different addresses it
    at least names the right one.
12. `serve --help` offers `--cluster-name` and an "OLTP only" option, and explains neither `--config`
    nor `--cold-start`.
13. A client on another host needs certificates, which "Get started" does not say.

## Seen on the way, outside the record

- A machine given 2 GiB, under the README's 4, starts and is listed, and every request fails after 25 s.
  It should refuse to start ([first run](https://github.com/nabedra/database/actions/runs/51269174496)).
- Two idle machines made about 54 bucket requests a second, 31 for `cluster/control.json` and 14 for
  `catalog.json`.
- Among 16-processor machines, a 2-processor one read no data for small queries, restarted or not.
- `join` accepts credentials that cannot list or delete, although its refusal asks for both.
- While correcting the check, with 96 data files and 7 query loops, queries passed 25 s and failed, and
  the database then answered `request replica capacity exhausted` for minutes. Not isolated.

## What `olap-machines` does not cover

The implementer's check does not read `/proc/*/environ`, and watches the network of the first machine only.
Its leave does not make sure the machine had work, and has no accepted requests and no queries through the
leaving machine. Its restarts have no Ctrl-C and no new IP address, and never stop all five at once. It has
one case of a machine without bucket access, with no unreachable bucket or dropped packets. Expiry uses
`--until`, never the 15 minutes. The other version and the unchecked build come from test hooks, and its
impostor is a changed token, not a second machine at the first one's address. It does crash pairs of
machines over and over, which this check does not.

## Not observed, and the next check

AWS S3 and IAM roles, separate hosts, `--address` behind NAT, UDP blocked while TCP is open, a reusable
token "only adds workers". The record run had 2 machines working when the 20 joined, the 16-processor run 5.
**Next:** sentence 3 on a 16-processor host after a fix.

## Attempts and corrections

One attempt: the record run and the 16-processor run.
[The first run](https://github.com/nabedra/database/actions/runs/51269174496) does not count: the check
gave machines 2 GiB and stopped before it observed anything. Local runs with the same binary then
corrected the check: a missing `kill` program, restarts judged before the database answered, a leaving
machine held to a quarter of a processor, a table of 96 files whose queries passed their 25 s before any
machine left. Machines now have 2 processors, which is why the 16-processor run is separate. The check now
also records the load in the 10 s before a machine leaves.

## Run it again

```sh
gh workflow run nabedra-build.yml --ref nabedra/check-joining -f sha=d9a31a572a14c19c8a5747722579ccc197dc2266 \
  -f request_id=olap040-again -f base=false -f checks=olap-040

# Sentence 3, on a host with 16 processors, with bin/nabedra-db from the run's evidence as $B:
python3 docs/testing/1.0.0/olap/helpers/OLAP-040/check.py --binary "$B" --other-version "$B" \
  --unchecking "$B" --out /tmp/olap-040 --only join,twenty --machine-cpus 0
```
