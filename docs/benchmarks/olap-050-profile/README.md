# OLAP request and bulk write profiles

The read profile reproduced the Nabedra 0.4.0 three-VM supplier benchmark after
restarting the same three guests with the same released server, two remote
workers, and the persisted benchmark store. Each guest had two vCPUs and 4 GiB
RAM. The release executable's SHA-256 was
`0922b88ffcb8cb12f2876f4b005327b46731309676be937dc060d95af55b20d3`.
Spark services were stopped during the profile. The coordinator cold-started a
fresh queue run while retaining the committed 100,000-row supplier tables.

## Synchronous reads

The Python 0.4.0 SDK used `/v1/operations`. The client and coordinator ran on
the same guest. Each sweep reused the original three populated tables, five
repetitions per operation, the original point-key seed, and the exact Python
oracles. Each read included the public SDK call and result materialization.
There was one outstanding request at a time.

| Read | Untraced median and range (ms) | Traced median and range (ms) | Median gap before final lookup (ms) |
| --- | ---: | ---: | ---: |
| Point | 554.56 (542.91–619.50) | 555.40 (547.36–581.60) | 208.26 |
| Filter and projection | 1,059.11 (1,018.67–1,127.45) | 1,075.35 (1,044.73–1,120.34) | 408.03 |
| Count | 1,034.79 (634.49–1,126.50) | 1,064.58 (653.49–1,113.47) | 408.55 |
| Grouped aggregation | 1,051.74 (1,021.12–1,111.34) | 1,058.47 (1,036.85–1,168.25) | 408.20 |

All 120 results matched their oracles. The packet probe retained timestamps,
directions and sizes only. It classified repeated worker exchanges by TCP
payload sizes and delimited requests with UDP markers. The gap measures the
last large reply packet of the penultimate classified lookup through the first
payload packet of the final classified lookup. It includes the coordinator's
poll timer and the work to initiate the next worker lookup. The final marker
was missing on one projection, so the gap analysis uses 59 requests. One point
trace had a classified final lookup about 230 ms before the SDK response, which
limits confidence in the packet signature on individual requests.

The released coordinator observes receipts using 25, 50, 100, 200 and 400 ms
waits. Fourteen of 15 points showed four or five lookup-shaped exchanges.
Forty-four of the 59 complete traces showed six exchanges, including every
grouped query. The final 200 or 400 ms wait can delay surfacing an already
completed request. The traffic timestamps do not expose when the worker
settled, so the gap cannot be treated as removable latency. Cumulative
observation waits overlap worker execution. Each lookup reloads authority and
requires three object GETs, so increasing poll frequency also increases store
traffic while requests are pending. [Supervised observation design](../../../plans/supervised-olap-observation.md)

[Untraced samples](read-timings.jsonl) · [Traced samples](traced-read-timings.jsonl) · [Anonymized relative traffic timings](receipt-timing.jsonl)

## Python bulk write preparation

Four alternating comparisons replayed the same 99,000 supplier rows in twenty
batches of up to 5,000 on one pinned WSL logical CPU using Python 3.14.4. The
timed interval began at public `Table.insert_many` and ended when its HTTP
request reached an in-memory opener. The opener provided a valid acknowledgement
and each batch's outgoing row list was compared to the input. All eight replays
produced the same serialized body digest after excluding request IDs.

| SDK | Median total preparation (ms) | Range across four sweeps (ms) |
| --- | ---: | ---: |
| Released Python 0.4.0 | 733.63 | 717.24–786.62 |
| Checked-schema reuse and batch encoder reuse | 411.30 | 405.60–427.17 |

The median improvement is 322.32 ms, or 43.9% of preparation. Preparation is
only one part of the original 77.49 s median load. This benchmark measures
validation and HTTP request creation using a synthetic acknowledgement.

[Raw preparation samples](write-preparation.jsonl)

## Public SDK bulk loads

The client used the same original Nabedra 0.4.0 supervisor and remote workers
for both SDK variants. The candidate uses the released wheel with its table
and validation modules replaced by the two changed source files. Each arm
created a fresh table, sent 99,000 suppliers in twenty sequential HTTPS
batches, then appended 1,000 suppliers in one batch. The durations sum the
public `insert_many` calls through acknowledgement. Table creation, row
slicing, count verification and final-key verification were outside timing.

The SDK order was base–candidate, candidate–base, and base–candidate. A
missing candidate metadata file stopped the first candidate before it sent
any writes. The restarted candidate completed that first pair after a pause.
The next two pairs ran consecutively without that setup interruption.

| Pair | Base initial (s) | Candidate initial (s) | Candidate minus base (s) | Base append (s) | Candidate append (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 78.921 | 72.531 | −6.390 | 1.210 | 1.201 |
| 2 | 75.383 | 76.177 | +0.794 | 1.210 | 1.211 |
| 3 | 73.732 | 73.221 | −0.512 | 1.238 | 1.206 |

All six loads and six appends acknowledged the expected rows and passed their
visible-count and final-key checks. The two uninterrupted pairs moved in
opposite directions. This run does not establish an end-to-end bulk-load
speedup attributable to the SDK change.

[Raw paired write samples](paired-writes.jsonl)
