# Architecture

One program, `nabedra-db`. When it is built it gets one of three engines. The event log is a second program, `nabedra-events`.

```text
             my app: Python or TypeScript ORM            my Redis client
                 │ HTTPS                                     │ TLS, RESP2
     ┌───────────┴───────────┐                               │
     ▼                       ▼                               ▼
┌─ OLTP ──────────┐   ┌─ OLAP ───────────────┐      ┌─ Cache ─────────┐
│ small reads and │   │ large questions      │      │ keys in memory  │
│ writes          │   │ API ──► workers      │      │ primary+replica │
│ 1 or 3 copies   │   └──────────┬───────────┘      └─────────────────┘
│ on local disks  │              │ Parquet files
└─────────────────┘              ▼
                              my bucket ◄── rows ── nabedra-events
                                                    3 copies on local disks
```

One machine is enough to start with any engine. The engines are separate databases. A table lives in one of them.

## Which one do I use

| I have | Engine |
| --- | --- |
| Users, orders, payments: many small reads and writes | OLTP |
| Millions of rows to filter, join and total, dashboards, training data | OLAP |
| Values I can lose and need in under a millisecond | Cache |
| Things that happened, for other programs to react to | Events |

## What happens when I write a row in OLTP

1. The ORM gives the write an ID and sends it to any machine.
2. The machine that leads that part of the table puts it in order after the writes before it.
3. Two of three machines sync it to their disks. From here it can't be lost, and I get my answer.
4. If my answer gets lost, I ask again with the same ID and get the same answer.

With one machine, step 3 is one sync on that machine.

## What happens when I ask OLAP a question

1. An API process picks the newest version of the table. The whole question sees that version.
2. It divides the files among the workers, leaving out those that can't have matching rows.
3. Each worker reads its files from its cache or the bucket and does its part.
4. One of them puts the parts together and I get the answer.

A load works the other way round. The files are written first. Then one small file changes and all the rows appear at once.

## Who decides what

| Question | Who answers |
| --- | --- |
| Is this OLTP write or event saved? | Two of the three machines that hold that part |
| Which version of an OLAP table is the current one? | One file in the bucket, changed only if nobody changed it before |
| Which machine may write a cache key? | The control machines. They lend each group of keys for 3 s at a time |
| Is there room for this request? | The scheduler, before it starts |
| Is another worker needed? | The scheduler asks. My provider or script starts it |

## What breaks, and what keeps working

What 1.0 promises. [Journeys](JOURNEYS.md) says what doesn't hold yet.

| I lose | Still works | Stops |
| --- | --- | --- |
| One of three OLTP or Events machines | Everything | Requests to the parts it led, for up to 10 s |
| Two of three | Nothing that needs a current answer | Reads and writes, until a second one is back |
| The only OLTP machine | Nothing | Everything, until it is back. Its data is on its disk |
| An OLAP worker | Every question, some slower | Nothing |
| Every OLAP machine | My data, in the bucket | Questions, until new machines start |
| The bucket | OLTP, Cache and Events | OLAP, and new backups |
| A cache primary | All keys that have a replica | Its keys, for up to 10 s. Writes of the last second may be gone |

## Rules that never bend

- An acknowledged write is on disk or in the bucket. The cache is the exception, and says so.
- "Not applied" is only said when it is certain. Otherwise the answer is "unknown", and I can ask again.
- A question sees one moment of the data.
- Damaged data is an error, never an answer.
- When it can't be sure that it is current, it refuses instead of guessing.

Details for agents are in the [server reference](../../server/docs/reference.md), the [plans](../../plans/) and the [testing records](../testing/1.0.0/README.md).
