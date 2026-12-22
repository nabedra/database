# Events records for 1.0

The event log, `nabedra-events`. The references are Kafka and Redpanda.

20 records: [log](rubrics/log.csv), [delivery](rubrics/delivery.csv), [cluster](rubrics/cluster.csv), [integration](rubrics/integration.csv), [operations](rubrics/operations.csv), [performance](rubrics/performance.csv). No check has run on any of them. The note says what is known today and which older guarantee the record covers.

| ID | Name | Kind | Status | Note |
| --- | --- | --- | --- | --- |
| EVT-001 | An acknowledged event is never lost | invariant | PENDING | Not checked on this version. The fixes for new folders and empty disks wait in an open pull request. Covers EVT-G01. |
| EVT-002 | Events of one key stay in order | invariant | PENDING | Not checked on this version. Covers EVT-G02. |
| EVT-003 | Publishing again doesn't make a second event | invariant | PENDING | Not checked on this version. Covers EVT-G03. |
| EVT-004 | A batch is published whole or not at all | invariant | PENDING | Not checked on this version. Covers EVT-G04. |
| EVT-005 | Every event is delivered until I confirm it | invariant | PENDING | Not checked on this version. A liveness model has no finished run (`2026-11-27-design-events-delivery-liveness-budget`). Covers EVT-G05. |
| EVT-006 | Consumers share the work and replace each other | liveness | PENDING | Not checked on this version. |
| EVT-007 | A slow consumer harms nobody | invariant | PENDING | Setting events aside is not built. Not checked on this version. |
| EVT-008 | I can read old events again | use-case | PENDING | Partly built: a new subscription starts at the oldest or the newest event. |
| EVT-009 | Events are kept as long as I said | invariant | PENDING | Open bug: a clock jump deletes events early (`2026-11-26-design-events-clock-jump-early-retention`). Covers EVT-G08. |
| EVT-010 | A minority neither accepts nor delivers | invariant | PENDING | Not checked on this version. Covers EVT-G06. |
| EVT-011 | A broker that lost its disk is not trusted as before | invariant | PENDING | Open bug (`2026-11-26-design-events-empty-volume-metadata-voter`). Covers EVT-G14. |
| EVT-012 | I can add brokers and partitions while it runs | liveness | PENDING | Not checked on this version. Covers EVT-G09. |
| EVT-013 | Brokers are restarted and updated one at a time | liveness | PENDING | Not checked on this version. Updates start to apply when 1.0 is published. Covers EVT-G11. |
| EVT-014 | Each event becomes exactly one row | invariant | PENDING | Not checked on this version. Covers EVT-G10. |
| EVT-015 | Every change of a table can become an event | invariant | PENDING | Not built. |
| EVT-016 | Topics can be backed up and brought back | use-case | PENDING | Not checked on this version. Covers EVT-G12. |
| EVT-017 | Who may publish and read is decided for each topic | invariant | PENDING | Not checked on this version. |
| EVT-018 | Too much is refused with the reason | invariant | PENDING | Not checked on this version. Covers EVT-G07. |
| EVT-019 | Publishing is about as quick as in Redpanda | use-case | PENDING | No comparison has run. Covers EVT-G13. |
| EVT-020 | An event reaches its consumer in milliseconds | use-case | PENDING | No check has run. Covers EVT-G13. |
