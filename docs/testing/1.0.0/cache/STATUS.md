# Cache records for 1.0

The engine for values in memory. The reference is Valkey 8.1.

16 records: [commands](rubrics/commands.csv), [memory](rubrics/memory.csv), [cluster](rubrics/cluster.csv), [security](rubrics/security.csv), [performance](rubrics/performance.csv). No check has run on any of them. The note says what is known today and which older guarantee the record covers.

| ID | Name | Kind | Status | Note |
| --- | --- | --- | --- | --- |
| CACHE-001 | Supported commands behave as in Valkey | invariant | PENDING | Component comparison passed on an older build. Covers CACHE-G01. |
| CACHE-002 | A key ends when I said, not before or long after | invariant | PENDING | Not checked on this version. Covers CACHE-G02. |
| CACHE-003 | Counters and locks work with many clients | invariant | PENDING | Not checked on this version. |
| CACHE-004 | My Redis client and both ORMs work unchanged | use-case | PENDING | Seen with one client of each language on an older build. Covers CACHE-G12. |
| CACHE-005 | It never uses more memory than I gave it | invariant | PENDING | Not checked on this version. Covers CACHE-G03 and CACHE-G04. |
| CACHE-006 | A slow client harms only itself | invariant | PENDING | Not checked on this version. |
| CACHE-007 | A client always finds the right machine | invariant | PENDING | Not checked on this version. Covers CACHE-G08. |
| CACHE-008 | A failover loses at most the last second | invariant | PENDING | Open bug: retiring a primary that is still running loses its last writes (`2026-11-24-cache-retired-live-source-lost-writes`). Covers CACHE-G05. |
| CACHE-009 | Two machines never accept writes for the same key | invariant | PENDING | Not checked on this version. Covers CACHE-G06 and CACHE-G11. |
| CACHE-010 | Every key always has exactly one home | invariant | PENDING | Not checked on this version. Covers CACHE-G07. |
| CACHE-011 | I can add and remove machines under load | use-case | PENDING | Seen in local containers with a few keys, after one failed first try. Covers part of CACHE-G11. |
| CACHE-012 | Losing a machine or a zone is over in seconds | liveness | PENDING | Seen once in local containers: 5.7 s. Getting all replicas back needed a second try. |
| CACHE-013 | After a full stop it starts empty, never old | invariant | PENDING | Not checked on this version. Covers CACHE-G09. |
| CACHE-014 | Each user sees only its keys and commands | invariant | PENDING | Component comparison passed on an older build for part of this. |
| CACHE-015 | It is as quick as Valkey | use-case | PENDING | Close to Valkey in local pairs on an older build, with wide variation at p99. Covers CACHE-G10. |
| CACHE-016 | Twice the machines do almost twice the work | use-case | PENDING | No check has run at this scale. Covers CACHE-G10. |
