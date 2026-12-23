# ORM records for 1.0

Both ORMs, Python and TypeScript. They share one folder because a record holds only if both pass it.

15 records: [parity](rubrics/parity.csv), [reliability](rubrics/reliability.csv), [development](rubrics/development.csv), [performance](rubrics/performance.csv), [questions](rubrics/questions.csv). Two have a verdict, and both failed. The note says what is known today and which older guarantee the record covers.

| ID | Name | Kind | Status | Note |
| --- | --- | --- | --- | --- |
| ORM-001 | The same program gives the same result in Python and TypeScript | invariant | PENDING | An older build passed a comparison of 40 cases. Covers ORM-G01, ORM-G02, ORM-G03 and OLTP-G12. |
| ORM-002 | Every error says what happened to my data | invariant | PENDING | Not checked on this version. |
| ORM-003 | A write is never sent twice as something new | invariant | PENDING | Not checked on this version. |
| ORM-004 | No call hangs | liveness | PENDING | Not checked on this version. |
| ORM-005 | It finds a working machine by itself | liveness | PENDING | Partly built: several addresses exist for the Cache cluster. |
| ORM-006 | Reading a lot uses little memory | invariant | PENDING | Streams exist for OLAP tables. Not measured in both languages. |
| ORM-007 | It works in async Python | use-case | PENDING | Not built. |
| ORM-008 | My editor and type checker know my tables | use-case | FAIL | 2026-12-22 on `921961f1`: right programs pass and 100 models add at most 4.2 s. Wrong ones reported: 40 of 60 in Python, 47 in TypeScript (57 needed). Python rows of `select(name=...)` have no types, TypeScript adds `null` to some results, and Python has `Any` in public signatures. [Evidence](evidence/development/ORM-008.md). |
| ORM-009 | One command installs it, and nothing else comes along | use-case | PENDING | The Python package is published. The TypeScript one is not on npm. |
| ORM-010 | Every example in the guides works as printed | invariant | PENDING | No check has run. |
| ORM-011 | Someone new builds an app in half an hour | use-case | PENDING | Waits for transactions. |
| ORM-012 | Old and new versions fit together or say so | invariant | PENDING | No check has run. Before 1.0 only the same version is supported. |
| ORM-013 | The ORM adds little time | use-case | PENDING | No check has run in both languages. |
| ORM-014 | A mistake in a question is explained before it is sent | use-case | FAIL | On `921961f1`, [evidence](evidence/questions/ORM-014.md). In TypeScript `orders.drop("note")` deletes the table. Of 100 wrong questions, 96 (Python) and 93 (TypeScript) are refused unsent and 66 and 68 get a correction that works, where 90 must. 63 messages match. TypeScript refuses 8 of 128 right questions. Next: fix, then run the check again with a server that takes the plan. |
| ORM-015 | Someone who knows PySpark moves a job in an hour | use-case | PENDING | Joins, dates, ranks and files exist now. The guide that shows PySpark next to ours is not written. |
