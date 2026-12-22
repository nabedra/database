# Server records for 1.0

What every engine must do, whatever it stores: start, stay secure, be operated and be updated.

30 records: [setup](rubrics/setup.csv), [security](rubrics/security.csv), [operations](rubrics/operations.csv), [upgrade](rubrics/upgrade.csv), [size](rubrics/size.csv). No check has run on any of them. The note says what is known today and which older guarantee the record covers.

| ID | Name | Kind | Status | Note |
| --- | --- | --- | --- | --- |
| SRV-001 | From nothing to a first query in five minutes | use-case | PENDING | The server is compiled with cargo and no ready binary is published. The TypeScript ORM is not on npm. |
| SRV-002 | A wrong configuration is refused before anything is touched | invariant | PENDING | No check has run. |
| SRV-003 | Two servers never open the same data | invariant | PENDING | Covers part of OLAP-G02 and OLAP-G04. |
| SRV-004 | It comes back by itself | liveness | PENDING | Not so today: after a full stop somebody must add `--cold-start`. Covers part of SCHED-G04. |
| SRV-005 | Nothing is answered without a valid credential | invariant | PENDING | No check has run. |
| SRV-006 | Traffic is encrypted and both ends are checked | invariant | PENDING | Today plain HTTP is served on any address when no certificate is given. Covers part of EVT-G12. |
| SRV-007 | Each app gets only what it needs | use-case | PENDING | Not built. One shared data token opens everything. Cache has ACLs and Events has grants. |
| SRV-008 | Revoked access stops at once | liveness | PENDING | Not built. |
| SRV-009 | Tokens, keys and certificates are replaced while it runs | liveness | PENDING | Not seen. Rotation without a restart is not documented. |
| SRV-010 | Secrets and row contents never reach a log | invariant | PENDING | No check has run. |
| SRV-011 | I can show who did what | use-case | PENDING | Not built. |
| SRV-012 | A stolen disk or bucket is useless | invariant | PENDING | Not built. Only backup archives can be encrypted. |
| SRV-013 | Bad input is refused and costs little | invariant | PENDING | Covers part of OLAP-G08 and EVT-G07. |
| SRV-014 | One database never shows another's data | invariant | PENDING | No check has run. Today each server holds one database. |
| SRV-015 | What I install is what was released | use-case | PENDING | Licences are checked today. There is no documented command to verify a download. |
| SRV-016 | Health tells the truth | invariant | PENDING | No check has run. Health routes exist on every engine. |
| SRV-017 | I can see what it is doing | use-case | PENDING | Not built. There are a few internal counters and no standard endpoint. |
| SRV-018 | I can see running work and stop it | use-case | PENDING | Not built. |
| SRV-019 | Too much work is refused, and it recovers | liveness | PENDING | Not checked on this version. Covers part of OLAP-G07 and OLTP-G09. |
| SRV-020 | One heavy user can't starve the others | invariant | PENDING | Covers SCHED-G02 and SCHED-G03 as a user sees them. |
| SRV-021 | A request that goes over its limit ends alone | invariant | PENDING | Covers SCHED-G01 and part of OLTP-G09. |
| SRV-022 | A full disk stops writes cleanly and only for a while | liveness | PENDING | No check has run at this size. |
| SRV-023 | A day of work fits in the memory I gave it | invariant | PENDING | Covers part of CACHE-G03. |
| SRV-024 | A wrong clock loses nothing | invariant | PENDING | Open bug on Events: a jump deletes early (`2026-11-26-design-events-clock-jump-early-retention`). |
| SRV-025 | A planned stop loses nothing and is short | liveness | PENDING | No check has run. |
| SRV-026 | Data it doesn't understand is left alone | invariant | PENDING | No check has run. In 0.4.0 an old OLAP prefix must be left aside. |
| SRV-027 | Every 1.x opens the data of earlier 1.x versions | use-case | PENDING | Starts to apply when 1.0 is published. Covers EVT-G11. |
| SRV-028 | A bad update can be undone | use-case | PENDING | Starts to apply when 1.0 is published. Covers the downgrade in EVT-G11. |
| SRV-029 | Three machines are updated without stopping | liveness | PENDING | Open bug: a rolling restart leaves OLTP without a completed read or write for about a minute (`2026-11-25-oltp-sim-rolling-restart-no-progress`). Covers EVT-G11. |
| SRV-030 | It stays small | invariant | PENDING | No check has run. 0.5.1 names 347 packages in `server/Cargo.lock`, its own included. |
