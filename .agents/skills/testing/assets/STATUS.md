# Correctness Review

| Metadata | Value |
|---|---|
| Repository | {{repository}} |
| Commit | `{{commit_hash}}` |
| Branch | `{{branch}}` |
| Reviewed at | {{timestamp}} |
| Verdict | {{ACCEPTED / NOT ACCEPTED}} |

## 1. Summary

| Guarantees | 🟢 PASS | 🔴 FAIL | 🟠 UNVERIFIED |
|---:|---:|---:|---:|
| {{total}} | {{passed}} | {{failed}} | {{unverified}} |

## 2. Functional coverage

| Functionality | Total | Pass | Fail | Unverified |
|---|---:|---:|---:|---:|
| Cluster management | 10 | 10 | 0 | 0 |
| VPC networking | 8 | 7 | 1 | 0 |
| Scheduling | 12 | 12 | 0 | 0 |
| Recovery | 7 | 5 | 0 | 2 |
| Autoscaling | 5 | 4 | 0 | 1 |
| **Total** | **42** | **38** | **1** | **3** |

## 3. Rubric coverage

| Rubric | Total | Pass | Fail | Unverified |
|---|---:|---:|---:|---:|
| Correctness | — | — | — | — |
| Invariants | — | — | — | — |
| Concurrency | — | — | — | — |
| Edge cases | — | — | — | — |
| Liveness | — | — | — | — |
| Fault tolerance | — | — | — | — |
| Recovery | — | — | — | — |
| Idempotency | — | — | — | — |
| Security | — | — | — | — |
| Resource management | — | — | — | — |
| Performance | — | — | — | — |
| **Total** | — | — | — | — |

## 4. Guarantee status

### Correctness

| ID | Functionality | Name | Status | Evidence |
|---|---|---|---|---|
| COR-001 | Cluster management | Node registration | 🟢 PASS | [Evidence](evidence/COR-001/) |

### Invariants

| ID | Functionality | Name | Status | Evidence |
|---|---|---|---|---|
| INV-001 | Scheduling | Resource allocation safety | 🟢 PASS | [Evidence](evidence/INV-001/) |

### Security

| ID | Functionality | Name | Status | Evidence |
|---|---|---|---|---|
| SEC-001 | VPC networking | Network isolation | 🔴 FAIL | [Evidence](evidence/SEC-001/) |

<!-- Repeat for every rubric and every guarantee. -->

## 5. Failed guarantees

### SEC-001 — Network isolation

- **Specification:** {{specification}}
- **Unmet pass criteria:** {{unmet_pass_criteria}}
- **Expected behaviour:** {{expected}}
- **Observed behaviour:** {{observed}}
- **Reproduction:** {{reproduction_command}}
- **Affected code:** {{source_references}}
- **Evidence:** [Evidence](evidence/SEC-001/)
- **Remediation attempts:** {{attempts}}
- **Root cause:** {{root_cause}}

## 6. Unverified guarantees

| ID | Name | Reason | Missing evidence |
|---|---|---|---|
| {{id}} | {{name}} | {{reason}} | {{missing_evidence}} |

## 7. Acceptance

| Requirement | Satisfied |
|---|---|
| Every rubric has been evaluated | {{YES/NO}} |
| Every guarantee has passed | {{YES/NO}} |
| All mandatory evidence exists | {{YES/NO}} |
| All evidence matches the reviewed commit and rubric versions | {{YES/NO}} |

**Final verdict:** {{ACCEPTED / NOT ACCEPTED}}
