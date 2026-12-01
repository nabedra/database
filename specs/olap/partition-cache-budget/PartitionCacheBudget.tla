------------------------ MODULE PartitionCacheBudget ------------------------
EXTENDS Integers

CONSTANT Mutant
VARIABLES total, reserve, entries, jobs, pressure, firstStageFits
vars == <<total, reserve, entries, jobs, pressure, firstStageFits>>

(* Standalone serve defaults and LocalQueue::new, in KiB for TLC integers. *)
MiB == 1024
Control == 256 * MiB
Queue == 256 * MiB
Results == 512 * MiB
TaskLimit == 1024 * MiB
Body == 8 * MiB
Payload == 64 * MiB
Catalog == MiB
ExecutionStage == 2 * Payload + 4 * Catalog + 3 * Body
PendingActors == 2 * Queue + 68 * 64
Ingress == 3 * Body + Payload
NonChildHeadroom == PendingActors + Ingress
StartupFloor == Control + Queue + Results + NonChildHeadroom + TaskLimit + ExecutionStage
FixedBookkeeping == 64
PerRead == TaskLimit + ExecutionStage
MaxThreads == 4
Totals == {3072 * MiB, StartupFloor, StartupFloor + 1, StartupFloor + 8 * MiB,
           StartupFloor + PerRead, StartupFloor + PerRead + 8 * MiB,
           StartupFloor + MaxThreads * PerRead}
Ceiling == 16 * MiB
Min(values) == CHOOSE x \in values : \A y \in values : x <= y
ReadSlots(headroom) == Min({MaxThreads, 1 + headroom \div PerRead})
SlotHeadroom(headroom) == headroom - (ReadSlots(headroom) - 1) * PerRead

Reads == 1..2
Allocations == 1..3
NoPin == 0
(* Example allocation shapes, including owned index, key and metadata bytes.
   The first logical size approximates the release fixture planning estimate. *)
Logical(a) == CASE a = 1 -> 9943 [] a = 2 -> 5 * MiB [] OTHER -> 9 * MiB
Capacity(a) == CASE a = 1 -> 10 * MiB [] a = 2 -> 7 * MiB [] OTHER -> 17 * MiB
LedgerBytes(a) == IF Mutant = "charge_length" THEN Logical(a) ELSE Capacity(a)
BytesOf(S) == (IF 1 \in S THEN Capacity(1) ELSE 0)
            + (IF 2 \in S THEN Capacity(2) ELSE 0)
            + (IF 3 \in S THEN Capacity(3) ELSE 0)
FixedCharge == IF reserve > 0 THEN FixedBookkeeping ELSE 0
CacheLedger == FixedCharge
             + (IF 1 \in entries THEN LedgerBytes(1) ELSE 0)
             + (IF 2 \in entries THEN LedgerBytes(2) ELSE 0)
             + (IF 3 \in entries THEN LedgerBytes(3) ELSE 0)

TaskBytes == {8 * MiB, TaskLimit}
IdleJob == [phase |-> "idle", budget |-> 0, charged |-> FALSE,
            pin |-> NoPin, cancelled |-> FALSE]
TaskCharge(j) == IF j.charged THEN j.budget ELSE 0
WorkUsed == Queue + Results + pressure + TaskCharge(jobs[1]) + TaskCharge(jobs[2])
Borrowers(a) == {r \in Reads : jobs[r].pin = a}
CpuBusy == \E r \in Reads : jobs[r].phase = "executor"

Init ==
    /\ total \in Totals
    /\ reserve = -1 /\ firstStageFits = FALSE
    /\ entries = {} /\ jobs = [r \in Reads |-> IdleJob] /\ pressure = 0

(* Compute and take the permanent charge before admitting any work. A
   tight but valid configuration can still become ready with no cache. *)
Start ==
    /\ reserve = -1
    /\ LET headroom == total - (IF Mutant = "omit_control" THEN StartupFloor - Control
                                 ELSE StartupFloor)
           slack == IF Mutant = "consume_slot" THEN headroom ELSE SlotHeadroom(headroom)
           candidate == Min({Ceiling, total \div 8, slack})
           selected == IF Mutant # "skip_automatic" /\ candidate >= FixedBookkeeping
                       THEN candidate ELSE 0
           stageHeadroom == TaskLimit + Ingress
                     + (IF Mutant = "double_charge_actors" THEN PendingActors ELSE 0)
       IN /\ reserve' = selected
          /\ firstStageFits' = (Control + Queue + Results + selected + PendingActors
                                 + ExecutionStage + stageHeadroom <= total)
    /\ UNCHANGED <<total, entries, jobs, pressure>>

CanCharge(bytes) ==
    Control + WorkUsed + bytes
        + (IF Mutant = "omit_reserve_at_admission" THEN 0 ELSE reserve) <= total

OtherWork ==
    /\ reserve >= 0 /\ pressure = 0
    /\ CanCharge(NonChildHeadroom + ExecutionStage)
    /\ pressure' = NonChildHeadroom + ExecutionStage
    /\ UNCHANGED <<total, reserve, entries, jobs, firstStageFits>>

ReleaseOtherWork ==
    /\ pressure > 0 /\ pressure' = 0
    /\ UNCHANGED <<total, reserve, entries, jobs, firstStageFits>>

ReserveTask(r) ==
    /\ reserve >= 0 /\ jobs[r].phase = "idle"
    /\ \E bytes \in TaskBytes :
        /\ CanCharge(bytes)
        /\ jobs' = [jobs EXCEPT ![r] = [IdleJob EXCEPT !.phase = "waiting",
                                        !.budget = bytes, !.charged = TRUE]]
    /\ UNCHANGED <<total, reserve, entries, pressure, firstStageFits>>

PinHit(r) ==
    /\ jobs[r].phase = "waiting" /\ ~jobs[r].cancelled /\ jobs[r].pin = NoPin
    /\ \E a \in entries : jobs' = [jobs EXCEPT ![r].pin = a]
    /\ UNCHANGED <<total, reserve, entries, pressure, firstStageFits>>

AcquireCpu(r) ==
    /\ jobs[r].phase = "waiting" /\ ~jobs[r].cancelled
    /\ ~CpuBusy
    /\ jobs' = [jobs EXCEPT ![r].phase = "executor"]
    /\ UNCHANGED <<total, reserve, entries, pressure, firstStageFits>>

InstallAndPin(r) ==
    /\ jobs[r].phase = "executor" /\ ~jobs[r].cancelled /\ jobs[r].pin = NoPin
    /\ \E a \in Allocations \ entries :
        /\ CacheLedger + LedgerBytes(a) <= reserve
        /\ entries' = entries \cup {a}
        /\ jobs' = [jobs EXCEPT ![r].pin = a]
    /\ UNCHANGED <<total, reserve, pressure, firstStageFits>>

Evict ==
    /\ \E a \in entries :
        /\ Borrowers(a) = {} \/
           (Mutant = "evict_cancelled_waiter" /\ CpuBusy /\
            \A r \in Borrowers(a) : jobs[r].phase = "waiting" /\ jobs[r].cancelled)
        /\ entries' = entries \ {a}
    /\ UNCHANGED <<total, reserve, jobs, pressure, firstStageFits>>

SignalCancel(r) ==
    /\ jobs[r].phase # "idle" /\ ~jobs[r].cancelled
    /\ jobs' = [jobs EXCEPT ![r].cancelled = TRUE,
              ![r].charged = @ /\ ~(Mutant = "release_task_on_signal" /\
                  CpuBusy /\ jobs[r].phase = "waiting" /\ jobs[r].pin # NoPin)]
    /\ UNCHANGED <<total, reserve, entries, pressure, firstStageFits>>

(* Executor includes enqueued work. Dropping the submit future or executor
   input actually ends the borrow. A signal alone changes neither ownership. *)
DropInput(r) ==
    /\ jobs[r].phase = "executor" \/
       (jobs[r].phase = "waiting" /\ jobs[r].cancelled)
    /\ jobs' = [jobs EXCEPT ![r] = IdleJob]
    /\ UNCHANGED <<total, reserve, entries, pressure, firstStageFits>>

Next ==
    \/ Start \/ OtherWork \/ ReleaseOtherWork \/ Evict
    \/ \E r \in Reads : ReserveTask(r)
    \/ \E r \in Reads : PinHit(r)
    \/ \E r \in Reads : AcquireCpu(r)
    \/ \E r \in Reads : InstallAndPin(r)
    \/ \E r \in Reads : SignalCancel(r)
    \/ \E r \in Reads : DropInput(r)

TypeOK ==
    /\ total \in Totals /\ reserve \in {-1} \cup 0..Ceiling
    /\ entries \subseteq Allocations
    /\ jobs \in [Reads -> [phase : {"idle", "waiting", "executor"},
                           budget : TaskBytes \cup {0}, charged : BOOLEAN,
                           pin : Allocations \cup {NoPin}, cancelled : BOOLEAN]]
    /\ pressure \in {0, NonChildHeadroom + ExecutionStage} /\ firstStageFits \in BOOLEAN

(* OLAP-G07 / SCHED-G01, C02 M02 F03. *)
G07_StartupFits ==
    reserve >= 0 =>
        /\ firstStageFits
        /\ StartupFloor + reserve <= total
        /\ reserve <= total \div 8
        /\ ReadSlots(total - StartupFloor - reserve) = ReadSlots(total - StartupFloor)
        /\ reserve = IF SlotHeadroom(total - StartupFloor) >= FixedBookkeeping
                     THEN Min({Ceiling, total \div 8, SlotHeadroom(total - StartupFloor)})
                     ELSE 0
G07_WorkerFits == reserve >= 0 => Control + WorkUsed + reserve <= total
G07_CapacityCharged ==
    reserve >= 0 => FixedCharge + BytesOf(entries) <= CacheLedger /\ CacheLedger <= reserve
G07_LiveBorrowCharged ==
    \A r \in Reads : jobs[r].pin # NoPin => jobs[r].pin \in entries
G07_LiveTaskCharged ==
    \A r \in Reads : jobs[r].phase # "idle" => TaskCharge(jobs[r]) = jobs[r].budget
=============================================================================
