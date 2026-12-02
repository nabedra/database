--------------------------- MODULE ShardAdmission ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS ShardCount, WorkerLimits, ShardLimit, ControlReserve, Mutant

Shards == 1..ShardCount
Jobs == 1..3
Active == {"reserved", "decoding", "encoding", "stopping"}
Terminal == {"done", "cancelled", "failed", "too_large"}
Statuses == {"new", "queued"} \cup Active \cup Terminal
StopReasons == {"cancelled", "failed"}

\* OLAP-G07 (M01/M02). Model wide, narrow and oversized shard jobs.
\* Use overlapping allocation capacities for input, decode/sort and output.
InputBytes == <<2, 1, 3>>
DecodePeak == <<4, 2, 7>>
EncodePeak == <<3, 3, 6>>
Peak(k) == IF DecodePeak[k] >= EncodePeak[k] THEN DecodePeak[k] ELSE EncodePeak[k]

VARIABLES limit, jobs

vars == <<limit, jobs>>
NewJob == [shard |-> 0, status |-> "new", held |-> 0, owned |-> 0, stop |-> "none"]

Init ==
    /\ limit \in WorkerLimits
    /\ jobs = [k \in Jobs |-> NewJob]

RECURSIVE Charged(_, _)
Charged(k, shard) ==
    IF k = 0 THEN 0
    ELSE Charged(k - 1, shard) +
         (IF shard = 0 \/ jobs[k].shard = shard THEN jobs[k].held ELSE 0)

Impossible(k) ==
    Peak(k) > ShardLimit \/ ControlReserve + Peak(k) > limit

GrantBytes(k) ==
    IF Mutant = "charge_input_only" THEN InputBytes[k] ELSE Peak(k)

FitsNow(k) ==
    /\ (Mutant = "ignore_worker_limit" \/
        ControlReserve + Charged(Cardinality(Jobs), 0) + GrantBytes(k) <= limit)
    /\ (Mutant = "ignore_shard_limit" \/
        Charged(Cardinality(Jobs), jobs[k].shard) + GrantBytes(k) <= ShardLimit)

Enqueue(k, shard) ==
    /\ jobs[k] = NewJob
    /\ jobs' = [jobs EXCEPT ![k].status = "queued", ![k].shard = shard]
    /\ UNCHANGED limit

Reject(k) ==
    /\ jobs[k].status = "queued"
    /\ (Impossible(k) \/ (Mutant = "reject_on_contention" /\ ~FitsNow(k)))
    /\ jobs' = [jobs EXCEPT ![k].status = "too_large"]
    /\ UNCHANGED limit

Reserve(k) ==
    /\ jobs[k].status = "queued"
    /\ ~Impossible(k)
    /\ FitsNow(k)
    /\ jobs' = [jobs EXCEPT ![k].status = "reserved", ![k].held = GrantBytes(k)]
    /\ UNCHANGED limit

Decode(k) ==
    /\ jobs[k].status = "reserved"
    /\ jobs' = [jobs EXCEPT ![k].status = "decoding", ![k].owned = DecodePeak[k]]
    /\ UNCHANGED limit

Encode(k) ==
    /\ jobs[k].status = "decoding"
    /\ jobs' = [jobs EXCEPT ![k].status = "encoding", ![k].owned = EncodePeak[k]]
    /\ UNCHANGED limit

CancelQueued(k) ==
    /\ jobs[k].status = "queued"
    /\ jobs' = [jobs EXCEPT ![k].status = "cancelled"]
    /\ UNCHANGED limit

\* OLAP-G07 (F01/F03). Signalling an owner can fence its result immediately.
\* The grant lives until the executor actually drops its allocations.
SignalStop(k, reason) ==
    /\ jobs[k].status \in Active \ {"stopping"}
    /\ jobs' = [jobs EXCEPT ![k].status = "stopping", ![k].stop = reason,
                           ![k].held = IF Mutant = "release_on_signal" /\ jobs[k].owned > 0
                                       THEN 0 ELSE @]
    /\ UNCHANGED limit

Release(k) ==
    /\ jobs[k].status \in {"encoding", "stopping"}
    /\ IF Mutant = "stall_cleanup" /\ jobs[k].status = "stopping"
       THEN UNCHANGED jobs
       ELSE jobs' = [jobs EXCEPT
                ![k].status = IF @ = "encoding" THEN "done" ELSE jobs[k].stop,
                ![k].held = IF Mutant = "leak_grant" THEN @ ELSE 0,
                ![k].owned = 0]
    /\ UNCHANGED limit

Finished ==
    /\ \A k \in Jobs : jobs[k].status \in Terminal
    /\ UNCHANGED vars

Next ==
    \/ \E k \in Jobs :
        \/ \E shard \in Shards : Enqueue(k, shard)
        \/ Reject(k)
        \/ Reserve(k)
        \/ Decode(k)
        \/ Encode(k)
        \/ CancelQueued(k)
        \/ \E reason \in StopReasons : SignalStop(k, reason)
        \/ Release(k)
    \/ Finished

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ \A k \in Jobs :
        /\ WF_vars(Reject(k))
        /\ WF_vars(Reserve(k))
        /\ WF_vars(Decode(k))
        /\ WF_vars(Encode(k))
        /\ WF_vars(Release(k))

TypeOK ==
    /\ limit \in WorkerLimits
    /\ jobs \in [Jobs -> [shard : {0} \cup Shards, status : Statuses,
                           held : 0..7, owned : 0..7, stop : StopReasons \cup {"none"}]]

\* SCHED-G01 / OLAP-G07 (M01/M02). One grant must fit both ledgers.
G01_WorkerFits == ControlReserve + Charged(Cardinality(Jobs), 0) <= limit
G01_ShardFits == \A shard \in Shards : Charged(Cardinality(Jobs), shard) <= ShardLimit

G07_ReserveBeforeGrowth ==
    \A k \in Jobs : jobs[k].status \in Active \ {"stopping"} =>
        /\ jobs[k].held >= Peak(k)
        /\ jobs[k].owned <= jobs[k].held

G07_SettlementOwnsGrant ==
    \A k \in Jobs :
        /\ jobs[k].status = "stopping" => jobs[k].held = Peak(k)
        /\ jobs[k].status \in Terminal => jobs[k].held = 0 /\ jobs[k].owned = 0

\* OLAP-G07 (M03). Temporary contention can defer admission. Only a job
\* too large for an idle worker or shard is classified as permanently unfit.
G07_RejectsOnlyImpossible ==
    \A k \in Jobs : jobs[k].status = "too_large" => Impossible(k)

G07_AdmittedWorkSettles ==
    \A k \in Jobs :
        (jobs[k].status \in {"queued"} \cup Active) ~> (jobs[k].status \in Terminal)

=============================================================================
