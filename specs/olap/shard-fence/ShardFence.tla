---- MODULE ShardFence ----
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS Requests, WorkerCount, Nil, Mutant
VARIABLES ns, heads, creates, requests, recovery, mode, workers, ownerPaused

vars == <<ns, heads, creates, requests, recovery, mode, workers, ownerPaused>>

None == Nil
Original == "original"
Replacement == "replacement"
Other == "other"
Main == "main"
Names == <<Main, Other>>
Generations == {Original, Replacement, Other}
CreateTargets == {Original, Replacement}
Name(t) == IF t = Other THEN Other ELSE Main

EmptyHead == [state |-> "absent", term |-> 0, rev |-> 0, decisions |-> {}]
InitialHead == [EmptyHead EXCEPT !.state = "live", !.rev = 1]
EmptyRequest == [table |-> None, term |-> 0, phase |-> "unused", put |-> None,
                 receipt |-> None, replay |-> None]
IdleRecovery == [page |-> 0, target |-> None, base |-> None]
EmptyBinding == [table |-> None, term |-> 0]

Term == IF mode = "old" THEN 0 ELSE 1
Recovering == ns.frozen
Serving == ~Recovering /\ workers > 0
Pending(r) == requests[r].phase \in {"queued", "uncertain", "lookup"}
Bound(t) == ns.names[Name(t)].table = t
Decided(r, t) == IF t \in Generations THEN r \in heads[t].decisions ELSE FALSE
Committed(t) == [outcome |-> "committed", table |-> t]
Abandoned(t) == [outcome |-> "abandoned", table |-> t]

Init ==
    /\ ns = [frozen |-> FALSE, names |-> [n \in {Main, Other} |->
                 IF n = Other THEN [table |-> Other, term |-> 0] ELSE EmptyBinding]]
    /\ heads = [t \in Generations |-> IF t = Other THEN InitialHead ELSE EmptyHead]
    /\ creates = [t \in CreateTargets |-> None]
    /\ requests = [r \in Requests |-> EmptyRequest]
    /\ recovery = IdleRecovery
    /\ mode = "old" /\ workers = WorkerCount /\ ownerPaused = FALSE

\* The namespace CAS reserves a UUID before the conditional head create can
\* be sent. A reserved UUID with an absent head is a recoverable create.
CanReserve(t) ==
    /\ ns.names[Name(t)].table = None
    /\ heads[t].state = "absent"
    /\ t = Original \/ heads[Original].state = "retired"

PlanCreate(t) ==
    /\ Serving /\ CanReserve(t) /\ creates[t] = None
    /\ creates' = [creates EXCEPT ![t] = [stage |-> "reserve", term |-> Term]]
    /\ UNCHANGED <<ns, heads, requests, recovery, mode, workers, ownerPaused>>

ReserveCreate(t) ==
    /\ creates[t] # None /\ creates[t].stage = "reserve" /\ CanReserve(t)
    /\ (~Recovering /\ creates[t].term = Term) \/ Mutant = "late_namespace_create"
    /\ ns' = [ns EXCEPT !.names[Name(t)] = [table |-> t, term |-> creates[t].term]]
    /\ creates' = [creates EXCEPT ![t].stage = "head"]
    /\ UNCHANGED <<heads, requests, recovery, mode, workers, ownerPaused>>

RejectReservation(t) ==
    /\ creates[t] # None /\ creates[t].stage = "reserve"
    /\ creates[t].term # Term
    /\ creates' = [creates EXCEPT ![t] = None]
    /\ UNCHANGED <<ns, heads, requests, recovery, mode, workers, ownerPaused>>

CreateHead(t) ==
    /\ creates[t] # None /\ creates[t].stage = "head"
    /\ LET h == heads[t] IN
       /\ h.state = "absent" \/ (Mutant = "overwrite_adopted_create" /\
                                   h.state = "live" /\ h.term # creates[t].term)
       /\ heads' = [heads EXCEPT ![t] = [InitialHead EXCEPT
                          !.term = creates[t].term, !.rev = h.rev + 1]]
    /\ creates' = [creates EXCEPT ![t] = None]
    /\ UNCHANGED <<ns, requests, recovery, mode, workers, ownerPaused>>

RejectHeadCreate(t) ==
    /\ creates[t] # None /\ creates[t].stage = "head"
    /\ heads[t].state # "absent"
    /\ creates' = [creates EXCEPT ![t] = None]
    /\ UNCHANGED <<ns, heads, requests, recovery, mode, workers, ownerPaused>>

\* Only the original generation needs a DROP to exercise name reuse.
\* A sealed control head and its decisions survive release of the name.
SealOriginal ==
    /\ Serving /\ Bound(Original) /\ heads[Original].state = "live"
    /\ heads' = [heads EXCEPT ![Original].state = "retired", ![Original].rev = @ + 1]
    /\ UNCHANGED <<ns, creates, requests, recovery, mode, workers, ownerPaused>>

ReleaseName ==
    /\ Serving /\ Bound(Original) /\ heads[Original].state = "retired"
    /\ ns' = [ns EXCEPT !.names[Main] = EmptyBinding]
    /\ UNCHANGED <<heads, creates, requests, recovery, mode, workers, ownerPaused>>

\* OLAP-G02/G03/G04/G05. Acceptance binds a request to one UUID. The
\* immutable request ID represents its fixed body digest in this model.
\* Submission snapshots the target head alone. A store PUT may outlive
\* the issuing workers and the namespace term under which it was sent.
Accept(r, t) ==
    /\ Serving \/ (Mutant = "admit_before_barrier" /\ workers > 0)
    /\ Bound(t) /\ heads[t].state = "live" /\ heads[t].term = Term
    /\ requests[r].phase = "unused"
    /\ requests' = [requests EXCEPT ![r] =
                         [EmptyRequest EXCEPT !.table = t, !.term = Term, !.phase = "queued"]]
    /\ UNCHANGED <<ns, heads, creates, recovery, mode, workers, ownerPaused>>

SubmitMutation(r) ==
    /\ Serving /\ requests[r].phase = "queued" /\ requests[r].put = None
    /\ LET t == requests[r].table IN
       /\ heads[t].state = "live" /\ heads[t].term = Term
       /\ ~Decided(r, t)
       /\ requests' = [requests EXCEPT ![r].put = [term |-> Term, rev |-> heads[t].rev]]
    /\ UNCHANGED <<ns, heads, creates, recovery, mode, workers, ownerPaused>>

MatchesHead(put, h) == put.term = h.term /\ put.rev = h.rev

ApplyMutation(r, lost) ==
    /\ requests[r].put # None
    /\ LET t == requests[r].table
           put == requests[r].put
           h == heads[t]
       IN
       /\ h.state = "live" /\ ~Decided(r, t)
       /\ MatchesHead(put, h) \/ (Mutant = "old_put_after_fence" /\ put.term # h.term)
       /\ heads' = [heads EXCEPT ![t].rev = @ + 1, ![t].decisions = @ \cup {r}]
       /\ requests' = [requests EXCEPT ![r].put = None,
                            ![r].phase = IF lost THEN "uncertain" ELSE "done",
                            ![r].receipt = IF lost THEN None ELSE Committed(t)]
    /\ UNCHANGED <<ns, creates, recovery, mode, workers, ownerPaused>>

DeliverMutation(r) == ApplyMutation(r, FALSE)
LoseMutationReply(r) == ApplyMutation(r, TRUE)

\* The client can time out before the store has ordered the PUT. The
\* in-flight PUT still races the fence after this observation.
TimeoutMutation(r) ==
    /\ requests[r].put # None /\ requests[r].phase = "queued"
    /\ requests' = [requests EXCEPT ![r].phase = "uncertain",
                   ![r].receipt = IF Mutant = "false_not_applied"
                                  THEN [outcome |-> "not_applied", table |-> requests[r].table]
                                  ELSE None]
    /\ UNCHANGED <<ns, heads, creates, recovery, mode, workers, ownerPaused>>

RejectMutationCAS(r) ==
    /\ requests[r].put # None
    /\ LET h == heads[requests[r].table] IN
       h.state # "live" \/ ~MatchesHead(requests[r].put, h)
    /\ requests' = [requests EXCEPT ![r].put = None,
                       ![r].phase = IF Pending(r) THEN "queued" ELSE @]
    /\ UNCHANGED <<ns, heads, creates, recovery, mode, workers, ownerPaused>>

RestartCoordinator(r) ==
    /\ requests[r].phase = "uncertain"
    /\ requests' = [requests EXCEPT ![r].phase = "lookup"]
    /\ UNCHANGED <<ns, heads, creates, recovery, mode, workers, ownerPaused>>

ResolveLostReply(r) ==
    /\ Serving /\ requests[r].phase \in {"uncertain", "lookup"}
    /\ LET t == requests[r].table IN
       /\ Decided(r, t)
       /\ requests' = [requests EXCEPT ![r].phase = "done", ![r].receipt = Committed(t)]
    /\ UNCHANGED <<ns, heads, creates, recovery, mode, workers, ownerPaused>>

ResolveRetired(r) ==
    /\ Serving /\ requests[r].phase = "queued"
    /\ LET t == requests[r].table IN
       /\ heads[t].state = "retired" /\ ~Decided(r, t)
       /\ requests' = [requests EXCEPT ![r].phase = "abandoned", ![r].receipt = Abandoned(t)]
    /\ UNCHANGED <<ns, heads, creates, recovery, mode, workers, ownerPaused>>

ReplayAfterRecreate(r) ==
    /\ Serving /\ requests[r].table = Original /\ Bound(Replacement)
    /\ heads[Replacement].state = "live" /\ Decided(r, Original)
    /\ requests[r].replay = None
    /\ LET t == IF Mutant = "replay_by_name" /\ requests[r].phase \in {"uncertain", "lookup"}
                THEN ns.names[Main].table ELSE requests[r].table
       IN requests' = [requests EXCEPT ![r].replay =
                           IF Decided(r, t) THEN Committed(t) ELSE Abandoned(t)]
    /\ UNCHANGED <<ns, heads, creates, recovery, mode, workers, ownerPaused>>

\* OLAP-G04/SCHED-G04. Counts abstract interchangeable workers with
\* complete queue copies. A paused owner is still a holder. Only losing
\* all holders permits a new run instead of a new term in the same run.
StopWorker ==
    /\ mode = "old" /\ workers > 0
    /\ workers' = workers - 1
    /\ UNCHANGED <<ns, heads, creates, requests, recovery, mode, ownerPaused>>

PauseOwner ==
    /\ mode = "old" /\ workers > 0 /\ ~ownerPaused
    /\ ownerPaused' = TRUE
    /\ UNCHANGED <<ns, heads, creates, requests, recovery, mode, workers>>

BeginTakeover ==
    /\ mode = "old" /\ (workers = 0 \/ ownerPaused)
    /\ mode' = IF workers = 0 THEN "cold" ELSE "warm"
    /\ workers' = IF workers = 0 THEN WorkerCount ELSE workers
    /\ ns' = [ns EXCEPT !.frozen = TRUE]
    /\ UNCHANGED <<heads, creates, requests, recovery, ownerPaused>>

\* The frozen namespace is read one binding per page. An in-flight old
\* head create can race the recovery CAS just like an old mutation PUT.
ReadBindingPage ==
    /\ Recovering /\ recovery.target = None /\ recovery.page < Len(Names)
    /\ LET t == ns.names[Names[recovery.page + 1]].table
           skip == IF t = Replacement THEN Mutant = "skip_pending_recreate" /\
                                             heads[t].state = "absent" ELSE FALSE
       IN recovery' = [recovery EXCEPT !.page = @ + 1, !.target = IF skip THEN None ELSE t]
    /\ UNCHANGED <<ns, heads, creates, requests, mode, workers, ownerPaused>>

ReadHeadForFence ==
    /\ Recovering /\ recovery.target # None /\ recovery.base = None
    /\ recovery' = [recovery EXCEPT !.base = heads[recovery.target]]
    /\ UNCHANGED <<ns, heads, creates, requests, mode, workers, ownerPaused>>

RetryFenceCAS ==
    /\ Recovering /\ recovery.base # None
    /\ recovery.base.rev # heads[recovery.target].rev
    /\ Mutant # "skip_fence_retry"
    /\ recovery' = [recovery EXCEPT !.base = None]
    /\ UNCHANGED <<ns, heads, creates, requests, mode, workers, ownerPaused>>

PublishFence ==
    /\ Recovering /\ recovery.base # None
    /\ LET t == recovery.target
           h == recovery.base
       IN
       /\ h.rev = heads[t].rev \/ Mutant = "blind_fence_put"
       /\ heads' = [heads EXCEPT ![t] = [h EXCEPT !.term = Term, !.rev = heads[t].rev + 1,
                                             !.state = IF @ = "absent" THEN "live" ELSE @]]
    /\ recovery' = [recovery EXCEPT !.target = None, !.base = None]
    /\ UNCHANGED <<ns, creates, requests, mode, workers, ownerPaused>>

SettleOldRequest(r) ==
    LET q == requests[r] IN
    IF Pending(r) THEN
        IF Decided(r, q.table)
        THEN [q EXCEPT !.phase = "done", !.receipt = Committed(q.table)]
        ELSE [q EXCEPT !.phase = "abandoned", !.receipt = Abandoned(q.table)]
    ELSE q

ResumeAdmission ==
    /\ Recovering /\ recovery.page = Len(Names) /\ recovery.target = None
    /\ ns' = [ns EXCEPT !.frozen = FALSE]
    /\ recovery' = IdleRecovery
    /\ requests' = IF (mode = "cold" /\ Mutant # "keep_old_queue") \/
                       (mode = "warm" /\ Mutant = "abandon_with_survivor")
                    THEN [r \in Requests |-> SettleOldRequest(r)]
                    ELSE requests
    /\ UNCHANGED <<heads, creates, mode, workers, ownerPaused>>

RecoveryStep == ReadBindingPage \/ ReadHeadForFence \/ RetryFenceCAS \/ PublishFence \/ ResumeAdmission

\* Recovery can wait for a store response. The recovery retry loop below
\* must eventually take the next enabled step. Outside recovery the model
\* can wait for an external request, transport delivery or worker event.
WaitForStore == Recovering /\ recovery.base # None /\ UNCHANGED vars
Idle == ~Recovering /\ UNCHANGED vars

Next ==
    \/ \E t \in CreateTargets : PlanCreate(t) \/ ReserveCreate(t) \/ RejectReservation(t)
                                 \/ CreateHead(t) \/ RejectHeadCreate(t)
    \/ SealOriginal \/ ReleaseName
    \/ \E r \in Requests, t \in Generations : Accept(r, t)
    \/ \E r \in Requests : SubmitMutation(r) \/ DeliverMutation(r) \/ LoseMutationReply(r)
                             \/ TimeoutMutation(r) \/ RejectMutationCAS(r)
                             \/ RestartCoordinator(r) \/ ResolveLostReply(r)
                             \/ ResolveRetired(r) \/ ReplayAfterRecreate(r)
    \/ StopWorker \/ PauseOwner \/ BeginTakeover
    \/ ReadBindingPage \/ ReadHeadForFence \/ RetryFenceCAS \/ PublishFence \/ ResumeAdmission
    \/ WaitForStore \/ Idle

Spec == Init /\ [][Next]_vars /\ WF_vars(RecoveryStep)

HeadType == [state : {"absent", "live", "retired"}, term : 0..1,
             rev : 0..(Cardinality(Requests) + 3), decisions : SUBSET Requests]
ReplyType == [outcome : {"committed", "abandoned", "not_applied"}, table : Generations]
TypeOK ==
    /\ ns \in [frozen : BOOLEAN, names : [{Main, Other} -> [table : Generations \cup {None}, term : 0..1]]]
    /\ heads \in [Generations -> HeadType]
    /\ creates \in [CreateTargets -> {None} \cup [stage : {"reserve", "head"}, term : 0..1]]
    /\ requests \in [Requests -> [table : Generations \cup {None}, term : 0..1,
            phase : {"unused", "queued", "uncertain", "lookup", "done", "abandoned"},
            put : {None} \cup [term : 0..1, rev : 0..(Cardinality(Requests) + 3)],
            receipt : {None} \cup ReplyType, replay : {None} \cup ReplyType]]
    /\ recovery \in [page : 0..Len(Names), target : Generations \cup {None}, base : {None} \cup HeadType]
    /\ mode \in {"old", "warm", "cold"} /\ workers \in 0..WorkerCount /\ ownerPaused \in BOOLEAN

\* OLAP-G02/T03. A failed fence or mutation CAS preserves the winning
\* head history, including a decision whose client reply was lost.
G02_PreserveDecisions ==
    [][\A t \in Generations : heads[t].decisions \subseteq heads'[t].decisions]_vars

\* OLAP-G03/T04. A committed result must be durable. A negative result
\* requires a sealed head or a completed cold barrier and no decision.
G03_ReceiptHasProof ==
    \A r \in Requests :
        LET q == requests[r] IN
        q.receipt # None =>
            IF q.receipt.outcome = "committed" THEN Decided(r, q.table)
            ELSE /\ ~Decided(r, q.table)
                 /\ heads[q.table].state = "retired" \/ (mode = "cold" /\ ~Recovering /\ q.term = 0)

\* OLAP-G04/T05/R05. After a namespace-term CAS, the scan's bindings
\* cannot change. After reopening, all old reservations are resolved.
G04_NamespaceFrozen == [][Recovering => ns'.names = ns.names]_vars
G04_BarrierCoversBindings ==
    ~Recovering =>
        \A n \in {Main, Other} :
            LET b == ns.names[n] IN
            b.table # None =>
                IF heads[b.table].state = "absent" THEN b.term = Term
                ELSE heads[b.table].term = Term

G04_AdmissionAfterBarrier ==
    [][\A r \in Requests :
        (requests[r].phase = "unused" /\ requests'[r].phase # "unused") => ~Recovering]_vars

\* Compare the submitting writer's snapshot with the pre-state of the
\* precise head it changed. Namespace term advance alone has no effect.
G04_TableFenceOrdersPUT ==
    [][\A t \in Generations :
         /\ heads'[t].term >= heads[t].term
         /\ \A r \in heads'[t].decisions \ heads[t].decisions :
                /\ requests[r].table = t /\ requests[r].put # None
                /\ heads[t].state = "live" /\ MatchesHead(requests[r].put, heads[t])]_vars

G04_TakeoverCompletes == Recovering ~> ~Recovering

\* OLAP-G05/T06. A retry of a known committed request addresses the
\* original control head even after the name resolves to a new UUID.
G05_ReplayOriginal ==
    \A r \in Requests :
        LET q == requests[r] IN
        q.replay # None => q.replay = Committed(q.table) /\ Decided(r, q.table)

\* SCHED-G04/R02/R04/R05. Warm takeover keeps queued work even if only
\* one copy survives. Cold start settles old receipts from durable heads
\* only after all heads are fenced, leaving no runnable old work.
S04_WarmKeepsPending ==
    [][((mode = "warm" /\ Recovering /\ ~Recovering') \/
        (mode = "old" /\ workers' \in 1..(workers - 1))) =>
         \A r \in Requests : Pending(r) => Pending(r)']_vars

S04_ColdSettlesOldWork ==
    (mode = "cold" /\ ~Recovering) =>
        \A r \in Requests :
            LET q == requests[r] IN
            (q.phase # "unused" /\ q.term = 0) =>
                /\ ~Pending(r)
                /\ q.receipt = IF Decided(r, q.table) THEN Committed(q.table) ELSE Abandoned(q.table)
====
