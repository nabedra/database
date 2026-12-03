------------------------ MODULE JoinResourceHold ------------------------
EXTENDS Integers, FiniteSets

CONSTANTS Clients, Nodes, Mutant
VARIABLES job

vars == <<job>>
Sides == {1, 2}
Work == Clients \X Sides

Init ==
    job = [phase |-> "opening", owner |-> 1, term |-> 1, run |-> 1,
           pins |-> {}, readers |-> {}, planned |-> TRUE, spill |-> FALSE,
           submitted |-> FALSE, pending |-> FALSE, grant |-> TRUE,
           fault |-> 0, oldChecked |-> FALSE, servedStale |-> FALSE,
           claim |-> 0, staleClaim |-> FALSE, openerRetired |-> FALSE,
           openerClaimChecked |-> FALSE, swept |-> FALSE]

Pin(s) ==
    /\ job.phase = "opening" /\ job.grant /\ s \notin job.pins
    /\ job' = [job EXCEPT !.pins = @ \cup {s}]

Open ==
    /\ job.phase = "opening" /\ job.grant
    /\ job.pins = Sides
    /\ job' = [job EXCEPT !.phase = "active"]

BeginRead(q, s) ==
    /\ job.phase = "active" /\ job.grant
    /\ job.pins = Sides
    /\ \A r \in job.readers : r[1] # q
    /\ job' = [job EXCEPT !.readers = @ \cup {<<q, s>>}]

Drain(r) ==
    /\ r \in job.readers
    /\ job' = [job EXCEPT !.readers = @ \ {r}]

SendSpill ==
    /\ job.phase = "active" /\ job.grant /\ ~job.submitted
    /\ job' = [job EXCEPT !.submitted = TRUE, !.pending = TRUE]

ApplySpill ==
    /\ job.pending
    /\ job' = [job EXCEPT !.pending = FALSE, !.spill = TRUE]

LoseGrant ==
    /\ job.phase # "done" /\ job.fault = 0
    /\ job' = [job EXCEPT !.grant = FALSE, !.fault = 1]

RestoreGrant ==
    /\ job.fault = 1
    /\ job' = [job EXCEPT !.grant = TRUE, !.fault = 2]

Takeover ==
    /\ job.phase \in {"opening", "active"} /\ job.term = 1
    /\ job' = [job EXCEPT !.owner = 2, !.term = 2, !.openerRetired = TRUE]

ClaimRetiredOpener ==
    /\ job.phase = "active" /\ job.openerRetired /\ job.owner = 2
    /\ job.grant /\ job.readers # {} /\ ~job.openerClaimChecked
    /\ job' = [job EXCEPT !.openerClaimChecked = TRUE,
                         !.pins = IF Mutant = "trust_opener_death" THEN {} ELSE @]

Close ==
    /\ job.phase \in {"opening", "active"}
    /\ job' = [job EXCEPT !.phase = "closing"]

ColdStop ==
    /\ job.run = 1 /\ job.phase \in {"opening", "active", "closing"}
    /\ job' = [job EXCEPT !.phase = "closing", !.run = 2, !.owner = 3, !.claim = 0]

ReplyOld ==
    /\ job.run = 2 /\ ~job.oldChecked
    /\ job' = [job EXCEPT !.oldChecked = TRUE, !.servedStale = (Mutant = "serve_old_run")]

ClaimCleanup ==
    /\ job.phase = "closing" /\ job.grant /\ job.claim = 0
    /\ job' = [job EXCEPT !.claim = job.owner]

ClaimFromOldOwner ==
    /\ job.phase = "closing" /\ job.grant /\ ~job.staleClaim
    /\ job.owner # 1
    /\ job' = [job EXCEPT !.staleClaim = TRUE,
                         !.claim = IF Mutant = "claim_stale" THEN 1 ELSE @]

OwnsCleanup == job.phase = "closing" /\ job.grant /\ job.claim = job.owner

Release(s) ==
    /\ OwnsCleanup /\ s \in job.pins
    /\ job.readers = {} \/ Mutant = "drop_during_read"
    /\ job' = [job EXCEPT !.pins = @ \ {s}]

Sweep ==
    /\ OwnsCleanup /\ job.planned
    /\ job.readers = {} /\ job.pins = {}
    /\ job.spill \/ ~job.swept
    /\ job' = [job EXCEPT !.spill = FALSE, !.swept = TRUE]

Reclaim ==
    /\ OwnsCleanup /\ job.planned
    /\ job.readers = {} /\ job.pins = {} /\ job.swept /\ ~job.spill
    /\ ~job.pending \/ Mutant = "forget_tombstone"
    /\ Mutant # "stuck_cleanup"
    /\ job' = [job EXCEPT !.phase = "done", !.planned = FALSE]

Cleanup == ClaimCleanup \/ Sweep \/ Reclaim \/ \E s \in Sides : Release(s)
DrainWork == \E r \in Work : Drain(r)

Next ==
    \/ \E s \in Sides : Pin(s) \/ \E q \in Clients : BeginRead(q, s)
    \/ Open \/ DrainWork \/ SendSpill \/ ApplySpill
    \/ LoseGrant \/ RestoreGrant \/ Takeover \/ Close \/ ColdStop
    \/ ReplyOld \/ ClaimFromOldOwner \/ ClaimRetiredOpener \/ Cleanup \/ UNCHANGED vars

(* An admitted storage operation eventually resolves once the provider recovers.
   A missing tenant grant is not assumed to be restored. *)
Spec == Init /\ [][Next]_vars /\ WF_vars(Cleanup) /\ WF_vars(DrainWork)
        /\ WF_vars(ApplySpill)

TypeOK ==
    /\ job.phase \in {"opening", "active", "closing", "done"}
    /\ job.owner \in Nodes
    /\ job.pins \subseteq Sides /\ job.readers \subseteq Work
    /\ job.fault \in 0..2
    /\ job.run \in 1..2 /\ job.term \in 1..2

BothInputsProtected ==
    (job.phase = "active" \/ job.readers # {}) => job.pins = Sides

NoOrphanSpill ==
    (job.spill \/ job.pending) => job.planned

NeverServeOld == ~job.servedStale

CurrentCleanup == job.claim = 0 \/ job.claim = job.owner

EventuallyReclaim ==
    (<>[]job.grant) => ((job.phase = "closing") ~> (job.phase = "done"))

=============================================================================
