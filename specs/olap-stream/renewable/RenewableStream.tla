------------------------- MODULE RenewableStream -------------------------
EXTENDS Integers, FiniteSets

CONSTANTS Clients, Nodes, Mutant
VARIABLES st

vars == <<st>>
Horizon == 7
Width == 3
Idle == 3
First == Width
Owners == Nodes \ {3}
Reads == Clients \X Owners
Init ==
    st = [phase |-> "waiting", owner |-> 1, term |-> 1, run |-> 1,
          time |-> 0, epoch |-> 1, deadline |-> First, idle |-> Idle,
          leaseTerm |-> 1, uncertain |-> FALSE, lost |-> FALSE,
          readers |-> {}, held |-> TRUE, staleRenewal |-> FALSE,
          staleReply |-> FALSE, healthyCut |-> FALSE, idleBreach |-> FALSE,
          oldChecked |-> FALSE, retireChecked |-> FALSE, beyond |-> FALSE]

Live == st.phase \in {"waiting", "active"}
TimeValid == st.time < st.deadline
Usable == TimeValid /\ st.leaseTerm = st.term /\ ~st.uncertain
IdleDue == st.phase = "waiting" /\ st.time >= st.idle

Tick ==
    /\ st.time < Horizon
    /\ st' = [st EXCEPT !.time = @ + 1]

BeginDemand ==
    /\ st.phase = "waiting" /\ Usable /\ st.time < st.idle
    /\ st' = [st EXCEPT !.phase = "active"]

BeginRead(q) ==
    /\ st.phase = "active" /\ Usable /\ st.held
    /\ \A r \in st.readers : r[1] # q
    /\ st' = [st EXCEPT !.readers = @ \cup {<<q, st.owner>>}]

DoneRead(r) ==
    /\ r \in st.readers
    /\ st' = [st EXCEPT !.readers = @ \ {r}]

SendReply(q) ==
    /\ st.phase = "active"
    /\ Usable \/ (Mutant = "reply_unconfirmed" /\ TimeValid /\ st.uncertain)
    /\ \E r \in st.readers :
        /\ r[1] = q
        /\ r[2] = st.owner \/ Mutant = "stale_reply"
        /\ st' = [st EXCEPT !.readers = @ \ {r},
              !.staleReply = @ \/ r[2] # st.owner \/ ~Usable]

FinishDemand ==
    /\ st.phase = "active" /\ Usable /\ st.readers = {}
    /\ st' = [st EXCEPT !.phase = "waiting", !.idle = st.time + Idle]

Renew ==
    /\ Live /\ Usable /\ ~IdleDue
    /\ st.time + Width > st.deadline
    /\ st' = [st EXCEPT !.epoch = @ + 1, !.deadline = st.time + Width]

LoseRenewalReply ==
    /\ Live /\ Usable /\ ~IdleDue /\ ~st.lost
    /\ st.time + Width > st.deadline
    /\ st' = [st EXCEPT !.epoch = @ + 1, !.deadline = st.time + Width,
                         !.lost = TRUE, !.uncertain = TRUE]

ConfirmRenewal ==
    /\ Live /\ TimeValid /\ st.uncertain /\ st.leaseTerm = st.term
    /\ st' = [st EXCEPT !.uncertain = FALSE]

AttemptOldRenewal ==
    /\ Live /\ st.term = 2 /\ ~st.oldChecked /\ st.run = 1
    /\ st' = [st EXCEPT !.oldChecked = TRUE,
         !.staleRenewal = (Mutant = "stale_renewal"),
         !.deadline = IF Mutant = "stale_renewal" THEN @ + 1 ELSE @]

Takeover ==
    /\ Live /\ st.term = 1 /\ ~IdleDue
    /\ st' = [st EXCEPT !.term = 2, !.owner = 2]

AdoptProtection ==
    /\ Live /\ TimeValid /\ ~IdleDue /\ st.leaseTerm < st.term
    /\ st' = [st EXCEPT !.leaseTerm = st.term, !.uncertain = FALSE]

BeyondInitial ==
    /\ st.phase = "active" /\ st.epoch > 1 /\ Usable
    /\ st.time > First /\ ~st.beyond
    /\ st' = [st EXCEPT !.beyond = TRUE]

IdleClose ==
    /\ IdleDue \/ (Mutant = "idle_active" /\ st.phase = "active" /\ st.time >= st.idle)
    /\ Mutant # "stuck_idle"
    /\ st' = [st EXCEPT !.phase = "closing", !.idleBreach = (@ \/ st.phase = "active")]

FenceExpired ==
    /\ Live
    /\ st.time >= st.deadline + 1
        \/ (Mutant = "fixed_deadline" /\ st.phase = "active" /\ st.time >= First)
    /\ st' = [st EXCEPT !.phase = "closing", !.healthyCut = (@ \/ TimeValid)]

Close ==
    /\ Live
    /\ st' = [st EXCEPT !.phase = "closing"]

ColdStop ==
    /\ st.run = 1 /\ st.phase # "done"
    /\ st' = [st EXCEPT !.run = 2, !.phase = "closing"]

AttemptRetiredCleanup ==
    /\ st.phase = "active" /\ st.term = 2 /\ st.readers # {} /\ ~st.retireChecked
    /\ st' = [st EXCEPT !.retireChecked = TRUE,
                         !.held = IF Mutant = "opener_only" THEN FALSE ELSE @]

Release ==
    /\ st.phase = "closing"
    /\ st.readers = {} \/ Mutant = "release_running"
    /\ Mutant # "stuck_release"
    /\ st' = [st EXCEPT !.phase = "done", !.held = FALSE]

Drain == \E r \in Reads : DoneRead(r)
Next ==
    \/ Tick \/ BeginDemand \/ FinishDemand \/ Renew \/ AttemptOldRenewal
    \/ LoseRenewalReply \/ ConfirmRenewal \/ AdoptProtection
    \/ \E q \in Clients : BeginRead(q) \/ SendReply(q)
    \/ Drain \/ Takeover \/ BeyondInitial \/ IdleClose \/ FenceExpired
    \/ Close \/ ColdStop \/ AttemptRetiredCleanup \/ Release
    \/ UNCHANGED vars
Spec == Init /\ [][Next]_vars /\ WF_vars(Drain) /\ WF_vars(Release) /\ WF_vars(IdleClose)

TypeOK ==
    /\ st.phase \in {"waiting", "active", "closing", "done"}
    /\ st.owner \in Owners /\ st.time \in 0..Horizon
    /\ st.readers \subseteq Reads /\ st.term \in 1..2 /\ st.run \in 1..2
    /\ st.epoch \in 1..(Horizon + 1)

ActiveNotIdle == ~st.idleBreach
RenewedNotCutOff == ~st.healthyCut
CurrentRenewal == ~st.staleRenewal
CurrentReply == ~st.staleReply
ReadersProtected == st.readers # {} => st.held
ClosedReclaims == (st.phase = "closing") ~> (st.phase = "done")
IdleEventuallyRetires == IdleDue ~> ~Live
=============================================================================
