--------------------------- MODULE ColdCoordinator ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Nodes, Ranges, Pending, Committed, Mutant
VARIABLE s
vars == <<s>>

Member(state, incarnation, run, records) ==
    [state |-> state, incarnation |-> incarnation, run |-> run,
     records |-> records]

Init ==
    s = [mode |-> "standing", epoch |-> 1, term |-> 1, coordinator |-> 1,
         run |-> 1, catalogTerm |-> 1, phase |-> "thawed", adopted |-> Ranges,
         waves |-> 0, firstElection |-> 0, proof |-> <<>>,
         doubted |-> FALSE, badEvidence |-> FALSE, badAdmission |-> FALSE, servedTerms |-> {},
         alive |-> {1, 2}, durable |-> {Committed},
         members |-> [n \in Nodes |->
             IF n \in {1, 2} THEN Member("ready", 1, 1, {Pending})
             ELSE Member("absent", 0, 0, {})]]

Ready == {n \in Nodes : s.members[n].state = "ready"}
Matched == s.phase = "thawed" /\ s.catalogTerm = s.term
\* Exact loaded control (including members) and the thawed catalog fence.
Base == <<s.epoch, s.term, s.coordinator, s.members, s.run, s.catalogTerm>>
Cold == s.mode \in {"cold", "legacy_cold"}

BeginCold ==
    /\ s.mode = "standing"
    /\ s' = [s EXCEPT !.mode = "cold", !.term = 2,
             !.coordinator = IF Mutant = "double_adoption" THEN 1 ELSE 0]

\* An older API binary can read and write the same records. The old choice
\* may force one further adoption, but the queue's run still fences service.
BeginLegacyCold ==
    /\ s.mode = "standing"
    /\ s' = [s EXCEPT !.mode = "legacy_cold", !.term = 2]

\* Same-run controller takeover has a surviving exact holder and its copy.
BeginWarm ==
    /\ s.mode = "standing"
    /\ \E holder \in Ready \cap s.alive :
        s' = [s EXCEPT !.mode = "warm", !.epoch = @ + 1, !.term = 2,
              !.coordinator = holder,
              !.members[holder].records =
                  IF Mutant = "warm_discard" THEN {} ELSE @]

Freeze ==
    /\ s.phase = "thawed" /\ s.catalogTerm < s.term
    /\ s' = [s EXCEPT !.phase = "frozen", !.catalogTerm = s.term,
             !.run = IF Cold THEN 2 ELSE @, !.adopted = {},
             !.waves = IF Cold THEN @ + 1 ELSE @]
Adopt ==
    /\ s.phase = "frozen"
    /\ \E page \in Ranges \ s.adopted :
        s' = [s EXCEPT !.adopted = @ \cup {page}]
Thaw ==
    /\ s.phase = "frozen" /\ s.adopted = Ranges
    /\ s' = [s EXCEPT !.phase = "thawed"]

\* A lease change and a lost response may overlap a captured challenge. A
\* cluster without work gives the lease back, and whoever needs it next takes
\* it with a new epoch and in the same term.
ChangeLease ==
    /\ s.mode \in {"standing", "cold"} /\ s.epoch = 1
    /\ s' = [s EXCEPT !.epoch = 2]

CrashOld ==
    \E n \in s.alive \cap {1, 2} :
        /\ s.members[n].incarnation = 1
        /\ s' = [s EXCEPT !.alive = @ \ {n}]
Expire ==
    \E n \in Ready \ s.alive :
        s' = [s EXCEPT !.members[n].state = "lost"]
\* A machine that stood still or was cut off is called lost while it is alive.
WronglyLose ==
    \E n \in Ready \cap s.alive :
        /\ ~s.doubted
        /\ s' = [s EXCEPT !.members[n].state = "lost", !.doubted = TRUE]

\* The old cold branch first assigned a retained record, then vacated its
\* term after expiry. This transition has no basis in an already vacant term.
Vacate ==
    /\ Cold /\ Matched /\ s.run = 2 /\ s.coordinator # 0
    /\ s.members[s.coordinator].state = "lost"
    /\ s' = [s EXCEPT !.coordinator = 0, !.term = @ + 1]

Register ==
    /\ Cold /\ Matched /\ s.run = 2
    /\ \E n \in Nodes :
        /\ s.members[n].state \in {"absent", "lost"}
        /\ s.members[n].incarnation < 2
        /\ s' = [s EXCEPT !.alive = @ \cup {n},
                  !.members[n] =
                      Member("starting", @.incarnation + 1, s.run,
                             IF Mutant = "copy_old" THEN {Pending} ELSE {})]

\* An older API can publish the new holder Ready and stop before its
\* separate scheduler CAS. A replacement can use retained current-run proof.
LegacyReady ==
    /\ s.mode = "legacy_cold" /\ Matched /\ s.coordinator = 0 /\ Ready = {}
    /\ \E n \in s.alive :
        /\ s.members[n].state = "starting"
        /\ s' = [s EXCEPT !.members[n].state = "ready"]

\* A verified old record's nonce-bound response may prove the same active
\* run, or prove that this incarnation still holds the now-obsolete run.
\* A first Starting holder cannot bypass a potentially live Ready copy.
CaptureProof ==
    /\ Matched /\ s.coordinator = 0 /\ s.proof = <<>>
    /\ Mutant # "stalled"
    /\ \E n \in s.alive :
        /\ n \in Ready
           \/ (Ready = {} /\ s.members[n].state = "starting")
        /\ s' = [s EXCEPT !.proof = <<Base, n, s.members[n].run>>]
ForgetProof ==
    /\ s.proof # <<>>
    /\ s' = [s EXCEPT !.proof = <<>>]
PublishProof ==
    /\ Matched /\ s.coordinator = 0 /\ s.proof # <<>>
    /\ LET p == s.proof
           n == p[2]
           exact == p[1] = Base
           current == p[3] = s.run
       IN
       /\ exact \/ Mutant = "stale_reply"
       /\ IF current \/ Mutant = "assign_old"
          THEN s' = [s EXCEPT !.members[n].state = "ready",
                      !.coordinator = n,
                      !.firstElection = IF @ = 0 THEN s.term ELSE @,
                      !.badEvidence = @ \/ ~exact \/ ~current,
                      !.proof = <<>>]
          ELSE s' = [s EXCEPT !.members[n].state = "lost",
                      !.badEvidence = @ \/ ~exact,
                      !.proof = <<>>]

CanServe ==
    IF s.coordinator = 0 THEN FALSE
    ELSE s.coordinator \in Ready
         /\ s.members[s.coordinator].run = s.run
         /\ (Matched \/ Mutant = "unthawed")

Admit ==
    /\ CanServe /\ s.term \notin s.servedTerms
    /\ s' = [s EXCEPT !.servedTerms = @ \cup {s.term},
             !.badAdmission = @ \/ ~Matched \/ s.adopted # Ranges]

Next == BeginCold \/ BeginLegacyCold \/ BeginWarm \/ ChangeLease
        \/ Freeze \/ Adopt \/ Thaw \/ CrashOld \/ Expire \/ WronglyLose \/ Vacate \/ Register
        \/ LegacyReady \/ CaptureProof \/ ForgetProof \/ PublishProof \/ Admit
Spec == Init /\ [][Next]_vars
        /\ WF_vars(Freeze) /\ WF_vars(Adopt) /\ WF_vars(Thaw)
        /\ WF_vars(Expire) /\ WF_vars(Register)
        /\ WF_vars(CaptureProof) /\ WF_vars(ForgetProof) /\ SF_vars(PublishProof)

TypeOK ==
    /\ s.mode \in {"standing", "warm", "cold", "legacy_cold"}
    /\ s.phase \in {"frozen", "thawed"}
    /\ s.coordinator \in Nodes \cup {0}
    /\ s.catalogTerm \in 1..4 /\ s.term \in 1..4 /\ s.run \in 1..2
    /\ s.epoch \in 1..3 /\ s.adopted \subseteq Ranges /\ s.alive \subseteq Nodes
    /\ s.waves \in 0..3
    /\ \A n \in Nodes :
        /\ s.members[n].state \in {"absent", "ready", "lost", "starting"}
        /\ s.members[n].incarnation \in 0..2
        /\ s.members[n].run \in 0..2
        /\ s.members[n].records \subseteq {Pending}

AdmissionAfterBarrier == ~s.badAdmission
\* The holder can be lost after its election, also by mistake, and the next
\* term adopts again. Until the first election one adoption is enough.
SingleColdAdoption == (s.mode = "cold" /\ s.firstElection = 0) => s.waves <= 1
ExactRunEvidence == ~s.badEvidence
WarmReceiptRetained ==
    s.mode = "warm" => \A n \in Ready \cap s.alive : Pending \in s.members[n].records
ColdReceiptPreserved ==
    s.run = 2 => /\ Committed \in s.durable
                 /\ \A n \in Nodes :
                       s.members[n].run = 2 => Pending \notin s.members[n].records
ColdAdmitsNewHolder == (s.mode = "cold") ~> (s.firstElection # 0)
=============================================================================
