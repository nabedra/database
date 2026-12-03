----------------------------- MODULE Equijoin -----------------------------
EXTENDS Integers, FiniteSets

CONSTANTS Mutant, Clients, Nodes

VARIABLES heads, cuts, rollout, term, qs

vars == <<heads, cuts, rollout, term, qs>>
Phases == {"idle", "sent", "admitted", "intent", "left", "witness", "both",
           "scan", "ready", "drain", "dead", "done"}
Pairs == (1..3) \X (1..3)
Blank == [phase |-> "idle", owner |-> 0, fence |-> 0, left |-> 0,
          witness |-> 0, right |-> 0, held |-> {}, self |-> FALSE,
          grouped |-> FALSE, compatible |-> FALSE, work |-> 0, build |-> {},
          out |-> {}, status |-> "none", inFlight |-> FALSE,
          count |-> 0, sum |-> 0, readSafe |-> TRUE,
          intent |-> FALSE, closed |-> FALSE, late |-> FALSE]

HeadPair == <<heads[1], heads[2]>>
Init ==
    /\ heads = [s \in 1..2 |-> 1]
    /\ cuts = {HeadPair}
    /\ rollout = 0
    /\ term = 1
    /\ qs = [q \in Clients |-> Blank]

Supports(n) == (rollout = 1 /\ n = 1) \/ rollout = 2
Active(q) == qs[q].phase \in {"admitted", "intent", "left", "witness", "both", "scan",
                              "ready", "drain", "dead"}
Slots == Cardinality({q \in Clients : Active(q)})
Live(s) == heads[s] < 4
Valid(q) == qs[q].fence = term
SetPhase(q, p) == qs' = [qs EXCEPT ![q].phase = p]
Drain(q, reason) ==
    qs' = [qs EXCEPT ![q] =
          [Blank EXCEPT !.phase = "drain", !.status = reason,
             !.compatible = qs[q].compatible, !.fence = qs[q].fence,
             !.intent = qs[q].intent, !.held = qs[q].held,
             !.self = qs[q].self, !.inFlight = qs[q].inFlight, !.late = qs[q].late]]

(* Independent heads. 1 and 2 are live versions of the requested UUID.
   3 is its ABA attempt (a new publication with the logical content of 1).
   4 is its sealed retirement; a recreated name is outside its UUID. *)
Logical(v) == IF v = 3 THEN 1 ELSE v
Publish(s) ==
    /\ Live(s)
    /\ heads' = [heads EXCEPT ![s] = @ + 1]
    /\ cuts' = IF heads'[s] < 4 THEN cuts \cup {<<heads'[1], heads'[2]>>} ELSE cuts
    /\ UNCHANGED <<qs, rollout, term>>

Flip ==
    /\ rollout < 4
    /\ rollout # 3 \/ Slots = 0 \/ Mutant = "rollback_live_owner"
    /\ rollout' = rollout + 1
    /\ UNCHANGED <<heads, cuts, term, qs>>

Fence ==
    /\ term = 1
    /\ term' = 2
    /\ UNCHANGED <<heads, cuts, rollout, qs>>

Send(q) ==
    /\ qs[q].phase = "idle"
    /\ \E n \in Nodes, self, grouped \in BOOLEAN :
        qs' = [qs EXCEPT ![q].phase = "sent", ![q].owner = n,
                         ![q].self = self, ![q].grouped = grouped]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Admit(q) ==
    /\ qs[q].phase = "sent"
    /\ LET allowed == Supports(qs[q].owner)
           space == Slots < 1
       IN IF (allowed \/ Mutant = "legacy_accept") /\ space
          THEN qs' = [qs EXCEPT ![q].phase = "admitted",
                                  ![q].fence = term, ![q].compatible = allowed]
          ELSE qs' = [qs EXCEPT ![q] = [Blank EXCEPT !.phase = "done",
               !.status = IF allowed THEN "busy" ELSE "unsupported"]]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

RegisterIntent(q) ==
    /\ qs[q].phase = "admitted"
    /\ qs' = [qs EXCEPT ![q].phase = "intent", ![q].intent = TRUE]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

PinLeft(q) ==
    /\ qs[q].phase = "intent"
    /\ Valid(q) /\ Live(1)
    /\ qs' = [qs EXCEPT ![q].phase = IF qs[q].self THEN "scan" ELSE "left",
                         ![q].held = {1}, ![q].left = heads[1],
                         ![q].right = IF qs[q].self THEN heads[1] ELSE 0]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Witness(q) ==
    /\ qs[q].phase = "left"
    /\ IF Valid(q) /\ Live(1) /\ Logical(qs[q].left) = Logical(heads[1])
          THEN qs' = [qs EXCEPT ![q].phase = "witness", ![q].witness = heads[1]]
          ELSE Drain(q, "conflict")
    /\ UNCHANGED <<heads, cuts, term, rollout>>

PinRight(q) ==
    /\ qs[q].phase = "witness"
    /\ IF Live(2) /\ Valid(q)
          THEN qs' = [qs EXCEPT ![q].phase = "both", ![q].held = {1, 2},
                               ![q].right = heads[2]]
          ELSE Drain(q, "conflict")
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Validate(q) ==
    /\ qs[q].phase = "both"
    /\ IF Valid(q) /\ Live(1) /\ (qs[q].witness = heads[1] \/ Mutant = "skip_witness")
          THEN SetPhase(q, "scan")
          ELSE Drain(q, "conflict")
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Key(s, v, r) ==
    IF r = 3 THEN 0
    ELSE IF Logical(v) = 2 /\ r = 2 THEN s + 1 ELSE 1
Possible(q) ==
    {p \in Pairs :
        /\ Key(1, qs[q].left, p[1]) # 0
        /\ Key(1, qs[q].left, p[1]) =
           Key(IF qs[q].self THEN 1 ELSE 2, qs[q].right, p[2])}
Result(q) == qs[q].out
SumFor(p) == IF p[2] = 1 THEN 3 ELSE -1
PairSum(S) ==
    3 * Cardinality({p \in S : p[2] = 1}) -
        Cardinality({p \in S : p[2] = 2})
Required(q) == IF qs[q].self THEN {1} ELSE {1, 2}
HasPins(q) == qs[q].held = Required(q)

Scan(q) ==
    /\ qs[q].phase = "scan"
    /\ IF ~Valid(q) THEN Drain(q, "conflict")
       ELSE IF Mutant # "early_unpin" /\ ~HasPins(q) THEN Drain(q, "conflict")
       ELSE IF qs[q].build = {} THEN
          qs' = [qs EXCEPT ![q].build = {1, 2, 3}, ![q].inFlight = TRUE,
                             ![q].readSafe = HasPins(q)]
       ELSE IF ~qs[q].grouped /\ Cardinality(Possible(q)) > 2
          THEN IF Mutant = "publish_prefix" THEN
              \E p \in Possible(q) :
                  qs' = [qs EXCEPT ![q].phase = "ready", ![q].out = {p},
                                   ![q].inFlight = FALSE, ![q].work = 1]
              ELSE Drain(q, "limit")
       ELSE
          LET actual == IF Mutant = "dedupe" THEN
                              {p \in Possible(q) : p[1] = p[2]}
                        ELSE Possible(q)
          IN qs' = [qs EXCEPT ![q].phase = "ready", ![q].out = actual,
                              ![q].inFlight = FALSE,
                              ![q].work = Cardinality(actual) +
                                         (IF Mutant = "overrun" THEN 5 ELSE 0),
                              ![q].count = Cardinality(actual),
                              ![q].sum = IF Mutant = "omit_sum" THEN 0 ELSE PairSum(actual)]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Reply(q) ==
    /\ qs[q].phase = "ready"
    /\ IF Valid(q)
          THEN qs' = [qs EXCEPT ![q].phase = "drain", ![q].status = "ok"]
          ELSE Drain(q, "conflict")
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Cancel(q) ==
    /\ qs[q].phase \in {"admitted", "intent", "left", "witness", "both", "scan", "ready"}
    /\ IF Mutant = "early_unpin" /\ qs[q].phase = "scan" /\ HasPins(q)
          THEN qs' = [qs EXCEPT ![q].held = {}]
          ELSE Drain(q, "cancel")
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Crash(q) ==
    /\ qs[q].phase \in {"admitted", "intent", "left", "witness", "both", "scan", "ready"}
    /\ qs' = [qs EXCEPT ![q] =
          [Blank EXCEPT !.phase = "dead", !.status = "lost",
             !.compatible = qs[q].compatible, !.intent = qs[q].intent,
             !.held = qs[q].held]]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Recover(q) ==
    /\ qs[q].phase = "dead"
    /\ Mutant # "stuck_recovery"
    /\ Drain(q, "lost")
    /\ UNCHANGED <<heads, cuts, term, rollout>>

AmbiguousRight(q) ==
    /\ qs[q].phase = "witness"
    /\ Valid(q) /\ Live(2)
    /\ qs' = [qs EXCEPT ![q].phase = "drain", ![q].late = TRUE,
                         ![q].status = "conflict"]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

LateRight(q) ==
    /\ qs[q].late
    /\ qs' = [qs EXCEPT ![q].late = FALSE,
                         ![q].held = IF qs[q].closed \/ ~Live(2) \/ ~Valid(q)
                                     THEN @ ELSE @ \cup {2}]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Settle(q) ==
    /\ qs[q].phase = "drain"
    /\ qs[q].inFlight
    /\ qs' = [qs EXCEPT ![q].inFlight = FALSE]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Release(q) ==
    /\ qs[q].phase = "drain"
    /\ ~qs[q].inFlight
    /\ qs' = [qs EXCEPT ![q] =
          [Blank EXCEPT !.phase = "done",
             !.late = qs[q].late,
             !.fence = IF qs[q].late THEN qs[q].fence ELSE 0,
             !.closed = qs[q].late /\ qs[q].intent /\ Mutant # "omit_release_fence"]]
    /\ UNCHANGED <<heads, cuts, term, rollout>>

RejectInvalid(q) ==
    /\ qs[q].phase = "intent"
    /\ ~Valid(q) \/ ~Live(1)
    /\ Drain(q, "conflict")
    /\ UNCHANGED <<heads, cuts, term, rollout>>

Drive(q) == Admit(q) \/ RegisterIntent(q) \/ PinLeft(q) \/ Witness(q) \/ PinRight(q) \/ Validate(q)
            \/ Scan(q) \/ Reply(q) \/ Recover(q) \/ Release(q) \/ Settle(q) \/ RejectInvalid(q)
Terminal == UNCHANGED vars
Next ==
    \/ \E q \in Clients : Send(q) \/ Drive(q) \/ Cancel(q) \/ Crash(q)
                            \/ AmbiguousRight(q) \/ LateRight(q)
    \/ \E s \in 1..2 : Publish(s)
    \/ Flip
    \/ Fence
    \/ Terminal
Spec == Init /\ [][Next]_vars /\ \A q \in Clients : WF_vars(Drive(q))

TypeOK ==
    /\ heads \in [1..2 -> 1..4] /\ cuts \subseteq ((1..4) \X (1..4))
    /\ rollout \in 0..4 /\ term \in 1..2
    /\ \A q \in Clients :
        /\ qs[q].phase \in Phases
        /\ qs[q].held \subseteq {1, 2}
        /\ qs[q].out \subseteq Pairs
        /\ qs[q].owner \in Nodes \cup {0}
        /\ qs[q].work \in 0..10

(* OLAP-G06 / J02. Cut histories compare visible logical contents. *)
CommonCut ==
    \A q \in Clients :
        (qs[q].phase \in {"scan", "ready"} \/ qs[q].status = "ok") =>
          IF qs[q].self THEN qs[q].left = qs[q].right
          ELSE \E cut \in cuts :
              /\ cut[1] < 4 /\ cut[2] < 4
              /\ Logical(cut[1]) = Logical(qs[q].left)
              /\ Logical(cut[2]) = Logical(qs[q].right)

(* OLAP-G06 / J01. Physical pair IDs define the bag; grouped mode folds it. *)
ExactBag ==
    \A q \in Clients : qs[q].status = "ok" =>
        /\ Result(q) = Possible(q)
        /\ qs[q].count = Cardinality(Possible(q))

ExactSum ==
    \A q \in Clients : qs[q].status = "ok" /\ qs[q].grouped =>
        qs[q].sum = PairSum(Possible(q))

(* OLAP-G06, OLAP-G07 / J02, J03. Storage I/O requires durable protection. *)
ProtectedRead ==
    \A q \in Clients :
        /\ qs[q].readSafe
        /\ (qs[q].phase \in {"scan", "ready"} \/ qs[q].inFlight) => HasPins(q)

NoPinAfterCleanup ==
    \A q \in Clients : qs[q].phase = "done" => qs[q].held = {}

(* OLAP-G07 / J03. Pair work counted even for a fused output. *)
BoundedWork == Slots <= 1 /\ \A q \in Clients : qs[q].work <= 4

AtomicOutput ==
    \A q \in Clients : qs[q].status = "ok" =>
        qs[q].grouped \/ Cardinality(Possible(q)) <= 2

(* OLAP-G08 / J04. Feature is checked on the actual executor at admission. *)
CompatibleAdmission ==
    \A q \in Clients : Active(q) \/ qs[q].status = "ok" => qs[q].compatible

SafeDowngrade == rollout = 4 => Slots = 0

EventuallyDrained ==
    \A q \in Clients : (qs[q].phase = "sent") ~> (qs[q].phase = "done")

\* no-mutant: TypeOK -- every baseline checks the model's domains
=============================================================================
