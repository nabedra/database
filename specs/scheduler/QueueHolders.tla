----------------------------- MODULE QueueHolders -----------------------------
(***************************************************************************)
(* Where accepted work of the OLAP cluster is until the bucket knows how   *)
(* it ended (OLAP-G07, plans/olap-replaces-pyspark.md "3. Machines"):      *)
(* on three machines, or on all of them when there are fewer. A machine    *)
(* that joins copies nothing. A new leader asks every machine for the      *)
(* copies it has. The bucket decides who leads and what was applied.       *)
(*                                                                         *)
(* Code: server/src/request_queue/copies.rs (Keep, Accept, Ask, LetGo),    *)
(* shelf.rs (a machine refuses the copies of a leader older than the one   *)
(* it knows), node/queue_runtime.rs (Refuse, Commit).                      *)
(*                                                                         *)
(* Abstractions:                                                           *)
(*  H1. A leader is named by its term. An old one goes on with what it     *)
(*      believed, however late, until its machine is gone for good.        *)
(*  H2. A machine that is away counts as a lost one: it may never return.  *)
(*      A lost disk comes back as another machine.                         *)
(*  H3. The assumption of the promise: of the holders of a piece of work   *)
(*      at most two are lost before it has all its copies again (Settle).  *)
(*      With two machines that is one, and with one machine none. How fast *)
(*      they are made is what the simulated cluster measures.              *)
(*  H4. An old leader learns of a new machine only from the record that    *)
(*      names the new leader too, so a machine joins knowing the term.     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Nodes, Start, Records, MaxTerm, MaxLosses, Mutant, None

VARIABLES
    member,    \* machines that take part
    dead,      \* machines that are gone with their disks
    disk,      \* disk[n]: the work that machine n has a copy of
    seen,      \* seen[n]: the newest term that n heard of
    term,      \* the term in the bucket
    owner,     \* owner[t]: the machine that leads in term t
    last,      \* last[t]: who took part when t ended, which is all that its leader knows
    held,      \* held[t][r]: who has a copy, as the leader of t believes
    asked,     \* asked[t]: machines that told the leader of t what they have
    accepted,  \* work whose client was told so
    refused,   \* work that the bucket says will never run
    applied,   \* applied[r]: how often the bucket has it
    streak,    \* machines lost since all work had its copies
    allow,     \* how many may be
    losses
vars == <<member, dead, disk, seen, term, owner, last, held, asked, accepted, refused,
          applied, streak, allow, losses>>

Terms == 1..MaxTerm
Least(a, b) == IF a < b THEN a ELSE b
Done == {r \in Records : applied[r] > 0}
Over == Done \cup refused

\* Names of machines and of work mean nothing.
Alike == Permutations(Nodes) \cup Permutations(Records)

Init ==
    /\ member \in {some \in SUBSET Nodes : Cardinality(some) = Start} /\ dead = {}
    /\ disk = [n \in Nodes |-> {}]
    /\ seen = [n \in Nodes |-> 1]
    /\ term = 1
    /\ \E n \in member : owner = [t \in Terms |-> IF t = 1 THEN n ELSE None]
    /\ last = [t \in Terms |-> {}]
    /\ held = [t \in Terms |-> [r \in Records |-> {}]]
    /\ asked = [t \in Terms |-> IF t = 1 THEN member ELSE {}]
    /\ accepted = {} /\ refused = {}
    /\ applied = [r \in Records |-> 0]
    /\ streak = 0 /\ allow = 0 /\ losses = 0

Leads(t) == owner[t] # None /\ owner[t] \notin dead

\* The leader itself is a holder like the others, and the first.
Keep(t, r, n) ==
    /\ Leads(t) /\ n \in member
    /\ owner[t] \in held[t][r] \cup {n}
    /\ Mutant # "old_leader_may_keep" => seen[n] <= t
    /\ (t = term \/ held[t][r] = {}) => r \notin Over  \* The leader looked in the bucket when it met the work.
    /\ n \notin held[t][r]
    /\ disk' = [disk EXCEPT ![n] = @ \cup {r}]
    /\ held' = [held EXCEPT ![t][r] = @ \cup {n}]
    /\ seen' = [seen EXCEPT ![n] = IF t > @ THEN t ELSE @]
    /\ UNCHANGED <<member, dead, term, owner, last, asked, accepted, refused, applied, streak, allow, losses>>

Copies == IF Mutant = "one_copy_too_few" THEN 2 ELSE 3

\* The leader may not know yet that a holder was lost.
Accept(t, r) ==
    /\ Leads(t) /\ r \notin accepted
    /\ held[t][r] # {}
    /\ Cardinality(held[t][r]) >= Copies \/ (IF t = term THEN member ELSE last[t]) \subseteq held[t][r]
    /\ accepted' = accepted \cup {r}
    /\ UNCHANGED <<member, dead, disk, seen, term, owner, last, held, asked, refused, applied, streak, allow, losses>>

\* A conditional write to the bucket, which knows the term and the identity of the work.
Commit(t, r) ==
    /\ Leads(t) /\ held[t][r] # {}
    /\ Mutant # "the_bucket_does_not_decide" => t = term /\ r \notin Over
    /\ applied[r] < 2
    /\ applied' = [applied EXCEPT ![r] = @ + 1]
    /\ UNCHANGED <<member, dead, disk, seen, term, owner, last, held, asked, accepted, refused, streak, allow, losses>>

\* Nobody has the work, so it is said in the bucket that it will never run. A client asks only for
\* work that it submitted, which an earlier leader may have begun to keep.
Refuse(t, r) ==
    /\ Leads(t) /\ t = term /\ r \notin Over
    /\ \E u \in Terms : held[u][r] # {}
    /\ Mutant # "refuses_before_all_said" => member \subseteq asked[t]
    /\ held[t][r] = {}
    /\ refused' = refused \cup {r}
    /\ UNCHANGED <<member, dead, disk, seen, term, owner, last, held, asked, accepted, applied, streak, allow, losses>>

LetGo(n, r) ==
    /\ n \notin dead /\ r \in disk[n]
    /\ Mutant # "lets_go_too_early" => r \in Over
    /\ disk' = [disk EXCEPT ![n] = @ \ {r}]
    /\ UNCHANGED <<member, dead, seen, term, owner, last, held, asked, accepted, refused, applied, streak, allow, losses>>

\* Another machine leads, for a good reason or without one. It begins with what it has itself.
TakeOver(n) ==
    /\ n \in member /\ term < MaxTerm /\ n # owner[term]
    /\ term' = term + 1
    /\ owner' = [owner EXCEPT ![term + 1] = n]
    /\ last' = [last EXCEPT ![term] = member]
    /\ seen' = [seen EXCEPT ![n] = term + 1]
    /\ asked' = [asked EXCEPT ![term + 1] = {n}]
    /\ held' = [held EXCEPT ![term + 1] = [r \in Records |-> IF r \in disk[n] \ Over THEN {n} ELSE {}]]
    /\ UNCHANGED <<member, dead, disk, accepted, refused, applied, streak, allow, losses>>

Ask(t, n) ==
    /\ Leads(t) /\ n \in member \ asked[t] /\ seen[n] <= t
    /\ seen' = [seen EXCEPT ![n] = t]
    /\ asked' = [asked EXCEPT ![t] = @ \cup {n}]
    /\ held' = [held EXCEPT ![t] = [r \in Records |-> IF r \in disk[n] \ Over THEN @[r] \cup {n} ELSE @[r]]]
    /\ UNCHANGED <<member, dead, disk, term, owner, last, accepted, refused, applied, streak, allow, losses>>

InWork == {r \in Records \ Over : \E t \in Terms : held[t][r] # {}}
Restored == \A r \in InWork :
    Cardinality({n \in member : r \in disk[n]}) >= Least(3, Cardinality(member))

MayLose ==
    /\ losses < MaxLosses
    /\ IF streak = 0 THEN Restored /\ Cardinality(member) > 1 ELSE streak < allow

Gone(n) ==
    /\ n \in member /\ MayLose
    /\ member' = member \ {n}
    /\ asked' = [t \in Terms |-> asked[t] \ {n}]
    /\ streak' = streak + 1 /\ losses' = losses + 1
    /\ allow' = IF streak = 0 THEN Least(3, Cardinality(member)) - 1 ELSE allow

Away(n) ==
    /\ Gone(n)
    /\ UNCHANGED <<dead, disk, seen, term, owner, last, held, accepted, refused, applied>>

Lose(n) ==
    /\ Gone(n)
    /\ dead' = dead \cup {n}
    /\ disk' = [disk EXCEPT ![n] = {}]
    /\ UNCHANGED <<seen, term, owner, last, held, accepted, refused, applied>>

\* A new machine has no copies, and one that was away has those it had. Nobody waits for either.
Join(n) ==
    /\ n \in Nodes \ (member \cup dead)
    /\ member' = member \cup {n}
    /\ seen' = [seen EXCEPT ![n] = term]
    /\ UNCHANGED <<dead, disk, term, owner, last, held, asked, accepted, refused, applied, streak, allow, losses>>

Settle ==
    /\ streak > 0 /\ Restored
    /\ streak' = 0 /\ allow' = 0
    /\ UNCHANGED <<member, dead, disk, seen, term, owner, last, held, asked, accepted, refused, applied, losses>>

Step ==
    \/ \E t \in Terms, r \in Records :
        \/ \E n \in Nodes : Keep(t, r, n)
        \/ Accept(t, r)
        \/ Commit(t, r)
        \/ Refuse(t, r)
    \/ \E n \in Nodes, r \in Records : LetGo(n, r)
    \/ \E t \in Terms, n \in Nodes : Ask(t, n)
    \/ \E n \in Nodes : TakeOver(n) \/ Away(n) \/ Lose(n) \/ Join(n)
    \/ Settle

Rest == ~ENABLED Step /\ UNCHANGED vars
Next == Step \/ Rest
Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ member \subseteq Nodes /\ dead \subseteq Nodes \ member
    /\ disk \in [Nodes -> SUBSET Records]
    /\ seen \in [Nodes -> Terms] /\ term \in Terms
    /\ owner \in [Terms -> Nodes \cup {None}] /\ last \in [Terms -> SUBSET Nodes]
    /\ held \in [Terms -> [Records -> SUBSET Nodes]]
    /\ asked \in [Terms -> SUBSET Nodes]
    /\ accepted \subseteq Records /\ refused \subseteq Records
    /\ applied \in [Records -> 0..2]
    /\ streak \in 0..2 /\ allow \in 0..2 /\ losses \in 0..MaxLosses

\* OLAP-G07: accepted work that the bucket doesn't know is on a machine that takes part.
G07_AcceptedIsKept == \A r \in accepted \ Done : \E n \in member : r \in disk[n]
\* Nobody is told that accepted work will not run.
G07_AcceptedIsNotRefused == accepted \cap refused = {}
\* Work runs once, whoever has a copy and whoever believes to lead.
G07_AppliedOnce == \A r \in Records : applied[r] <= 1 /\ (applied[r] = 1 => r \notin refused)
=============================================================================
