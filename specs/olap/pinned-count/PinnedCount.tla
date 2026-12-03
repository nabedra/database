---------------------------- MODULE PinnedCount ----------------------------
EXTENDS Integers

CONSTANTS Mutant, Clients, Nodes

VARIABLES head, requests

vars == <<head, requests>>
Rows == <<0, 3, 5, 2>>
Blank == [stage |-> "idle", node |-> 0, root |-> 0, limit |-> 0,
          filtered |-> FALSE, value |-> 0, route |-> "none", safe |-> TRUE]

Init ==
    /\ head = 1
    /\ requests = [q \in Clients |-> Blank]

Advance ==
    /\ head < 4
    /\ head' = head + 1
    /\ UNCHANGED requests

Capture(q) ==
    /\ requests[q].stage = "idle"
    /\ \E n \in Nodes, lim \in {0, 2, 5}, filter \in BOOLEAN :
        requests' = [requests EXCEPT ![q].stage = "pinned", ![q].node = n,
                         ![q].root = head, ![q].limit = lim, ![q].filtered = filter]
    /\ UNCHANGED head

Limited(rows, limit) == IF rows < limit THEN rows ELSE limit

Count(q) ==
    /\ requests[q].stage = "pinned"
    /\ LET root == IF Mutant = "latest_head" THEN head ELSE requests[q].root
           scan == requests[q].filtered /\ Mutant # "skip_filter"
           rows == IF scan THEN Rows[root] \div 2 ELSE Rows[root]
       IN requests' = [requests EXCEPT ![q].stage = "done",
               ![q].value = IF Mutant = "ignore_limit" THEN rows
                            ELSE Limited(rows, requests[q].limit),
               ![q].route = IF scan THEN "scan" ELSE "metadata",
               ![q].safe = root = requests[q].root]
    /\ UNCHANGED head

Terminal == UNCHANGED vars
Next ==
    \/ \E q \in Clients : Capture(q) \/ Count(q)
    \/ Advance
    \/ Terminal

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ head \in 1..4
    /\ \A q \in Clients :
        /\ requests[q].stage \in {"idle", "pinned", "done"}
        /\ requests[q].root \in 0..4
        /\ requests[q].value \in 0..5

(* OLAP-G06 / J06. Committed counts come from the captured index root. *)
ExactPinnedCount ==
    \A q \in Clients : requests[q].stage = "done" /\ ~requests[q].filtered =>
        /\ requests[q].safe
        /\ requests[q].value = Limited(Rows[requests[q].root], requests[q].limit)

FilteredFallback ==
    \A q \in Clients : requests[q].stage = "done" /\ requests[q].filtered =>
        /\ requests[q].route = "scan"
        /\ requests[q].value = Limited(Rows[requests[q].root] \div 2, requests[q].limit)

\* no-mutant: TypeOK -- every baseline checks the model's domains
=============================================================================
