------------------------- MODULE PagedNamespace -------------------------
EXTENDS Naturals, Sequences
CONSTANT Mutant
VARIABLES root, term, stage, write, listed, cursor, seen, adopted, walk
vars == <<root, term, stage, write, listed, cursor, seen, adopted, walk>>
Keys == 1..2
Empty == [i \in Keys |-> 0]
\* Each cell is one immutable leaf. A root names one version of both leaves.
\* States 1,4 are reservations, 2,5 published UUIDs, 3 the first UUID's drop.
Visible(v) == IF v \in {2,5} THEN v ELSE 0
Init == /\ root = Empty /\ term = 0 /\ stage = "live" /\ write = <<>>
        /\ listed = Empty /\ cursor = 0 /\ seen = <<>>
        /\ adopted = {} /\ walk = 0

\* Immediate writer on either name creates a race with staged pages.
Advance == /\ stage # "frozen"
           /\ \E k \in Keys : /\ root[k] < (IF k = 1 THEN 5 ELSE 2)
                              /\ root' = [root EXCEPT ![k] = @ + 1]
           /\ UNCHANGED <<term,stage,write,listed,cursor,seen,adopted,walk>>
Prepare == /\ write = <<>> /\ stage # "frozen"
           /\ \E k \in Keys : /\ root[k] < (IF k = 1 THEN 5 ELSE 2)
                              /\ write' = <<root, term, [root EXCEPT ![k] = @ + 1]>>
           /\ UNCHANGED <<root,term,stage,listed,cursor,seen,adopted,walk>>
Deliver == /\ write # <<>> /\ write' = <<>>
           /\ root' = IF (write[1] = root \/ Mutant = "blind_cow")
                         /\ (write[2] = term \/ Mutant = "unfenced")
                         /\ (stage # "frozen" \/ Mutant = "unfenced")
                      THEN write[3] ELSE root
           /\ UNCHANGED <<term,stage,listed,cursor,seen,adopted,walk>>

StartList == /\ cursor = 0 /\ listed' = root /\ cursor' = 1
             /\ UNCHANGED <<root,term,stage,write,seen,adopted,walk>>
ReadPage == /\ cursor \in Keys
            /\ seen' = Append(seen, Visible((IF Mutant = "moving_root"
                                              THEN root ELSE listed)[cursor]))
            /\ cursor' = cursor + 1
            /\ UNCHANGED <<root,term,stage,write,listed,adopted,walk>>

Freeze == /\ stage = "live" /\ stage' = "frozen" /\ term' = 1
          /\ UNCHANGED <<root,write,listed,cursor,seen,adopted,walk>>
Recover == /\ stage = "frozen" /\ Mutant # "stalled"
           /\ IF walk < 2
                 THEN /\ walk' = walk + 1 /\ stage' = stage
                      /\ adopted' = IF Mutant = "skip_reserved" /\ root[walk+1] \in {1,4}
                                    THEN adopted ELSE adopted \cup {walk+1}
                 ELSE /\ stage' = "done" /\ UNCHANGED <<adopted,walk>>
           /\ UNCHANGED <<root,term,write,listed,cursor,seen>>
Idle == UNCHANGED vars
Next == Advance \/ Prepare \/ Deliver \/ StartList \/ ReadPage \/ Freeze \/ Recover \/ Idle
Spec == Init /\ [][Next]_vars /\ WF_vars(Recover)

StablePages == \A i \in 1..Len(seen) : seen[i] = Visible(listed[i])
NoLostPublication == [][\A k \in Keys : root'[k] >= root[k]]_vars
FrozenRoot == [][stage = "frozen" => root' = root]_vars
AdoptBeforeThaw == stage = "done" => adopted = Keys
Recovers == (stage = "frozen") ~> (stage = "done")
=============================================================================
