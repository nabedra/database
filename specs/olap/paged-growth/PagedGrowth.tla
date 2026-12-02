----------------------------- MODULE PagedGrowth -----------------------------
EXTENDS Naturals, Sequences
CONSTANT Mutant
VARIABLES root, total, captured, pos, found, partial, received, done, opened, wire
vars == <<root,total,captured,pos,found,partial,received,done,opened,wire>>

RECURSIVE Digits(_), Value(_), Sum(_)
Digits(n) == IF n < 2 THEN <<n>> ELSE <<n % 2>> \o Digits(n \div 2)
Value(s) == IF Len(s) = 0 THEN 0 ELSE Head(s) + 2 * Value(Tail(s))
Sum(s) == IF Len(s) = 0 THEN 0 ELSE Head(s) + Sum(Tail(s))

Init == /\ root = <<>> /\ total = <<0>> /\ captured = <<>>
        /\ pos = 0 /\ found = <<>> /\ partial = 0 /\ received = FALSE
        /\ done = FALSE /\ opened = FALSE /\ wire = <<0>>

\* Publishing a new root preserves earlier immutable roots held by readers.
AppendShard ==
    /\ Len(root) < 4
    /\ \E rows \in 1..2 :
         /\ root' = Append(root, rows)
         /\ LET n == Value(total) + rows
            IN total' = Digits(IF Mutant = "truncate_total" THEN n % 2 ELSE n)
    /\ UNCHANGED <<captured,pos,found,partial,received,done,opened,wire>>

Open ==
    /\ ~opened /\ opened' = TRUE /\ captured' = root
    /\ UNCHANGED <<root,total,pos,found,partial,received,done,wire>>

\* One work item per leaf, identified by its key in the captured root.
ReadLeaf ==
    /\ opened /\ ~done /\ ~received
    /\ LET source == IF Mutant = "moving_root" THEN root ELSE captured
       IN /\ pos < Len(source)
          /\ partial' = source[pos + 1]
    /\ received' = TRUE
    /\ UNCHANGED <<root,total,captured,pos,found,done,opened,wire>>

Accept ==
    /\ received /\ (Mutant # "stalled" \/ pos = 0)
    /\ found' = Append(found,partial) /\ pos' = pos + 1
    /\ received' = FALSE /\ partial' = 0
    /\ UNCHANGED <<root,total,captured,done,opened,wire>>

\* A duplicated reply for an already acknowledged leaf must be a no-op.
Duplicate ==
    /\ opened /\ ~done /\ pos > 0
    /\ found' = IF Mutant = "duplicate" THEN Append(found,found[pos]) ELSE found
    /\ UNCHANGED <<root,total,captured,pos,partial,received,done,opened,wire>>

Finish ==
    /\ opened /\ ~done /\ ~received /\ pos = Len(captured)
    /\ done' = TRUE
    /\ wire' = Digits(IF Mutant = "narrow_wire" THEN Sum(found) % 2 ELSE Sum(found))
    /\ UNCHANGED <<root,total,captured,pos,found,partial,received,opened>>

Next == AppendShard \/ Open \/ ReadLeaf \/ Accept \/ Duplicate \/ Finish
Spec == Init /\ [][Next]_vars /\ WF_vars(ReadLeaf) /\ WF_vars(Accept) /\ WF_vars(Finish)

ExactSummary == total = Digits(Sum(root))
PinnedRead == received => pos < Len(captured)
ExactPrefix == found = SubSeq(captured,1,pos)
\* The wire contract represents every natural exactly. A low-limb transport
\* models rounding or narrowing at a serialization boundary.
ExactOutput == done => Value(wire) = Sum(captured)
Terminates == opened ~> done
=============================================================================
