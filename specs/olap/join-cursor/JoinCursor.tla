--------------------------- MODULE JoinCursor ---------------------------
EXTENDS Integers, Sequences

CONSTANTS Clients, Nodes, Mutant

VARIABLES cursor, requests

vars == <<cursor, requests>>
None == "none"
Active == "active"
Closed == "closed"
Page0 == <<<<1, 1>>, <<1, 2>>>>
Page1 == <<<<2, 1>>, <<2, 2>>>>
Oracle == <<Page0, Page1, <<>>>>
End == Len(Oracle)

Init ==
    /\ cursor = [state |-> None, subscriber |-> 0, owner |-> 1, term |-> 1,
                  pins |-> 0, intent |-> FALSE, versions |-> 0, spill |-> 0,
                  work |-> 0, manifested |-> 0, staged |-> 0, stageTerm |-> 0,
                  page |-> <<>>, committed |-> 0, demand |-> 0, seen |-> <<>>,
                  lost |-> FALSE, oldAccepted |-> FALSE, crossed |-> FALSE,
                  staleWrite |-> FALSE, valid |-> TRUE]
    /\ requests = [q \in Clients |-> 0]

OpenRequest(q) ==
    /\ requests[q] = 0
    /\ \E n \in Nodes : requests' = [requests EXCEPT ![q] = n]
    /\ UNCHANGED cursor

Admit(q) ==
    /\ requests[q] \in Nodes
    /\ LET allowed == requests[q] # 3 \/ Mutant = "allow_old"
       IN IF cursor.state = None /\ allowed
          THEN /\ cursor' = [cursor EXCEPT !.state = Active, !.subscriber = q,
                                         !.owner = requests[q], !.intent = TRUE,
                                         !.pins = 2, !.demand = 1,
                                         !.oldAccepted = requests[q] = 3]
               /\ requests' = [requests EXCEPT ![q] = 4]
          ELSE /\ UNCHANGED cursor
               /\ requests' = [requests EXCEPT ![q] = 5]

(* The input pair is already pinned under the common-cut invariant.
   The two manifest revisions model bounded run publication and replacement. *)
StartRun ==
    /\ cursor.state = Active
    /\ cursor.versions < 2 /\ cursor.work = 0 /\ cursor.manifested = 0
    /\ cursor' = [cursor EXCEPT !.work = 1, !.stageTerm = cursor.term]
    /\ UNCHANGED requests

StageRun ==
    /\ cursor.state = Active
    /\ cursor.work = 1 /\ cursor.stageTerm = cursor.term
    /\ cursor' = [cursor EXCEPT !.work = 0, !.manifested = cursor.versions + 1,
                             !.spill = IF Mutant = "unbounded_runs" THEN 4 ELSE @ + 1]
    /\ UNCHANGED requests

PublishRun ==
    /\ cursor.state = Active
    /\ cursor.manifested # 0
    /\ cursor.stageTerm = cursor.term \/ Mutant = "stale_publish"
    /\ cursor' = [cursor EXCEPT !.versions = cursor.manifested, !.manifested = 0,
                             !.staleWrite = @ \/ cursor.stageTerm # cursor.term,
                             !.spill = 1]
    /\ UNCHANGED requests

StartPage ==
    /\ cursor.state = Active /\ cursor.versions = 2
    /\ cursor.committed < cursor.demand /\ cursor.demand <= End
    /\ cursor.work = 0 /\ cursor.staged = 0
    /\ cursor' = [cursor EXCEPT !.work = 2, !.stageTerm = cursor.term]
    /\ UNCHANGED requests

StagePage ==
    /\ cursor.state = Active
    /\ cursor.work = 2 /\ cursor.stageTerm = cursor.term
    /\ cursor' = [cursor EXCEPT !.work = 0, !.staged = cursor.demand]
    /\ UNCHANGED requests

ProducePage(i) ==
    IF i = End THEN <<>> ELSE <<<<i, 1>>, <<i, 2>>>>

CommitPage ==
    /\ cursor.state = Active /\ cursor.staged = cursor.demand
    /\ cursor.stageTerm = cursor.term \/ Mutant = "stale_publish"
    /\ cursor' = [cursor EXCEPT !.committed = cursor.staged,
                             !.page = IF Mutant = "skip_pair" /\ cursor.staged = 2
                                      THEN <<<<2, 1>>>> ELSE ProducePage(cursor.staged),
                             !.staged = 0,
                             !.staleWrite = @ \/ cursor.stageTerm # cursor.term]
    /\ UNCHANGED requests

LoseReply ==
    /\ cursor.state = Active /\ cursor.committed = cursor.demand
    /\ cursor.demand > Len(cursor.seen) /\ ~cursor.lost
    /\ cursor' = [cursor EXCEPT !.lost = TRUE]
    /\ UNCHANGED requests

Observe(q) ==
    /\ cursor.state = Active
    /\ cursor.subscriber = q \/ Mutant = "foreign_cursor"
    /\ cursor.demand > Len(cursor.seen) /\ cursor.demand <= End
    /\ cursor.committed = cursor.demand \/ Mutant = "reply_precommit"
    /\ cursor' = [cursor EXCEPT !.seen =
          Append(@, IF Mutant = "destabilize_replay" /\ cursor.lost THEN <<>> ELSE cursor.page),
          !.crossed = @ \/ cursor.subscriber # q,
          !.valid = @ /\ cursor.committed = cursor.demand]
    /\ UNCHANGED requests

Advance ==
    /\ cursor.state = Active
    /\ cursor.demand = Len(cursor.seen)
    /\ IF cursor.demand = End
          THEN cursor' = [cursor EXCEPT !.state = Closed]
          ELSE cursor' = [cursor EXCEPT !.demand = @ + 1]
    /\ UNCHANGED requests

Takeover ==
    /\ cursor.state = Active /\ cursor.term = 1
    /\ cursor' = [cursor EXCEPT !.term = 2,
                             !.owner = IF @ = 1 THEN 2 ELSE 1]
    /\ UNCHANGED requests

DiscardStale ==
    /\ cursor.state = Active
    /\ cursor.stageTerm # cursor.term
    /\ cursor.manifested # 0 \/ cursor.staged # 0 \/ cursor.work # 0
    /\ cursor' = [cursor EXCEPT !.staged = 0, !.manifested = 0, !.work = 0,
          !.spill = IF cursor.versions = 0 THEN 0 ELSE 1]
    /\ UNCHANGED requests

Terminate ==
    /\ cursor.state = Active
    /\ cursor' = [cursor EXCEPT !.state = Closed]
    /\ UNCHANGED requests

Settle ==
    /\ cursor.state = Closed /\ cursor.work # 0
    /\ Mutant # "stuck_reader"
    /\ cursor' = [cursor EXCEPT !.work = 0]
    /\ UNCHANGED requests

Release ==
    /\ cursor.state = Closed /\ cursor.intent
    /\ cursor.work = 0 \/ Mutant = "release_running"
    /\ cursor' = [cursor EXCEPT !.pins = 0, !.spill = 0, !.intent = FALSE,
                             !.staged = 0, !.manifested = 0]
    /\ UNCHANGED requests

Drive == StartRun \/ StageRun \/ PublishRun \/ StartPage \/ StagePage \/ CommitPage
         \/ Advance \/ DiscardStale \/ Settle \/ Release
Terminal == UNCHANGED vars
Next ==
    \/ \E q \in Clients : OpenRequest(q) \/ Admit(q) \/ Observe(q)
    \/ Drive
    \/ LoseReply \/ Takeover \/ Terminate
    \/ Terminal

Spec == Init /\ [][Next]_vars /\ WF_vars(Drive)

TypeOK ==
    /\ cursor.state \in {None, Active, Closed}
    /\ cursor.committed \in 0..End /\ cursor.demand \in 0..End
    /\ cursor.work \in 0..2 /\ cursor.spill \in 0..4
    /\ cursor.pins \in {0, 2}
    /\ Len(cursor.seen) <= End

(* OLAP-G06 / sequence and duplicate continuation. *)
ExactPrefix == \A i \in 1..Len(cursor.seen) : cursor.seen[i] = Oracle[i]
CommitBeforeReply == cursor.valid
BoundCaller == ~cursor.crossed
CompatibleOwner == ~cursor.oldAccepted

(* OLAP-G07 / authority, pin and spill lifetimes. *)
CurrentPublication == ~cursor.staleWrite
SafeHold == cursor.work # 0 => cursor.intent /\ cursor.pins = 2
BoundedSpill == cursor.spill <= 2
ReclaimedAfterClose == (cursor.state = Closed) ~> ~cursor.intent

=============================================================================
