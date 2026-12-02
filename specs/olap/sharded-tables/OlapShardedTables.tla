-------------------------- MODULE OlapShardedTables --------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Nil, Mutant, Readers, SecondTargets

Names == {"main", "other"}
Main == <<"main", 1>>
Replacement == <<"main", 2>>
Other == <<"other", 1>>
Tables == {Main, Replacement, Other}
Requests == 1..2
Targets(r) == IF r = 1 THEN {"main"} ELSE SecondTargets
InitialFile(t) == <<t, 0, 0>>
Part(t, r, k) == <<t, r, k>>
WriteFiles(t, r) == {Part(t, r, 1), Part(t, r, 2)}
FileKeys == {InitialFile(t) : t \in Tables}
            \cup {Part(t, r, k) : t \in Tables, r \in Requests, k \in 1..2}
Prefix(t) == {f \in FileKeys : f[1] = t}
NewHead(t) == [phase |-> "open", rev |-> 0, files |-> {InitialFile(t)}]

ASSUME /\ SecondTargets \subseteq Names /\ SecondTargets # {}
       /\ Readers # {}

VARIABLES names, heads, files, decisions, tombstones, writes, reads, service, observed

vars == <<names, heads, files, decisions, tombstones, writes, reads, service, observed>>

Init ==
    /\ names = [n \in Names |-> <<n, 1>>]
    /\ heads = [t \in Tables |-> IF t = Replacement THEN Nil ELSE NewHead(t)]
    /\ files = {InitialFile(Main), InitialFile(Other)}
    /\ decisions = [r \in Requests |-> Nil]
    /\ tombstones = {}
    /\ writes = [r \in Requests |-> Nil]
    /\ reads = [p \in Readers |-> Nil]
    /\ service = [online |-> TRUE, crashed |-> FALSE, swept |-> {}]
    /\ observed = [timedOut |-> Nil, lost |-> Nil, replays |-> {},
                   timeoutSafe |-> TRUE, replaySafe |-> TRUE]

Open(t) == IF t \in Tables THEN heads[t] # Nil /\ heads[t].phase = "open" ELSE FALSE
Sealed(t) == IF heads[t] = Nil THEN FALSE ELSE heads[t].phase = "sealed"
Released(t) == heads[t] # Nil /\ names[t[1]] # t
Pins(t) == {p \in Readers : IF reads[p] = Nil THEN FALSE
                             ELSE reads[p].table = t /\ reads[p].pinned}
InPhase(r, phase) == IF writes[r] = Nil THEN FALSE ELSE writes[r].phase = phase

\* OLAP-G01/G02. An admitted request carries a durable UUID binding. The first
\* file can already exist when its other PUT is queued. Only a head CAS
\* publishes the candidate and decision. The CAS includes that UUID's revision.
PrepareWrite(r, n) ==
    LET t == names[n] IN
    /\ writes[r] = Nil
    /\ Open(t)
    /\ writes' = [writes EXCEPT ![r] =
          [table |-> t, base |-> heads[t].rev, baseFiles |-> heads[t].files,
           phase |-> "prepared"]]
    /\ files' = files \cup {Part(t, r, 1)}
    /\ UNCHANGED <<names, heads, decisions, tombstones, reads, service, observed>>

SendPartPut(r) ==
    /\ InPhase(r, "prepared")
    /\ writes' = [writes EXCEPT ![r].phase = "uploading"]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, reads, service, observed>>

DeliverPartPut(r) ==
    /\ InPhase(r, "uploading")
    /\ files' = files \cup {Part(writes[r].table, r, 2)}
    /\ writes' = [writes EXCEPT ![r].phase = "ready"]
    /\ UNCHANGED <<names, heads, decisions, tombstones, reads, service, observed>>

SubmitHeadCAS(r) ==
    /\ InPhase(r, "ready") \/ (Mutant = "submit_partial" /\ InPhase(r, "prepared"))
    /\ writes' = [writes EXCEPT ![r].phase = "pending"]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, reads, service, observed>>

ApplyHeadCAS(r) ==
    LET w == writes[r]
        t == w.table
    IN
    /\ InPhase(r, "pending")
    /\ (Open(t) /\ (w.base = heads[t].rev \/ Mutant = "ignore_cas"))
       \/ (Sealed(t) /\ Mutant = "publish_sealed")
    /\ heads' = [heads EXCEPT ![t].rev = @ + 1,
                              ![t].files = w.baseFiles \cup WriteFiles(t, r)]
    /\ decisions' = [decisions EXCEPT ![r] =
          [table |-> t, body |-> "original", revision |-> heads'[t].rev]]
    /\ writes' = [writes EXCEPT ![r].phase = "committed"]
    /\ UNCHANGED <<names, files, tombstones, reads, service, observed>>

RebaseWrite(r) ==
    LET t == writes[r].table IN
    /\ InPhase(r, "pending")
    /\ Open(t)
    /\ writes[r].base # heads[t].rev
    /\ writes' = [writes EXCEPT ![r].base = heads[t].rev,
                                ![r].baseFiles = heads[t].files,
                                ![r].phase = "ready"]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, reads, service, observed>>

RejectSealedWrite(r) ==
    /\ InPhase(r, "pending")
    /\ Sealed(writes[r].table)
    /\ writes' = [writes EXCEPT ![r].phase = "rejected"]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, reads, service, observed>>

\* OLAP-G03/G05. An unresolved timeout is not a terminal decision. Exact
\* retries locate the original UUID before consulting the reusable name.
Lookup(r, t, body) ==
    LET d == decisions[r] IN
    IF d = Nil THEN "unknown"
    ELSE IF d.table # t THEN "unknown"
    ELSE IF d.body # body THEN "conflict"
    ELSE d

Timeout(r) ==
    /\ InPhase(r, "pending")
    /\ observed.timedOut = Nil
    /\ LET answer == IF Mutant = "timeout_rejects" THEN "not_applied"
                     ELSE Lookup(r, writes[r].table, "original")
       IN observed' = [observed EXCEPT !.timedOut = r, !.timeoutSafe = answer = "unknown"]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, service>>

LoseReply(r) ==
    /\ InPhase(r, "committed")
    /\ observed.lost = Nil
    /\ observed' = [observed EXCEPT !.lost = r]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, service>>

ReplayDecision(r, reason) ==
    LET t == writes[r].table
        route == IF Mutant = "replay_by_name" THEN names[t[1]] ELSE t
        expected == decisions[r]
    IN
    /\ InPhase(r, "committed")
    /\ <<r, reason>> \notin observed.replays
    /\ observed' = [observed EXCEPT !.replays = @ \cup {<<r, reason>>},
                     !.replaySafe = @ /\ Lookup(r, route, "original") = expected
                                      /\ Lookup(r, route, "different") = "conflict"]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, service>>

RecoverLostReply(r) == observed.lost = r /\ ReplayDecision(r, "lost")

ReplayAfterRecreate(r) ==
    /\ InPhase(r, "committed")
    /\ writes[r].table = Main
    /\ names["main"] = Replacement
    /\ files \cap Prefix(Main) = {}
    /\ ReplayDecision(r, "recreated")

\* OLAP-G04. The sealing CAS invalidates the captured revision and closes
\* pin admission. The marker is durable before name release. Retry operates
\* on the UUID and the release CAS compares the name's current UUID.
SealHead ==
    /\ service.online
    /\ Open(Main)
    /\ heads' = [heads EXCEPT ![Main].phase = "sealed", ![Main].rev = @ + 1]
    /\ UNCHANGED <<names, files, decisions, tombstones, writes, reads, service, observed>>

PersistTombstone ==
    /\ service.online /\ Sealed(Main)
    /\ Main \notin tombstones
    /\ Mutant # "skip_tombstone"
    /\ tombstones' = tombstones \cup {Main}
    /\ UNCHANGED <<names, heads, files, decisions, writes, reads, service, observed>>

ReleaseName ==
    /\ service.online /\ names["main"] = Main
    /\ Main \in tombstones \/ Mutant = "release_unsealed"
    /\ names' = [names EXCEPT !["main"] = Nil]
    /\ UNCHANGED <<heads, files, decisions, tombstones, writes, reads, service, observed>>

Recreate ==
    LET t == IF Mutant = "reuse_uuid" THEN Main ELSE Replacement IN
    /\ names["main"] = Nil /\ heads[Replacement] = Nil
    /\ names' = [names EXCEPT !["main"] = t]
    /\ heads' = [heads EXCEPT ![t] = NewHead(t)]
    /\ files' = files \cup {InitialFile(t)}
    /\ UNCHANGED <<decisions, tombstones, writes, reads, service, observed>>

\* OLAP-STR-G01. Name resolution is speculative. Register the exact head
\* snapshot at the UUID authority before GET. A successful pin survives DROP
\* until the holder finishes or cancels before data access.
ResolveSnapshot(p) ==
    LET t == names["main"] IN
    /\ reads[p] = Nil
    /\ Open(t)
    /\ reads' = [reads EXCEPT ![p] =
          [table |-> t, rev |-> heads[t].rev, files |-> heads[t].files,
           pinned |-> FALSE, phase |-> "selected"]]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, service, observed>>

PinSnapshot(p) ==
    LET s == reads[p] IN
    /\ s # Nil /\ s.phase = "selected" /\ ~s.pinned
    /\ (Open(s.table) /\ s.rev = heads[s.table].rev) \/ Mutant = "unchecked_pin"
    /\ reads' = [reads EXCEPT ![p].pinned = TRUE]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, service, observed>>

ReadSnapshot(p) ==
    LET s == reads[p] IN
    /\ s # Nil /\ s.phase = "selected"
    /\ s.pinned \/ Mutant = "get_before_pin"
    /\ reads' = [reads EXCEPT ![p].phase = "reading"]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, service, observed>>

CloseSnapshot(p) ==
    /\ reads[p] # Nil /\ reads[p].phase # "closed"
    /\ reads' = [reads EXCEPT ![p].phase = "closed", ![p].pinned = FALSE]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, service, observed>>

\* The scanner rereads durable tombstones after a crash. A sweep can run
\* while an already authorized PUT is in flight, then run again after it
\* lands. The marker and decision metadata are outside the swept prefix.
Sweep ==
    /\ service.online /\ Main \in tombstones /\ Released(Main)
    /\ Pins(Main) = {} \/ Mutant = "sweep_pinned"
    /\ files \cap Prefix(Main) # {}
    /\ Mutant # "one_sweep" \/ Main \notin service.swept
    /\ files' = files \ Prefix(Main)
    /\ tombstones' = IF Mutant = "sweep_tombstone" THEN tombstones \ {Main} ELSE tombstones
    /\ service' = [service EXCEPT !.swept = @ \cup {Main}]
    /\ UNCHANGED <<names, heads, decisions, writes, reads, observed>>

CrashMaintenance ==
    /\ ~service.crashed
    /\ service' = [service EXCEPT !.online = FALSE, !.crashed = TRUE]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, observed>>

RestartMaintenance ==
    /\ ~service.online
    /\ service' = [service EXCEPT !.online = TRUE]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, observed>>

Next ==
    \/ \E r \in Requests : \E n \in Targets(r) : PrepareWrite(r, n)
    \/ \E r \in Requests :
           \/ SendPartPut(r) \/ DeliverPartPut(r) \/ SubmitHeadCAS(r)
           \/ ApplyHeadCAS(r) \/ RebaseWrite(r) \/ RejectSealedWrite(r)
           \/ Timeout(r) \/ LoseReply(r) \/ RecoverLostReply(r) \/ ReplayAfterRecreate(r)
    \/ SealHead \/ PersistTombstone \/ ReleaseName \/ Recreate
    \/ \E p \in Readers : ResolveSnapshot(p) \/ PinSnapshot(p) \/ ReadSnapshot(p) \/ CloseSnapshot(p)
    \/ Sweep \/ CrashMaintenance \/ RestartMaintenance
    \/ UNCHANGED vars

Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(RestartMaintenance)
    /\ WF_vars(PersistTombstone) /\ WF_vars(ReleaseName) /\ WF_vars(Sweep)
    /\ \A r \in Requests : WF_vars(SendPartPut(r)) /\ WF_vars(DeliverPartPut(r))

TypeOK ==
    /\ names \in [Names -> Tables \cup {Nil}]
    /\ heads \in [Tables -> {Nil} \cup
                  [phase : {"open", "sealed"}, rev : 0..3, files : SUBSET FileKeys]]
    /\ files \subseteq FileKeys /\ tombstones \subseteq Tables
    /\ decisions \in [Requests -> {Nil} \cup
                      [table : Tables, body : {"original"}, revision : 1..3]]
    /\ writes \in [Requests -> {Nil} \cup
                   [table : Tables, base : 0..3, baseFiles : SUBSET FileKeys,
                    phase : {"prepared", "uploading", "ready", "pending", "committed", "rejected"}]]
    /\ reads \in [Readers -> {Nil} \cup
                  [table : Tables, rev : 0..3, files : SUBSET FileKeys,
                   pinned : BOOLEAN, phase : {"selected", "reading", "closed"}]]
    /\ service \in [online : BOOLEAN, crashed : BOOLEAN, swept : SUBSET Tables]
    /\ observed \in [timedOut : Requests \cup {Nil}, lost : Requests \cup {Nil},
                     replays : SUBSET (Requests \X {"lost", "recreated"}),
                     timeoutSafe : BOOLEAN, replaySafe : BOOLEAN]

VisibleFilesExist == \A t \in Tables : Open(t) => heads[t].files \subseteq files
PublishedDecisionsVisible ==
    \A r \in Requests :
        LET d == decisions[r] IN
        IF d = Nil THEN TRUE ELSE Open(d.table) => WriteFiles(d.table, r) \subseteq heads[d.table].files

TimeoutIsUnknown == observed.timeoutSafe
ReplayIsExact == observed.replaySafe
ReleasedHeadIsSealed == \A t \in Tables : Released(t) => Sealed(t)
ReleasedHasMarker == \A t \in Tables : Released(t) => t \in tombstones
ReadRequiresPin == \A p \in Readers : reads[p] # Nil /\ reads[p].phase = "reading" => reads[p].pinned
PinnedFilesExist == \A t \in Tables : \A p \in Pins(t) : reads[p].files \subseteq files

FreshNameBinding ==
    \A n \in Names :
        (names'[n] # Nil /\ names'[n] # names[n]) => heads[names'[n]] = Nil
FreshGeneration == [][FreshNameBinding]_vars

CommitFromOpenHead ==
    \A r \in Requests :
        decisions'[r] # decisions[r] => Open(decisions'[r].table)
SealFencesPublication == [][CommitFromOpenHead]_vars

PinFromCurrentHead ==
    \A p \in Readers :
        (reads'[p] # Nil /\ reads'[p].pinned /\ reads'[p] # reads[p]) =>
            LET s == reads'[p] IN
            IF reads[p] # Nil /\ reads[p].pinned THEN TRUE
            ELSE /\ Open(s.table) /\ s.rev = heads[s.table].rev /\ s.files = heads[s.table].files
PinLinearizes == [][PinFromCurrentHead]_vars

DropCompletes == Sealed(Main) ~> Released(Main)
CanStillUpload(t) ==
    \E r \in Requests :
        (InPhase(r, "prepared") \/ InPhase(r, "uploading")) /\ writes[r].table = t
RetiredPrefixDrains ==
    (Released(Main) /\ Pins(Main) = {}) ~>
    (files \cap Prefix(Main) = {} /\ ~CanStillUpload(Main))
=============================================================================
