-------------------------- MODULE OlapShardedTables --------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Nil, Mutant, Readers, SecondTargets, FenceMain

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
NewHead(t) == [phase |-> "open", rev |-> 0, term |-> 0, files |-> {InitialFile(t)}]
ClosedRead == [table |-> Nil, rev |-> 0, files |-> {}, pinned |-> FALSE, phase |-> "closed"]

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
    /\ observed = [bound |-> {Main, Other}, timedOut |-> FALSE, lost |-> Nil,
                   timeoutSafe |-> TRUE, replaySafe |-> TRUE]

Open(t) == IF t \in Tables THEN heads[t] # Nil /\ heads[t].phase = "open" ELSE FALSE
Sealed(t) == IF heads[t] = Nil THEN FALSE ELSE heads[t].phase = "sealed"
PeerRevision(t) == heads[IF t = Other THEN Main ELSE Other].rev
\* The cross-table CAS mutant alone carries the unrelated token.
CapturePeerRevision(t) == IF Mutant = "cross_table_cas" THEN PeerRevision(t) ELSE 0
NameReleased(t) == names[t[1]] # t
Released(t) == t \in observed.bound /\ NameReleased(t)
Pins(t) == {p \in Readers : IF reads[p] = Nil THEN FALSE
                             ELSE reads[p].table = t /\ reads[p].pinned}
InPhase(r, phase) == IF writes[r] = Nil THEN FALSE ELSE writes[r].phase = phase
SettledWrite(w, phase) ==
    [w EXCEPT !.phase = phase, !.base = 0, !.peerBase = 0, !.baseFiles = {}]

\* OLAP-G01/G02/G05. Conditional create binds a request to one UUID, body,
\* and admission term. Preparation and eventual CAS reuse this binding.
BindWrite(r, n) ==
    LET t == names[n] IN
    /\ writes[r] = Nil
    /\ Open(t)
    /\ writes' = [writes EXCEPT ![r] =
          [table |-> t, body |-> "original", term |-> heads[t].term,
           base |-> 0, peerBase |-> 0, baseFiles |-> {}, phase |-> "bound"]]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, reads, service, observed>>

PrepareWrite(r) ==
    LET w == writes[r]
        t == w.table
    IN
    /\ InPhase(r, "bound")
    /\ Open(t) /\ w.term = heads[t].term
    /\ writes' = [writes EXCEPT ![r].base = heads[t].rev,
                                ![r].peerBase = CapturePeerRevision(t),
                                ![r].baseFiles = heads[t].files,
                                ![r].phase = "prepared"]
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
    /\ (Open(t) /\ (w.base = heads[t].rev \/ Mutant = "ignore_cas")
                /\ (Mutant # "cross_table_cas" \/ w.peerBase = PeerRevision(t)))
       \/ (Sealed(t) /\ Mutant = "publish_sealed")
    /\ heads' = [heads EXCEPT ![t].rev = @ + 1,
                              ![t].files = w.baseFiles \cup WriteFiles(t, r)]
    /\ decisions' = IF Mutant = "omit_decision" THEN decisions
                    ELSE [decisions EXCEPT ![r] =
                           [table |-> t, body |-> w.body, revision |-> heads'[t].rev]]
    /\ writes' = [writes EXCEPT ![r] = SettledWrite(w, "committed")]
    /\ UNCHANGED <<names, files, tombstones, reads, service, observed>>

RebaseWrite(r) ==
    LET t == writes[r].table IN
    /\ InPhase(r, "pending")
    /\ Open(t)
    /\ writes[r].term = heads[t].term \/ Mutant = "rebase_obsolete_writer"
    /\ writes[r].base # heads[t].rev
       \/ (Mutant = "cross_table_cas" /\ writes[r].peerBase # PeerRevision(t))
    /\ writes' = [writes EXCEPT ![r].base = heads[t].rev,
                                ![r].peerBase = CapturePeerRevision(t),
                                ![r].baseFiles = heads[t].files,
                                ![r].phase = IF Mutant = "no_rebase" THEN "stalled" ELSE "ready"]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, reads, service, observed>>

RejectBlockedWrite(r) ==
    LET w == writes[r] IN
    /\ InPhase(r, "bound") \/ InPhase(r, "pending")
    /\ Sealed(w.table) \/ w.term # heads[w.table].term
    /\ writes' = [writes EXCEPT ![r] = SettledWrite(@, "rejected")]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, reads, service, observed>>

\* OLAP-G03/G05. Retries locate the original UUID before consulting the
\* reusable name. Absence from a sealed head proves a pending CAS lost.
Answer(kind, decision) == [kind |-> kind, decision |-> decision]

UndecidedOutcome(w) ==
    IF w.term # heads[w.table].term THEN "fenced"
    ELSE IF Sealed(w.table) THEN "sealed" ELSE "unknown"

Lookup(r, t, body) ==
    LET d == decisions[r] IN
    IF writes[r].table # t THEN Answer("unknown", Nil)
    ELSE IF body # writes[r].body THEN Answer("conflict", Nil)
    ELSE IF d # Nil THEN Answer("committed", d)
    ELSE Answer(UndecidedOutcome(writes[r]), Nil)

Timeout(r) ==
    /\ InPhase(r, "pending")
    /\ ~observed.timedOut
    /\ LET t == writes[r].table
           answer == IF Mutant = "timeout_rejects" THEN Answer("not_applied", Nil)
                     ELSE Lookup(r, t, "original")
       IN observed' = [observed EXCEPT !.timedOut = TRUE,
                         !.timeoutSafe = answer.kind = "unknown"
                                      \/ (answer.kind = "sealed" /\ Sealed(t))
                                      \/ (answer.kind = "fenced" /\ writes[r].term # heads[t].term)]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, service>>

LoseReply(r) ==
    /\ InPhase(r, "committed")
    /\ observed.lost = Nil
    /\ observed' = [observed EXCEPT !.lost = r]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, service>>

ReplayDecision(r) ==
    LET t == writes[r].table
        route == IF Mutant = "replay_by_name" THEN names[t[1]] ELSE t
        expected == IF InPhase(r, "committed") THEN Answer("committed", decisions[r])
                    ELSE Answer(UndecidedOutcome(writes[r]), Nil)
    IN
    /\ observed' = [observed EXCEPT !.replaySafe = @ /\ Lookup(r, route, "original") = expected
                                      /\ Lookup(r, route, "different") = Answer("conflict", Nil)]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, service>>

RecoverLostReply(r) == service.online /\ observed.lost = r /\ ReplayDecision(r)

ReplayAfterRecreate(r) ==
    /\ InPhase(r, "committed") \/ InPhase(r, "rejected")
    /\ writes[r].table = Main
    /\ names["main"] = Replacement
    /\ files \cap Prefix(Main) = {}
    /\ ReplayDecision(r)

\* OLAP-G04. A representative per-table takeover CAS invalidates the
\* previous revision. Rebase must still respect the immutable admission term.
FenceHead ==
    /\ FenceMain /\ Open(Main) /\ heads[Main].term = 0
    /\ heads' = [heads EXCEPT ![Main].term = 1, ![Main].rev = @ + 1]
    /\ UNCHANGED <<names, files, decisions, tombstones, writes, reads, service, observed>>

\* The sealing CAS invalidates the captured revision and closes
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

\* The UUID's head and initial data exist before the empty-name CAS.
ProvisionReplacement ==
    /\ names["main"] = Nil /\ heads[Replacement] = Nil
    /\ heads' = [heads EXCEPT ![Replacement] = NewHead(Replacement)]
    /\ files' = files \cup {InitialFile(Replacement)}
    /\ UNCHANGED <<names, decisions, tombstones, writes, reads, service, observed>>

Recreate ==
    LET t == IF Mutant = "reuse_uuid" THEN Main ELSE Replacement IN
    /\ names["main"] = Nil /\ heads[Replacement] # Nil
    /\ names' = [names EXCEPT !["main"] = t]
    /\ observed' = [observed EXCEPT !.bound = @ \cup {t}]
    /\ UNCHANGED <<heads, files, decisions, tombstones, writes, reads, service>>

ReplayDrop ==
    /\ service.online /\ NameReleased(Main) /\ Main \in tombstones
    /\ names["main"] = Replacement
    /\ names' = IF Mutant = "retry_drop_by_name" THEN [names EXCEPT !["main"] = Nil] ELSE names
    /\ UNCHANGED <<heads, files, decisions, tombstones, writes, reads, service, observed>>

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
    /\ reads' = [reads EXCEPT ![p] = ClosedRead]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, service, observed>>

\* The scanner rereads durable tombstones after a crash. A sweep can run
\* while an already authorized PUT is in flight, then run again after it
\* lands. The marker and decision metadata are outside the swept prefix.
Sweep ==
    /\ service.online /\ Main \in tombstones /\ NameReleased(Main)
    /\ Pins(Main) = {} \/ Mutant = "sweep_pinned"
    /\ files \cap Prefix(Main) # {}
    /\ Mutant # "one_sweep" \/ Main \notin service.swept
    /\ files' = IF Mutant = "sweep_by_name" THEN {f \in files : f[1][1] # "main"}
                ELSE files \ Prefix(Main)
    /\ tombstones' = IF Mutant = "sweep_tombstone" THEN tombstones \ {Main} ELSE tombstones
    /\ service' = [service EXCEPT !.swept = @ \cup {Main}]
    /\ UNCHANGED <<names, heads, decisions, writes, reads, observed>>

FirstSweep == Main \notin service.swept /\ Sweep
RepeatSweep == Main \in service.swept /\ Sweep

CrashMaintenance ==
    /\ ~service.crashed
    /\ service' = [service EXCEPT !.online = FALSE, !.crashed = TRUE]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, observed>>

RestartMaintenance ==
    /\ ~service.online
    /\ service' = [service EXCEPT !.online = TRUE]
    /\ UNCHANGED <<names, heads, files, decisions, tombstones, writes, reads, observed>>

WaitForClient ==
    /\ service.online
    /\ \A r \in Requests : ~InPhase(r, "pending") /\ ~InPhase(r, "uploading")
    /\ UNCHANGED vars

Next ==
    \/ \E r \in Requests : \E n \in Targets(r) : BindWrite(r, n)
    \/ \E r \in Requests :
           \/ PrepareWrite(r) \/ SendPartPut(r) \/ DeliverPartPut(r) \/ SubmitHeadCAS(r)
           \/ ApplyHeadCAS(r) \/ RebaseWrite(r) \/ RejectBlockedWrite(r)
           \/ Timeout(r) \/ LoseReply(r) \/ RecoverLostReply(r) \/ ReplayAfterRecreate(r)
    \/ FenceHead \/ SealHead \/ PersistTombstone \/ ReleaseName
    \/ ProvisionReplacement \/ Recreate \/ ReplayDrop
    \/ \E p \in Readers : ResolveSnapshot(p) \/ PinSnapshot(p) \/ ReadSnapshot(p) \/ CloseSnapshot(p)
    \/ FirstSweep \/ RepeatSweep \/ CrashMaintenance \/ RestartMaintenance
    \/ WaitForClient

DriveWrite(r) ==
    \/ PrepareWrite(r) \/ SendPartPut(r) \/ SubmitHeadCAS(r)
    \/ ApplyHeadCAS(r) \/ RebaseWrite(r) \/ RejectBlockedWrite(r)

Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(RestartMaintenance)
    /\ WF_vars(PersistTombstone) /\ WF_vars(ReleaseName) /\ WF_vars(Sweep)
    /\ \A r \in Requests : WF_vars(DriveWrite(r)) /\ WF_vars(DeliverPartPut(r))

TypeOK ==
    /\ names \in [Names -> Tables \cup {Nil}]
    /\ heads \in [Tables -> {Nil} \cup
                  [phase : {"open", "sealed"}, rev : 0..4, term : 0..1, files : SUBSET FileKeys]]
    /\ files \subseteq FileKeys /\ tombstones \subseteq Tables
    /\ decisions \in [Requests -> {Nil} \cup
                      [table : Tables, body : {"original"}, revision : 1..4]]
    /\ writes \in [Requests -> {Nil} \cup
                   [table : Tables, body : {"original"}, term : 0..1, base : 0..4, peerBase : 0..4,
                    baseFiles : SUBSET FileKeys,
                    phase : {"bound", "prepared", "uploading", "ready", "pending",
                             "committed", "rejected", "stalled"}]]
    /\ reads \in [Readers -> {Nil, ClosedRead} \cup
                  [table : Tables, rev : 0..4, files : SUBSET FileKeys,
                   pinned : BOOLEAN, phase : {"selected", "reading"}]]
    /\ service \in [online : BOOLEAN, crashed : BOOLEAN, swept : SUBSET Tables]
    /\ observed \in [bound : SUBSET Tables, timedOut : BOOLEAN, lost : Requests \cup {Nil},
                     timeoutSafe : BOOLEAN, replaySafe : BOOLEAN]

VisibleFilesExist == \A t \in Tables : Open(t) => heads[t].files \subseteq files
PublishedDecisionsVisible ==
    \A r \in Requests :
        LET d == decisions[r] IN
        IF d = Nil THEN TRUE ELSE Open(d.table) => WriteFiles(d.table, r) \subseteq heads[d.table].files

CommittedDecisionReachable ==
    \A r \in Requests :
        LET d == decisions[r] IN
        /\ (InPhase(r, "committed") <=> d # Nil)
        /\ IF d = Nil THEN TRUE ELSE d.table = writes[r].table /\ d.body = writes[r].body

TimeoutNeedsProof == observed.timeoutSafe
ReplayIsExact == observed.replaySafe
ReleasedHeadIsSealed == \A t \in Tables : Released(t) => Sealed(t)
ReleasedHasMarker == \A t \in Tables : Released(t) => t \in tombstones
ReadRequiresPin == \A p \in Readers : reads[p] # Nil /\ reads[p].phase = "reading" => reads[p].pinned
PinnedFilesExist == \A t \in Tables : \A p \in Pins(t) : reads[p].files \subseteq files

FreshNameBinding ==
    \A n \in Names :
        (names'[n] # Nil /\ names'[n] # names[n]) => names'[n] \notin observed.bound
FreshGeneration == [][FreshNameBinding]_vars

CommitFromOpenHead ==
    \A r \in Requests :
        decisions'[r] # decisions[r] => Open(decisions'[r].table)
SealFencesPublication == [][CommitFromOpenHead]_vars

CommitFromCurrentTerm ==
    \A r \in Requests :
        decisions'[r] # decisions[r] => writes[r].term = heads[decisions'[r].table].term
TermFencesPublication == [][CommitFromCurrentTerm]_vars

RebaseOnOwnConflict ==
    \A r \in Requests :
        (InPhase(r, "pending") /\ InPhase(r, "ready")') =>
            LET w == writes[r] IN w.base # heads[w.table].rev
TableLocalCAS == [][RebaseOnOwnConflict]_vars

PinFromCurrentHead ==
    \A p \in Readers :
        (reads'[p] # Nil /\ reads'[p].pinned /\ reads'[p] # reads[p]) =>
            LET s == reads'[p] IN
            IF reads[p] # Nil /\ reads[p].pinned THEN TRUE
            ELSE /\ Open(s.table) /\ s.rev = heads[s.table].rev /\ s.files = heads[s.table].files
PinLinearizes == [][PinFromCurrentHead]_vars

DropCompletes == Sealed(Main) ~> Released(Main)
WritesSettle ==
    \A r \in Requests :
        (writes[r] # Nil) ~> (InPhase(r, "committed") \/ InPhase(r, "rejected"))
CanStillUpload(t) ==
    \E r \in Requests :
        (InPhase(r, "prepared") \/ InPhase(r, "uploading")) /\ writes[r].table = t
RetiredPrefixDrains ==
    (Released(Main) /\ Pins(Main) = {}) ~>
    (files \cap Prefix(Main) = {} /\ ~CanStillUpload(Main))
=============================================================================
