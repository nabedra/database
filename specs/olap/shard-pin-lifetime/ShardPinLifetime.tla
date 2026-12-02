-------------------------- MODULE ShardPinLifetime --------------------------
EXTENDS Integers

CONSTANTS Deadline, PeerSkew, Mutant

\* Normalize the absolute deadline to a small value. Each comparison peer
\* independently ranges over the full clock error budget in seconds.
Offsets == (-PeerSkew)..PeerSkew
LastTick == Deadline + 3 * PeerSkew + 1
Stages == {"live", "sealed", "unbound", "recreated"}
Generations == {"original", "replacement"}

VARIABLES now, offsets, term, table, data, pin, activity, open, replica,
          prefetch, query
vars == <<now, offsets, term, table, data, pin, activity, open, replica,
          prefetch, query>>

Init ==
    /\ now = 0
    /\ offsets \in [ {"reader", "sweeper"} -> Offsets ]
    /\ term = 1
    /\ table = "live"
    /\ data = {"original"}
    /\ pin = [state |-> "absent", expires |-> 0]
    /\ activity = "absent"
    /\ open = "idle"
    /\ replica = FALSE
    /\ prefetch = [phase |-> "idle", owner |-> 0]
    /\ query = "idle"

ReaderClock == now + offsets["reader"]
SweeperClock == now + offsets["sweeper"]
BeforeCutoff == ReaderClock < pin.expires
SweepCutoff == pin.expires + 2 * PeerSkew
HandleSeen == open \in {"accepted", "reopened"}

\* Admission and DROP are ordered through the original generation's head.
\* The hard deadline survives even a crash before any stream state replicates.
AcquireStreamPin ==
    /\ pin.state = "absent"
    /\ term = 1
    /\ table = "live" \/ Mutant = "admit_after_drop"
    /\ ReaderClock < Deadline
    /\ pin' = [state |-> "held", expires |-> Deadline]
    /\ open' = "local"
    /\ UNCHANGED <<now, offsets, term, table, data, activity, replica, prefetch, query>>

ReplicateOpen ==
    /\ open = "local"
    /\ ~replica
    /\ term = 1
    /\ BeforeCutoff
    /\ replica' = TRUE
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, prefetch, query>>

CrashAdmission ==
    /\ open = "local"
    /\ ~replica
    /\ open' = "crashed"
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, replica, prefetch, query>>

QueueOpenReply ==
    /\ open = "local"
    /\ replica \/ Mutant = "reply_before_replication"
    /\ term = 1
    /\ BeforeCutoff
    /\ open' = "in_flight"
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, replica, prefetch, query>>

Takeover ==
    /\ term = 1
    /\ pin.state # "absent"
    /\ term' = 2
    /\ UNCHANGED <<now, offsets, table, data, pin, activity, open, replica, prefetch, query>>

AcceptOpenReply ==
    /\ open = "in_flight"
    /\ term = 1 \/ Mutant = "accept_old_open_reply"
    /\ BeforeCutoff \/ Mutant = "accept_expired_open_reply"
    /\ pin.state = "held"
    /\ activity # "terminal"
    /\ open' = "accepted"
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, replica, prefetch, query>>

DiscardOpenReply ==
    /\ open = "in_flight"
    /\ term # 1 \/ ~BeforeCutoff
    /\ open' = "discarded"
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, replica, prefetch, query>>

ReopenReplicated ==
    /\ term = 2
    /\ open \in {"local", "discarded"}
    /\ replica
    /\ BeforeCutoff
    /\ pin.state = "held"
    /\ activity # "terminal"
    /\ open' = "reopened"
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, replica, prefetch, query>>

\* Prefetch is split at the durable activity CAS, I/O and publication. A CAS
\* already submitted can arrive late. Actual I/O and publication recheck
\* the deadline and ownership separately from the activity CAS.
QueuePrefetch ==
    /\ HandleSeen
    /\ prefetch.phase = "idle"
    /\ BeforeCutoff
    /\ pin.state = "held"
    /\ prefetch' = [phase |-> "queued", owner |-> term]
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, replica, query>>

RegisterPrefetch ==
    /\ prefetch.phase = "queued"
    /\ activity # "terminal" \/ Mutant = "ignore_terminal_fence"
    /\ activity' = "open"
    /\ prefetch' = [prefetch EXCEPT !.phase = "borrowed"]
    /\ pin' = IF Mutant = "renew_on_activity"
              THEN [pin EXCEPT !.expires = Deadline + 1]
              ELSE pin
    /\ UNCHANGED <<now, offsets, term, table, data, open, replica, query>>

StartRead ==
    /\ prefetch.phase = "borrowed"
    /\ prefetch.owner = term \/ Mutant = "read_as_old_owner"
    /\ pin.state = "held"
    /\ activity # "terminal"
    /\ BeforeCutoff \/ Mutant = "start_expired_read"
    /\ prefetch' = [prefetch EXCEPT !.phase = "reading"]
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, replica, query>>

CompleteRead ==
    /\ prefetch.phase = "reading"
    /\ prefetch' = [prefetch EXCEPT !.phase = "ready"]
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, replica, query>>

AbandonRead ==
    /\ prefetch.phase = "reading"
    /\ prefetch' = [prefetch EXCEPT !.phase = "abandoned"]
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, replica, query>>

SettlePrefetch ==
    /\ prefetch.phase \in {"queued", "borrowed", "reading", "ready"}
    /\ prefetch' = [prefetch EXCEPT !.phase = "settled"]
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, replica, query>>

PublishBatch ==
    /\ prefetch.phase = "ready"
    /\ prefetch.owner = term \/ Mutant = "publish_as_old_owner"
    /\ pin.state = "held"
    /\ activity # "terminal"
    /\ BeforeCutoff \/ Mutant = "publish_expired_batch"
    /\ prefetch' = [prefetch EXCEPT !.phase = "published"]
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, replica, query>>

\* An ordinary query's pin ends when the query drains. Its lifetime is
\* independent of both clocks and of stream pin state.
AcquireQueryPin ==
    /\ table = "live"
    /\ query = "idle"
    /\ query' = "reading"
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, replica, prefetch>>

ReleaseQueryPin ==
    /\ query = "reading"
    /\ query' = "drained"
    /\ UNCHANGED <<now, offsets, term, table, data, pin, activity, open, replica, prefetch>>

SealTable ==
    /\ table = "live"
    /\ table' = "sealed"
    /\ UNCHANGED <<now, offsets, term, data, pin, activity, open, replica, prefetch, query>>

ReleaseName ==
    /\ table = "sealed"
    /\ table' = "unbound"
    /\ UNCHANGED <<now, offsets, term, data, pin, activity, open, replica, prefetch, query>>

RecreateTable ==
    /\ table = "unbound"
    /\ table' = "recreated"
    /\ data' = data \cup {"replacement"}
    /\ UNCHANGED <<now, offsets, term, pin, activity, open, replica, prefetch, query>>

\* Recovery reads the deadline from the durable pin. It conditionally
\* creates a terminal activity object if none exists. The next step removes
\* the table-head pin even if an old reader cannot drain.
FenceExpiredPin ==
    /\ pin.state = "held"
    /\ activity # "terminal"
    /\ SweeperClock >= IF Mutant = "sweep_uses_one_peer_skew"
                      THEN pin.expires + PeerSkew
                      ELSE SweepCutoff
    /\ Mutant # "forget_crashed_admission" \/ open # "crashed"
    /\ activity' = "terminal"
    /\ UNCHANGED <<now, offsets, term, table, data, pin, open, replica, prefetch, query>>

ReleaseExpiredPin ==
    /\ pin.state = "held"
    /\ activity = "terminal"
       \/ (Mutant = "skip_fence_if_absent" /\ activity = "absent" /\ SweeperClock >= SweepCutoff)
    /\ Mutant # "wait_for_blocked_reader" \/ prefetch.phase # "reading"
    /\ Mutant # "wait_for_abandoned_reader" \/ prefetch.phase # "abandoned"
    /\ pin' = [pin EXCEPT !.state = "released"]
    /\ UNCHANGED <<now, offsets, term, table, data, activity, open, replica, prefetch, query>>

SweepRetiredData ==
    /\ table \in {"unbound", "recreated"}
    /\ "original" \in data
    /\ pin.state # "held"
    /\ query # "reading"
       \/ (Mutant = "expire_query_pin" /\ SweeperClock >= Deadline + 2 * PeerSkew)
    /\ data' = IF Mutant = "sweep_replacement" /\ table = "recreated"
               THEN data \ {"replacement"}
               ELSE data \ {"original"}
    /\ UNCHANGED <<now, offsets, term, table, pin, activity, open, replica, prefetch, query>>

Tick ==
    /\ now < LastTick
    /\ now' = now + 1
    /\ UNCHANGED <<offsets, term, table, data, pin, activity, open, replica, prefetch, query>>

\* Beyond LastTick every possible clock has passed all modeled cutoffs.
ClockHorizon ==
    /\ now = LastTick
    /\ UNCHANGED vars

Next ==
    \/ AcquireStreamPin \/ ReplicateOpen \/ CrashAdmission \/ QueueOpenReply
    \/ Takeover \/ AcceptOpenReply \/ DiscardOpenReply \/ ReopenReplicated
    \/ QueuePrefetch \/ RegisterPrefetch \/ StartRead \/ CompleteRead
    \/ AbandonRead \/ SettlePrefetch \/ PublishBatch
    \/ AcquireQueryPin \/ ReleaseQueryPin \/ SealTable \/ ReleaseName \/ RecreateTable
    \/ FenceExpiredPin \/ ReleaseExpiredPin \/ SweepRetiredData \/ Tick \/ ClockHorizon

\* Fairness comes from the clock and maintenance scans. A blocked reader,
\* disconnected client or crashed owner need never take another step.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Tick)
    /\ WF_vars(ReleaseName)
    /\ WF_vars(FenceExpiredPin)
    /\ WF_vars(ReleaseExpiredPin)
    /\ WF_vars(SweepRetiredData)

TypeOK ==
    /\ now \in 0..LastTick
    /\ offsets \in [ {"reader", "sweeper"} -> Offsets ]
    /\ term \in 1..2
    /\ table \in Stages
    /\ data \subseteq Generations
    /\ pin \in [state : {"absent", "held", "released"}, expires : {0, Deadline, Deadline + 1}]
    /\ activity \in {"absent", "open", "terminal"}
    /\ open \in {"idle", "local", "crashed", "in_flight", "accepted", "discarded", "reopened"}
    /\ replica \in BOOLEAN
    /\ prefetch \in [phase : {"idle", "queued", "borrowed", "reading", "ready",
                              "abandoned", "settled", "published"}, owner : 0..2]
    /\ query \in {"idle", "reading", "drained"}

\* OLAP-STR-G02/G04 (ST04), same-term replies require replicated admission.
OpenReplyHasReplica == HandleSeen => replica
OpenReplyHonorsAuthority ==
    [][(open # "accepted" /\ open' = "accepted") => term = 1]_vars

\* OLAP-STR-G01/G04 (ST01/ST04/ST05), a usable handle protects original data
\* regardless of the owner, namespace binding or presence of activity.
ValidHandleHasData == (replica /\ BeforeCutoff) => "original" \in data
ReadAndReplyBeforeExpiry ==
    [][( \/ ~HandleSeen /\ HandleSeen'
         \/ prefetch.phase # "reading" /\ prefetch.phase' = "reading"
         \/ prefetch.phase # "published" /\ prefetch.phase' = "published"
       ) => BeforeCutoff]_vars
HardExpiryIsImmutable ==
    [][pin.state # "absent" => pin.expires' = pin.expires]_vars

\* OLAP-G04 (T05) and OLAP-STR-G04 (ST04), fence the old term and the pin.
ReadAndBatchHonorAuthority ==
    [][( \/ prefetch.phase # "reading" /\ prefetch.phase' = "reading"
         \/ prefetch.phase # "published" /\ prefetch.phase' = "published"
       ) => prefetch.owner = term]_vars
TerminalIsFinal == [][activity = "terminal" => activity' = "terminal"]_vars
ReleaseRequiresFence == pin.state = "released" => activity = "terminal"

\* OLAP-G04/G05/G06 (T05/T06/U01), seal admission, scope GC to UUID and
\* retain ordinary pinned-query data until explicit drain.
DropFencesAdmission ==
    [][(pin.state = "absent" /\ pin.state' = "held") => table = "live"]_vars
ReplacementHasData == table = "recreated" => "replacement" \in data
QueryPinHasData == query = "reading" => "original" \in data

\* DROP progress after ordinary queries have drained, including when a
\* durable stream pin has no replicated handle or retains an old borrow.
RetiredDataEventuallyReclaimed ==
    (table # "live" /\ query # "reading") ~> ("original" \notin data)
=============================================================================
