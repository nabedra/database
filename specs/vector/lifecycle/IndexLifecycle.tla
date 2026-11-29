------------------------- MODULE IndexLifecycle -------------------------
\* VEC-G08 and DB-20. One column name, fixed Data groups and gated DDLs.
\* L19 compares the probed epoch at apply. L24 recovers a fenced template
\* before the requested change. Only table.drop may discard that template.
EXTENDS Naturals, FiniteSets

CONSTANTS Ranges, Workers, Queries, QueriesOn, MaxCols, MaxFailovers, MaxLosses,
          MaxLostReports, MaxDrops, MaxInterrupts, FenceTries, None, Mutant

Cols == 1..MaxCols
Kinds == {"add", "publish", "dropColumn", "dropTable"}
States == {"none", "building", "ready", "dropped", "gone"}
Template(e, c, state, life) == [se |-> e, c |-> c, state |-> state, life |-> life]
Plain == Template(0, 0, "none", 0)
Idle == [kind |-> "none", target |-> Plain, repair |-> FALSE,
         tries |-> 0, expected |-> [r \in Ranges |-> 0]]
NoIdx == [c |-> 0, st |-> "none"]
IdleQuery == [st |-> "idle", c |-> 0, live |-> {}]

VARIABLES catalog, epoch, ddl, delayed, replayFailed, interrupts, publishedBy,
          ws, msgs, seen, ever, gw, q, served, failovers, losses, lostReports, drops,
          mode, move, movePublished

ddlVars == <<catalog, epoch, ddl, delayed, replayFailed, interrupts, publishedBy, drops>>
buildVars == <<ws, msgs, seen, ever, gw, q, served, losses>>
moveVars == <<move, movePublished>>
vars == <<catalog, epoch, ddl, delayed, replayFailed, interrupts, publishedBy,
          ws, msgs, seen, ever, gw, q, served, failovers, losses, lostReports, drops,
          mode, move, movePublished>>

col == catalog.c
status == IF catalog.state = "gone" THEN "dropped" ELSE catalog.state
MaxOf(S) == CHOOSE n \in S : \A m \in S : m <= n
MaxEpoch == MaxOf({catalog.se} \cup {epoch[r].se : r \in Ranges})
FencedGroups(t) == {r \in Ranges : epoch[r] = t}
InstalledTemplates == {epoch[r] : r \in Ranges}
Unpublished == {t \in InstalledTemplates : t.se > catalog.se}
Ambiguous ==
    \E a, b \in Unpublished : a.se = b.se /\ a # b
Newest == CHOOSE t \in Unpublished : t.se = MaxEpoch

\* The move readiness gate is separate from DDL range_status. Exercise a
\* two-page snapshot and its replacement without taking the product of the
\* independent move and column-build state spaces.
Pages == {1, 2}
ReportIds == {1, 2}
NoReport == [id |-> 0, pages |-> {}]
ReportPages == {[id |-> id, page |-> page] : id \in ReportIds, page \in Pages}
PageNumbers == {p.page : p \in move.pages}
CurrentPages == {p.page : p \in {m \in move.pages : m.id = move.id}}

Init ==
    /\ mode \in {"ddl", "move"}
    /\ catalog = Plain /\ epoch = [r \in Ranges |-> Plain]
    /\ ddl = Idle /\ delayed = None /\ replayFailed = FALSE
    /\ interrupts = 0 /\ publishedBy = Ranges /\ drops = 0
    /\ ws = [s \in Workers |-> [r \in Ranges |-> NoIdx]]
    /\ msgs = {} /\ seen = {} /\ ever = {} /\ gw = 0
    /\ q = [x \in Queries |-> IdleQuery]
    /\ served = [visible |-> TRUE, ready |-> TRUE]
    /\ failovers = 0 /\ losses = 0 /\ lostReports = 0
    /\ move = NoReport /\ movePublished = None

TemplateOK(t) ==
    /\ t.se \in Nat /\ t.c \in 0..MaxCols /\ t.state \in States
    /\ t.life \in {0, 1, None}

TypeOK ==
    /\ TemplateOK(catalog) /\ \A r \in Ranges : TemplateOK(epoch[r])
    /\ TemplateOK(ddl.target) /\ ddl.kind \in Kinds \cup {"none"}
    /\ ddl.tries \in 0..FenceTries /\ interrupts \in 0..MaxInterrupts
    /\ publishedBy \subseteq Ranges /\ gw \in 0..MaxCols
    /\ failovers \in 0..MaxFailovers /\ losses \in 0..MaxLosses
    /\ lostReports \in 0..MaxLostReports /\ drops \in 0..MaxDrops
    /\ move.id \in 0..2 /\ move.pages \subseteq ReportPages

-----------------------------------------------------------------------------
\* L19/L23/L24: exclusive DDL, log probes, compare-and-set, and repair.

Eligible(kind, t) ==
    CASE kind = "add" -> t.state \in {"none", "dropped"} /\ t.c < MaxCols
      [] kind = "publish" -> t.state = "building"
      [] kind = "dropColumn" -> t.state \in {"building", "ready"} /\ drops < MaxDrops
      [] kind = "dropTable" -> MaxEpoch > 0

AllReady ==
    IF Mutant = "publish_before_all_ready" THEN seen # {}
    ELSE seen = Ranges

StartDDL(kind) ==
    /\ catalog.state # "gone" /\ ddl = Idle
    /\ Eligible(kind, catalog)
       \/ (kind # "publish" /\ \E t \in Unpublished : Eligible(kind, t))
    /\ kind = "publish" => AllReady
    /\ ddl' = [Idle EXCEPT !.kind = kind]
    /\ UNCHANGED <<catalog, epoch, delayed, replayFailed, interrupts, publishedBy, drops,
                   buildVars, moveVars, mode, failovers, lostReports>>

Probe(t, repair) ==
    /\ ddl' = [ddl EXCEPT !.target = t, !.repair = repair,
                          !.expected = [r \in Ranges |-> epoch[r].se]]
    /\ UNCHANGED <<catalog, epoch, delayed, replayFailed, interrupts, publishedBy, drops,
                   buildVars, moveVars, mode, failovers, lostReports>>

FreshTemplate ==
    LET nextEpoch == IF Mutant = "catalog_epoch_only" THEN catalog.se + 1 ELSE MaxEpoch + 1
        \* Only one old request may be in flight. Distinguish it even if it
        \* requested exactly the same schema change and epoch as the new one.
        life == IF ddl.kind = "dropTable" THEN None
                ELSE IF delayed # None /\ delayed.target.life # None /\ delayed.target.se = nextEpoch
                     THEN 1 - delayed.target.life ELSE 0
    IN CASE ddl.kind = "add" -> Template(nextEpoch, col + 1, "building", life)
         [] ddl.kind = "publish" -> Template(nextEpoch, col, "ready", life)
         [] ddl.kind = "dropColumn" -> Template(nextEpoch, col, "dropped", life)
         [] ddl.kind = "dropTable" -> Template(nextEpoch, 0, "gone", life)

CanChange == Eligible(ddl.kind, catalog) /\ (ddl.kind = "publish" => AllReady)

PlanChange ==
    /\ ddl.kind # "none" /\ ddl.target = Plain /\ CanChange
    /\ ddl.kind = "dropTable" \/ Unpublished = {} \/ Mutant = "skip_repair"
    /\ Probe(FreshTemplate, FALSE)

PlanRepair ==
    /\ (ddl.kind \in Kinds \ {"dropTable"} \/ (ddl.kind = "dropTable" /\ Mutant = "repair_table_drop"))
    /\ ddl.target = Plain /\ Unpublished # {}
    /\ ~Ambiguous \/ Mutant = "ignore_lifecycle_conflict"
    /\ \E t \in Unpublished :
        /\ t.se = MaxEpoch \/ Mutant = "adopt_older_template"
        /\ t.life # None \/ Mutant = "adopt_table_drop"
        /\ Probe(t, TRUE)

\* A CAS mismatch changes no Data state. An exact replay succeeds before
\* comparing its expected epoch (the original expected epoch may be stale).
Installable(r, t, expected) ==
    \/ /\ t.se > expected
       /\ (epoch[r].se = expected \/ Mutant = "no_expected_epoch")
    \/ /\ Mutant = "prefix_fence_not_monotone"
       /\ t.se < epoch[r].se

FenceRange(r) ==
    /\ ddl.target # Plain /\ epoch[r] # ddl.target
    /\ Installable(r, ddl.target, ddl.expected[r])
    /\ epoch' = [epoch EXCEPT ![r] = ddl.target]
    /\ UNCHANGED <<catalog, ddl, delayed, replayFailed, interrupts, publishedBy, drops,
                   buildVars, moveVars, mode, failovers, lostReports>>

Restart ==
    ddl' = IF ddl.tries + 1 < FenceTries \/ Mutant = "no_retry_limit"
           THEN [Idle EXCEPT !.kind = ddl.kind, !.tries = ddl.tries + 1]
           ELSE Idle

\* A refused fresh change can refresh just the lagging group's expected
\* value. An overtaken change or an adopting repair restarts the whole scan.
Reprobe(r) ==
    /\ Mutant # "no_reprobe"
    /\ ddl.target # Plain /\ epoch[r] # ddl.target
    /\ epoch[r].se # ddl.expected[r]
    /\ IF (ddl.repair \/ epoch[r].se >= ddl.target.se) /\ Mutant # "no_restart"
       THEN Restart
       ELSE ddl' = [ddl EXCEPT !.expected[r] = epoch[r].se]
    /\ UNCHANGED <<catalog, epoch, delayed, replayFailed, interrupts, publishedBy, drops,
                   buildVars, moveVars, mode, failovers, lostReports>>

ProbeConflict ==
    /\ ddl.kind \in Kinds \ {"dropTable"} /\ ddl.target = Plain
    /\ Ambiguous
    /\ Restart
    /\ UNCHANGED <<catalog, epoch, delayed, replayFailed, interrupts, publishedBy, drops,
                   buildVars, moveVars, mode, failovers, lostReports>>

RefuseDDL ==
    /\ ddl.kind # "none" /\ ddl.target = Plain
    /\ IF Unpublished = {} THEN ~CanChange
       ELSE ~Ambiguous /\ ddl.kind # "dropTable" /\ Newest.life = None
    /\ ddl' = Idle
    /\ UNCHANGED <<catalog, epoch, delayed, replayFailed, interrupts, publishedBy, drops,
                   buildVars, moveVars, mode, failovers, lostReports>>

PendingFences ==
    LET targets == {r \in Ranges : ddl.target.se > ddl.expected[r]}
    IN {[r |-> r, target |-> ddl.target, expected |-> ddl.expected[r]] : r \in targets}

\* Stop before the Catalog commits. One already submitted log command may
\* still apply or be replayed after the guard is recovered.
InterruptDDL ==
    /\ ddl.target # Plain /\ interrupts < MaxInterrupts
    /\ interrupts' = interrupts + 1 /\ ddl' = Idle
    /\ delayed' \in IF delayed = None THEN {None} \cup PendingFences ELSE {delayed}
    /\ UNCHANGED <<catalog, epoch, replayFailed, publishedBy, drops,
                   buildVars, moveVars, mode, failovers, lostReports>>

DeliverDelayed ==
    /\ delayed # None
    /\ LET r == delayed.r
           exact == epoch[r] = delayed.target
       IN /\ replayFailed' = (exact /\ Mutant = "reject_exact_replay")
          /\ epoch' = IF ~exact /\ Installable(r, delayed.target, delayed.expected)
                      THEN [epoch EXCEPT ![r] = delayed.target] ELSE epoch
    /\ delayed' = None
    /\ UNCHANGED <<catalog, ddl, interrupts, publishedBy, drops,
                   buildVars, moveVars, mode, failovers, lostReports>>

FinishDDL ==
    /\ ddl.target # Plain
    /\ FencedGroups(ddl.target) = Ranges
       \/ Mutant = "publish_without_fences"
       \/ (Mutant = "drop_without_fence" /\ ddl.kind = "dropColumn" /\ ~ddl.repair)
       \/ (Mutant = "repair_before_all_fenced" /\ ddl.repair)
    /\ catalog' = ddl.target /\ publishedBy' = FencedGroups(ddl.target)
    /\ drops' = IF catalog'.state = "dropped" THEN drops + 1 ELSE drops
    /\ ddl' = IF ddl.repair THEN [Idle EXCEPT !.kind = ddl.kind] ELSE Idle
    /\ IF catalog'.c # col
       THEN /\ seen' = {} /\ ever' = {}
       ELSE UNCHANGED <<seen, ever>>
    /\ UNCHANGED <<epoch, delayed, replayFailed, interrupts, ws, msgs, gw, q, served,
                   losses, moveVars, mode, failovers, lostReports>>

-----------------------------------------------------------------------------
\* Worker build and Control readiness. Column publication reads per-range
\* status. It can use a received range entry from a still incomplete report.

Failover ==
    /\ failovers < MaxFailovers /\ failovers' = failovers + 1
    /\ seen' = {} /\ move' = NoReport
    /\ UNCHANGED <<ddlVars, ws, msgs, ever, gw, q, served, losses, movePublished, mode, lostReports>>

RecvReady ==
    /\ \E m \in msgs :
        /\ msgs' = msgs \ {m}
        /\ seen' = IF status = "building" /\ (m.c = col \/ Mutant = "report_without_column")
                   THEN seen \cup {m.r} ELSE seen
    /\ UNCHANGED <<ddlVars, ws, ever, gw, q, served, losses, moveVars, mode, failovers, lostReports>>

StartSync(s, r, c) ==
    /\ c \in 1..col /\ c >= ws[s][r].c
    /\ c # ws[s][r].c \/ ws[s][r].st = "none"
    /\ c = col => status # "dropped"
    /\ ws' = [ws EXCEPT ![s][r] = [c |-> c, st |-> "syncing"]]
    /\ UNCHANGED <<ddlVars, msgs, seen, ever, gw, q, served, losses, moveVars, mode, failovers, lostReports>>

FinishSync(s, r) ==
    /\ ws[s][r].st = "syncing"
    /\ ws' = [ws EXCEPT ![s][r].st = "ready"]
    /\ ever' = IF ws[s][r].c = col THEN ever \cup {r} ELSE ever
    /\ msgs' = msgs \cup {[r |-> r, c |-> ws[s][r].c]}
    /\ UNCHANGED <<ddlVars, seen, gw, q, served, losses, moveVars, mode, failovers, lostReports>>

ReportAgain(s, r) ==
    /\ Mutant # "no_build_retry"
    /\ ws[s][r].st = "ready" /\ ws[s][r].c = col /\ status = "building"
    /\ r \notin seen /\ [r |-> r, c |-> col] \notin msgs
    /\ msgs' = msgs \cup {[r |-> r, c |-> col]}
    /\ UNCHANGED <<ddlVars, ws, seen, ever, gw, q, served, losses, moveVars, mode, failovers, lostReports>>

LoseDisk(s, r) ==
    /\ losses < MaxLosses /\ losses' = losses + 1 /\ ws[s][r].st # "none"
    /\ ws' = [ws EXCEPT ![s][r].st = "none"]
    /\ UNCHANGED <<ddlVars, msgs, seen, ever, gw, q, served, moveVars, mode, failovers, lostReports>>

LoseReport ==
    /\ lostReports < MaxLostReports /\ lostReports' = lostReports + 1
    /\ \E m \in msgs : msgs' = msgs \ {m}
    /\ UNCHANGED <<ddlVars, ws, seen, ever, gw, q, served, losses, moveVars, mode, failovers>>

-----------------------------------------------------------------------------
\* L24: move_ready counts a coherent snapshot of the joining worker's shard.
\* An enabled page may arrive late, out of order, or again. It may also be
\* missing when move_ready runs. Failover clears the received pages.

Report(id, page) ==
    /\ movePublished = None /\ id >= move.id
    /\ move' = [id |-> id,
                pages |-> LET incoming == [id |-> id, page |-> page]
                           IN IF id = move.id \/ Mutant = "mix_report_pages"
                              THEN move.pages \cup {incoming} ELSE {incoming}]
    /\ UNCHANGED <<ddlVars, buildVars, movePublished, mode, failovers, lostReports>>

MoveReady ==
    /\ movePublished = None
    /\ PageNumbers = Pages \/ (Mutant = "move_before_all_pages" /\ move.pages # {})
    /\ movePublished' = CurrentPages
    /\ UNCHANGED <<ddlVars, buildVars, move, mode, failovers, lostReports>>

-----------------------------------------------------------------------------
\* Queries and the Data leader's barrier (VEC-G08).

GatewayRefreshes ==
    /\ QueriesOn /\ status = "ready" /\ gw # col
    /\ gw' = col
    /\ UNCHANGED <<ddlVars, ws, msgs, seen, ever, q, served, losses, moveVars, mode, failovers, lostReports>>

LiveNow == IF status = "ready" /\ ever = Ranges THEN {col} ELSE {}

StartQuery(x) ==
    /\ QueriesOn /\ q[x].st = "idle" /\ gw # 0
    /\ q' = [q EXCEPT ![x] = [st |-> "run", c |-> gw, live |-> LiveNow]]
    /\ UNCHANGED <<ddlVars, ws, msgs, seen, ever, gw, served, losses, moveVars, mode, failovers, lostReports>>

FinishQuery(x) ==
    q' = [q EXCEPT ![x] = [IdleQuery EXCEPT !.st = "done"]]

ServeRange(x, s, r) ==
    /\ q[x].st = "run"
    /\ ws[s][r].c = q[x].c \/ Mutant = "serve_by_name"
    /\ ws[s][r].st = "ready" \/ (Mutant = "serve_while_syncing" /\ ws[s][r].st = "syncing")
    /\ (epoch[r].state = "ready" /\ epoch[r].c = q[x].c) \/ Mutant = "prefix_barrier_without_schema"
    /\ served' = [visible |-> served.visible /\ ws[s][r].c \in (q[x].live \cup LiveNow),
                  ready |-> served.ready /\ ws[s][r].st = "ready"]
    /\ FinishQuery(x)
    /\ UNCHANGED <<ddlVars, ws, msgs, seen, ever, gw, losses, moveVars, mode, failovers, lostReports>>

FailQuery(x) ==
    /\ q[x].st = "run" /\ FinishQuery(x)
    /\ UNCHANGED <<ddlVars, ws, msgs, seen, ever, gw, served, losses, moveVars, mode, failovers, lostReports>>

-----------------------------------------------------------------------------
DDLNext ==
    \/ \E kind \in Kinds : StartDDL(kind)
    \/ PlanChange \/ PlanRepair \/ ProbeConflict \/ RefuseDDL
    \/ \E r \in Ranges : FenceRange(r) \/ Reprobe(r)
    \/ InterruptDDL \/ DeliverDelayed \/ FinishDDL
    \/ RecvReady \/ LoseReport \/ GatewayRefreshes
    \/ \E s \in Workers, r \in Ranges :
        \/ \E c \in Cols : StartSync(s, r, c)
        \/ FinishSync(s, r) \/ ReportAgain(s, r) \/ LoseDisk(s, r)
    \/ \E x \in Queries :
        \/ StartQuery(x) \/ FailQuery(x)
        \/ \E s \in Workers, r \in Ranges : ServeRange(x, s, r)
    \/ ddl = Idle /\ (status = "dropped" \/ status = "ready") /\ UNCHANGED vars

MoveNext ==
    \/ \E id \in ReportIds, page \in Pages : Report(id, page)
    \/ MoveReady
    \/ movePublished # None /\ UNCHANGED vars

ObsoleteFence ==
    delayed # None /\ delayed.target.se <= epoch[delayed.r].se

Next ==
    IF mode = "ddl" /\ ObsoleteFence
    THEN DeliverDelayed
    ELSE Failover \/ (IF mode = "ddl" THEN DDLNext ELSE MoveNext)

\* Worker sync and heartbeat, Control reconcile, and progress of an active
\* DDL under its guard. Recovery from an interrupted table drop requires a
\* client retry of table.drop.
RetryTableDrop == StartDDL("dropTable") /\ \E t \in Unpublished : t.life = None
BuildFairness ==
    /\ \A s \in Workers, r \in Ranges :
        /\ \A c \in Cols : WF_vars(c = col /\ StartSync(s, r, c))
        /\ WF_vars(FinishSync(s, r)) /\ WF_vars(ReportAgain(s, r))
    /\ WF_vars(RecvReady) /\ SF_vars(StartDDL("publish"))
    /\ WF_vars(PlanChange) /\ WF_vars(PlanRepair) /\ WF_vars(FinishDDL)
    /\ WF_vars(DeliverDelayed) /\ WF_vars(RefuseDDL) /\ SF_vars(RetryTableDrop)
    /\ \A r \in Ranges : WF_vars(FenceRange(r)) /\ WF_vars(Reprobe(r))

Spec == Init /\ [][Next]_vars
\* Equal-epoch divergent templates need operator resolution. A fresh probe
\* can fail with Conflict indefinitely while those templates persist.
LiveSpec == Spec /\ BuildFairness /\ []<>~Ambiguous

-----------------------------------------------------------------------------
NeverServeWrongColumn == served.visible
NeverServeUnready == served.ready
PublishedComplete == status = "ready" => ever = Ranges
BuildTerminates == (status = "building") ~> (status \in {"ready", "dropped"})

\* Read the group evidence at the Catalog commit. A later fence may replace
\* it in every group without making the earlier Catalog publication unsafe.
CatalogPublishedFenced == catalog = Plain \/ publishedBy # {}
CatalogFullyFenced == catalog = Plain \/ publishedBy = Ranges
ExactReplaySucceeds == ~replayFailed
RetryBounded == ddl.tries < FenceTries
MovePublishedComplete ==
    movePublished = None \/ movePublished = Pages

EpochMonotonic ==
    [][/\ catalog' = catalog \/ catalog'.se > catalog.se
       /\ \A r \in Ranges : epoch'[r] = epoch[r] \/ epoch'[r].se > epoch[r].se]_vars
FenceMatchesProbe ==
    [][\A r \in Ranges : epoch'[r] # epoch[r] =>
        \/ /\ epoch'[r] = ddl.target /\ epoch[r].se = ddl.expected[r]
        \/ /\ delayed # None /\ delayed.r = r
           /\ epoch'[r] = delayed.target /\ epoch[r].se = delayed.expected]_vars

\* A step picks a fresh epoch from its probe, or adopts the exact newest
\* unambiguous live template. table.drop can neither require nor do repair.
DDLPlanIsSound ==
    [][(ddl.target = Plain /\ ddl'.target # Plain) =>
        IF ddl'.repair
        THEN /\ ddl.kind # "dropTable" /\ ~Ambiguous /\ Newest.life # None
             /\ ddl'.target = Newest
        ELSE /\ ddl'.target.se = MaxEpoch + 1
             /\ ddl.kind = "dropTable" \/ Unpublished = {}]_vars

ReprobeRestarts ==
    [][(ddl.target # Plain /\ ddl' # ddl /\ ddl'.target = ddl.target) =>
        /\ ~ddl.repair
        /\ \A r \in Ranges : ddl'.expected[r] # ddl.expected[r] => epoch[r].se < ddl.target.se]_vars

=============================================================================
