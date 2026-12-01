--------------------------- MODULE PartitionCache ---------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Workers, Reads, NoWorker, NoAllocation, CacheCap, TaskCap, MaxCrashes, MaxLost, MaxBad, Mutant
VARIABLES root, slots, jobs, crashes, lost, bad

vars == <<root, slots, jobs, crashes, lost, bad>>
Keys == 1..5
NoKey == 0
Value(k, valid, allocation) == [key |-> k, valid |-> valid, allocation |-> allocation]
NoValue == Value(NoKey, FALSE, NoAllocation)
Values == [key : Keys, valid : BOOLEAN, allocation : Reads \cup {NoAllocation}]

(* Plan step 2. Versions 1 and 2 have different object keys. Key 3 is
   the old object name in another storage binding; key 4 is that name
   under different decoding metadata. Key 5 is a cache-ineligible input. *)
ObjectName(k) == IF k \in {1, 3, 4} THEN 1 ELSE k
CacheEligible(k) == k # 5
Candidates == {root, 3, 4, 5}
Worker(mode, up, entries) == [mode |-> mode, up |-> up, entries |-> entries]
Job(phase, key, auth) ==
    [phase |-> phase, key |-> key, auth |-> auth, worker |-> NoWorker,
     value |-> NoValue, borrow |-> FALSE, charged |-> FALSE, cancel |-> FALSE]
Init ==
    /\ root = 1
    /\ slots = [w \in Workers |-> Worker("on", TRUE, {})]
    /\ jobs = [r \in Reads |-> Job("idle", NoKey, FALSE)]
    /\ crashes = 0 /\ lost = 0 /\ bad = 0

Active == {"admitted", "get", "decode", "invalid", "ready"}
Terminal == {"ok", "denied", "unavailable", "corrupt", "cancelled"}
AtWorker(w) == {r \in Reads : jobs[r].worker = w}
TaskUnits(w) == Cardinality({r \in AtWorker(w) : jobs[r].charged})
Weight(k) == CASE k = 4 -> 3 [] k = 1 -> 2 [] OTHER -> 1
ResidentUnits(entries) ==
    Cardinality(entries)
    + Cardinality({v \in entries : Weight(v.key) >= 2})
    + Cardinality({v \in entries : Weight(v.key) = 3})
Borrowers(w, value) ==
    {r \in AtWorker(w) : jobs[r].borrow /\ jobs[r].value = value}

(* Plan steps 1 and 2. The capture survives dispatch and retry. *)
Publish ==
    /\ root = 1
    /\ root' = 2
    /\ UNCHANGED <<slots, jobs, crashes, lost, bad>>

Capture(r) ==
    /\ jobs[r].phase = "idle"
    /\ \E k \in Candidates :
        jobs' = [jobs EXCEPT ![r] = Job("queued", k, TRUE)]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

CaptureInvalidAttempt(r) ==
    /\ jobs[r].phase = "idle"
    /\ jobs' = [jobs EXCEPT ![r] = Job("queued", 1, FALSE)]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

Dispatch(r) ==
    /\ jobs[r].phase = "queued"
    /\ \E w \in Workers :
        /\ slots[w].up
        /\ TaskUnits(w) < TaskCap
        /\ jobs' = [jobs EXCEPT ![r].phase = "admitted", ![r].worker = w,
                                  ![r].charged = TRUE]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

Settled(j, phase, value) ==
    [Job(phase, j.key, j.auth) EXCEPT !.value = value]

RejectAttempt(r) ==
    /\ jobs[r].phase = "admitted"
    /\ ~jobs[r].auth
    /\ ~jobs[r].cancel
    /\ jobs' = [jobs EXCEPT ![r] = Settled(@, "denied", NoValue)]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

(* Plan steps 1 and 3. Full-key lookup and one logical GET per miss. *)
Matching(j) ==
    {v \in slots[j.worker].entries :
        IF Mutant = "alias_object_name" THEN ObjectName(v.key) = ObjectName(j.key)
        ELSE v.key = j.key}

CacheHit(r) ==
    LET j == jobs[r] IN
    /\ j.phase = "admitted"
    /\ ~j.cancel
    /\ j.auth \/ Mutant = "skip_attempt_check"
    /\ CacheEligible(j.key)
    /\ slots[j.worker].mode = "on"
    /\ \E v \in Matching(j) :
        jobs' = [jobs EXCEPT ![r].phase = "ready", ![r].value = v, ![r].borrow = TRUE]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

BeginGet(r) ==
    LET j == jobs[r] IN
    /\ j.phase = "admitted"
    /\ j.auth /\ ~j.cancel
    /\ \/ slots[j.worker].mode # "on"
       \/ ~CacheEligible(j.key)
       \/ Matching(j) = {}
    /\ jobs' = [jobs EXCEPT ![r].phase = "get"]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

CompleteGet(r) ==
    /\ jobs[r].phase = "get" /\ ~jobs[r].cancel
    /\ jobs' = [jobs EXCEPT ![r].phase = "decode"]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

LoseGet(r) ==
    /\ jobs[r].phase = "get" /\ ~jobs[r].cancel
    /\ lost < MaxLost
    /\ lost' = lost + 1
    /\ jobs' = [jobs EXCEPT ![r] = Settled(@, "unavailable", NoValue)]
    /\ UNCHANGED <<root, slots, crashes, bad>>

CorruptGet(r) ==
    /\ jobs[r].phase = "get" /\ ~jobs[r].cancel
    /\ bad < MaxBad
    /\ bad' = bad + 1
    /\ jobs' = [jobs EXCEPT ![r].phase = "invalid"]
    /\ UNCHANGED <<root, slots, crashes, lost>>

RejectDecode(r) ==
    /\ jobs[r].phase = "invalid" /\ ~jobs[r].cancel
    /\ Mutant # "admit_invalid"
    /\ jobs' = [jobs EXCEPT ![r] = Settled(@, "corrupt", NoValue)]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

(* Plan steps 3 and 4. Publish one allocation and pin it in the same step
   if this attempt uses it. A losing fill remains private and task-charged. *)
FillOrBypass(r) ==
    LET j == jobs[r] IN
    /\ j.phase = "decode" \/ (j.phase = "invalid" /\ Mutant = "admit_invalid")
    /\ ~j.cancel
    /\ LET k == IF Mutant = "read_latest" /\ j.key \in {1, 2} THEN root ELSE j.key
           v == Value(k, j.phase = "decode", r)
           entries == slots[j.worker].entries
           fitsEmpty == Weight(k) <= CacheCap
           withinCap == ResidentUnits(entries) + Weight(k) <= CacheCap
           absent == \A item \in entries : item.key # k
           eligible == slots[j.worker].mode = "on" /\ CacheEligible(j.key)
           admit == eligible /\ (absent \/ Mutant = "admit_duplicate")
                    /\ (withinCap \/ Mutant = "ignore_budget")
       IN
       /\ Mutant # "wait_on_full" \/ ~eligible \/ ~absent \/ ~fitsEmpty \/ withinCap
       /\ slots' = IF admit THEN [slots EXCEPT ![j.worker].entries = @ \cup {v}]
                              ELSE slots
       /\ jobs' = [jobs EXCEPT ![r].phase = "ready", ![r].value = v, ![r].borrow = admit]
    /\ UNCHANGED <<root, crashes, lost, bad>>

Evict(w) ==
    /\ \E v \in slots[w].entries :
        /\ Borrowers(w, v) = {} \/ Mutant = "evict_live"
        /\ slots' = [slots EXCEPT ![w].entries = @ \ {v}]
    /\ UNCHANGED <<root, jobs, crashes, lost, bad>>

Reply(r) ==
    /\ jobs[r].phase = "ready"
    /\ ~jobs[r].cancel \/ Mutant = "reply_after_fence"
    /\ LET j == jobs[r] IN
       jobs' = [jobs EXCEPT ![r] = [Settled(j, "ok", Value(j.value.key, j.value.valid, NoAllocation))
                                   EXCEPT !.cancel = j.cancel]]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

Cancel(r) ==
    /\ jobs[r].phase \in Active \cup {"queued"}
    /\ ~jobs[r].cancel
    /\ jobs' = IF jobs[r].phase = "queued"
               THEN [jobs EXCEPT ![r] = Settled(@, "cancelled", NoValue)]
               ELSE [jobs EXCEPT ![r].cancel = TRUE,
                                 ![r].charged = @ /\ ~(Mutant = "prefix_release_on_signal" /\ jobs[r].borrow)]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

SettleCancelled(r) ==
    /\ jobs[r].phase \in Active /\ jobs[r].cancel
    /\ jobs' = [jobs EXCEPT ![r] = Settled(@, "cancelled", NoValue)]
    /\ UNCHANGED <<root, slots, crashes, lost, bad>>

(* Plan step 5. A surviving holder can retry the same capture. A process
   replacement drops volatile data. "on" represents a new worker with room
   for the automatic cache. "off" represents a historical binary or no room;
   the budget model derives capacity for new workers at startup. *)
Crash(w) ==
    /\ slots[w].up
    /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1
    /\ slots' = [slots EXCEPT ![w].up = FALSE, ![w].entries = {}]
    /\ jobs' = [r \in Reads |->
        IF jobs[r].worker # w THEN jobs[r]
        ELSE IF jobs[r].cancel THEN Settled(jobs[r], "cancelled", NoValue)
        ELSE Job("queued", jobs[r].key, jobs[r].auth)]
    /\ UNCHANGED <<root, lost, bad>>

Restart(w) ==
    /\ ~slots[w].up
    /\ slots' = [slots EXCEPT ![w].up = TRUE]
    /\ UNCHANGED <<root, jobs, crashes, lost, bad>>

ReplaceWithNewBinary(w) ==
    /\ slots[w].up /\ slots[w].mode = "off" /\ AtWorker(w) = {}
    /\ slots' = [slots EXCEPT ![w] = Worker("on", TRUE, {})]
    /\ UNCHANGED <<root, jobs, crashes, lost, bad>>

ReplaceWithHistoricalBinary(w) ==
    /\ slots[w].up /\ slots[w].mode = "on" /\ AtWorker(w) = {}
    /\ slots' = [slots EXCEPT ![w] = Worker("off", TRUE, {})]
    /\ UNCHANGED <<root, jobs, crashes, lost, bad>>

Idle ==
    /\ \A r \in Reads : jobs[r].phase \in {"idle"} \cup Terminal
    /\ UNCHANGED vars

Next ==
    \/ Publish
    \/ \E r \in Reads : Capture(r)
    \/ \E r \in Reads : CaptureInvalidAttempt(r)
    \/ \E r \in Reads : Dispatch(r)
    \/ \E r \in Reads : RejectAttempt(r)
    \/ \E r \in Reads : CacheHit(r)
    \/ \E r \in Reads : BeginGet(r)
    \/ \E r \in Reads : CompleteGet(r)
    \/ \E r \in Reads : LoseGet(r)
    \/ \E r \in Reads : CorruptGet(r)
    \/ \E r \in Reads : RejectDecode(r)
    \/ \E r \in Reads : FillOrBypass(r)
    \/ \E r \in Reads : Reply(r)
    \/ \E r \in Reads : Cancel(r)
    \/ \E r \in Reads : SettleCancelled(r)
    \/ \E w \in Workers : Evict(w)
    \/ \E w \in Workers : Crash(w)
    \/ \E w \in Workers : Restart(w)
    \/ \E w \in Workers : ReplaceWithNewBinary(w)
    \/ \E w \in Workers : ReplaceWithHistoricalBinary(w)
    \/ Idle

(* OLAP-G07. Existing dispatch/retry loop, bounded GET completion,
   executor completion and cancellation join. No fairness on eviction,
   process replacements, clients or injected faults. *)
Advance(r) ==
    \/ RejectAttempt(r) \/ CacheHit(r) \/ BeginGet(r) \/ CompleteGet(r)
    \/ RejectDecode(r) \/ FillOrBypass(r) \/ Reply(r) \/ SettleCancelled(r)
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A r \in Reads : WF_vars(Dispatch(r)) /\ WF_vars(Advance(r))

TypeOK ==
    /\ root \in {1, 2}
    /\ slots \in [Workers -> [mode : {"on", "off"}, up : BOOLEAN,
                              entries : SUBSET Values]]
    /\ jobs \in [Reads -> [phase : Active \cup Terminal \cup {"idle", "queued"},
                            key : Keys \cup {NoKey}, auth : BOOLEAN,
                            worker : Workers \cup {NoWorker},
                            value : Values \cup {NoValue}, borrow : BOOLEAN,
                            charged : BOOLEAN, cancel : BOOLEAN]]
    /\ crashes \in 0..MaxCrashes /\ lost \in 0..MaxLost /\ bad \in 0..MaxBad

\* OLAP-G01/G06. Real source identity matches the capture on hits and misses.
G06_CapturedRows ==
    \A r \in Reads :
        jobs[r].phase \in {"ready", "ok"} => jobs[r].value.key = jobs[r].key

\* OLAP-G07/SCHED-G01. Units represent a reserved task or cache allocation.
G07_ChargeWithinLimit ==
    \A w \in Workers :
        /\ TaskUnits(w) <= TaskCap
        /\ ResidentUnits(slots[w].entries) <= CacheCap
        /\ TaskUnits(w) + ResidentUnits(slots[w].entries) <= TaskCap + CacheCap

\* OLAP-G07. Different allocation identities witness a double fill.
G07_OneResidentPerKey ==
    \A w \in Workers : \A a, b \in slots[w].entries :
        a.key = b.key => a = b

\* OLAP-G07/SCHED-G01. Signal and actual release are distinct ownership events.
G07_LiveBorrowCharged ==
    \A r \in Reads :
        LET j == jobs[r] IN
        /\ j.charged = (j.phase \in Active)
        /\ j.borrow => j.phase = "ready" /\ j.value \in slots[j.worker].entries

\* OLAP-G08. Even a warm value needs authority and validated origin.
G08_NoInvalidRead ==
    /\ \A r \in Reads :
        /\ jobs[r].phase \in {"ready", "ok"} => jobs[r].auth /\ jobs[r].value.valid
        /\ jobs[r].phase = "ok" => ~jobs[r].cancel
    /\ \A w \in Workers : \A v \in slots[w].entries :
        v.valid /\ CacheEligible(v.key)

\* OLAP-G07. This covers success or a typed error including cancellation.
G07_Settles ==
    \A r \in Reads :
        (jobs[r].phase \in Active \cup {"queued"}) ~> (jobs[r].phase \in Terminal)

=============================================================================
