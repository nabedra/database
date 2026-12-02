---------------------------- MODULE RestoreReplay ----------------------------
\* plans/oltp-restore-batch-integrity.md, OLTP-G11 and VEC-G10.
\* Two clients race independent target ranges. Each target has one native
\* mutation lane. Apply samples that target's snapshot and publishes atomically.
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS TargetCount, MaxAttempts, MaxCrashes, MaxLostReplies, Missing, Mutant
VARIABLES durable, clients, crashes, lostReplies
vars == <<durable, clients, crashes, lostReplies>>

Targets == 1..TargetCount
Clients == 1..2
Keys == 1..2
Columns == 1..2
Cut == 2

Vector(column, kind, payload, encoding) ==
    [column |-> column, kind |-> kind, payload |-> payload, encoding |-> encoding]
Left == Vector(1, "dense", "a", "json")
Right == Vector(2, "dense", "b", "json")
Good == [key |-> 1, version |-> Cut, json |-> "row", search |-> TRUE,
         blobs |-> <<2, 2>>, source |-> <<0, 2>>, vectors |-> <<Left, Right>>, records |-> FALSE]
Plain == [Good EXCEPT !.search = FALSE, !.blobs = <<0, 0>>,
                      !.source = <<0, 0>>, !.vectors = <<>>]
ExplicitEmpty == [Plain EXCEPT !.search = TRUE]
Other == [Plain EXCEPT !.key = 2]
OneVector == [Good EXCEPT !.blobs = <<2, 0>>, !.vectors = <<Left>>]
WithRecord == [OneVector EXCEPT !.records = TRUE]
Binary == [Good EXCEPT !.vectors[1].encoding = "binary"]
VectorConflict == [Good EXCEPT !.vectors[1].payload = "different"]
BlobConflict == [Good EXCEPT !.blobs[1] = 1]
SourceConflict == [Good EXCEPT !.source[2] = 1]
JsonConflict == [Good EXCEPT !.json = "different"]
Reversed == [Good EXCEPT !.vectors = <<Right, Left>>]
WrongColumn == [Good EXCEPT !.vectors[2].column = 1]
WrongKind == [Good EXCEPT !.vectors[1].kind = "sparse"]
Future == [Good EXCEPT !.version = Cut + 1]
FutureVectorConflict == [Future EXCEPT !.vectors[1].payload = "different"]
FutureJsonConflict == [Future EXCEPT !.json = "different"]

Batches == {
    <<Good>>, <<Other>>, <<Good, Other>>, <<Good, Good>>, <<Other, Good, Binary>>, <<Binary, Good, Other>>,
    <<Plain, ExplicitEmpty>>, <<OneVector, WithRecord>>,
    <<Other, Good, VectorConflict>>, <<VectorConflict, Good, Other>>,
    <<Other, Good, BlobConflict>>, <<Other, Good, SourceConflict>>, <<Other, Good, JsonConflict>>,
    <<Other, Good, Reversed>>, <<Other, Reversed>>, <<Other, WrongColumn>>, <<Other, WrongKind>>,
    <<Other, Good, FutureVectorConflict>>, <<Other, Future, FutureVectorConflict>>,
    <<Other, Future, FutureJsonConflict>>
}

\* Projection to installed state. The accepted encoding and split-only records
\* have no bearing on the restored row; both empty search forms project alike.
ExactVector(v) == [column |-> v.column, kind |-> v.kind, payload |-> v.payload]
DerivedEmbeddings(i) ==
    [c \in {k \in Columns : i.source[k] # 0 /\ i.blobs[k] = 0} |->
        [source |-> i.source[c], identity |-> Cut + 1]]
Payload(i) == [json |-> i.json, blobs |-> i.blobs, source |-> i.source,
               vectors |-> [v \in DOMAIN i.vectors |-> ExactVector(i.vectors[v])],
               pending |-> DerivedEmbeddings(i)]
BlobColumns(i) == IF i.blobs[1] = 0
                  THEN IF i.blobs[2] = 0 THEN <<>> ELSE <<2>>
                  ELSE IF i.blobs[2] = 0 THEN <<1>> ELSE <<1, 2>>
InColumnOrder(i) == [v \in DOMAIN i.vectors |-> i.vectors[v].column] = BlobColumns(i)
FitsVectorKind(i) == \A v \in DOMAIN i.vectors : i.vectors[v].kind = "dense"
Valid(i) == InColumnOrder(i) /\ FitsVectorKind(i)
InCut(b) == {n \in DOMAIN b : b[n].version <= Cut}
SameVersion(a, b) == a.key = b.key /\ a.version = b.version
\* Preserve the JSON duplicate check even outside the requested cut.
JsonAgrees(b) == \A i, j \in DOMAIN b : SameVersion(b[i], b[j]) => b[i].json = b[j].json
SearchAgrees(b) == \A i, j \in InCut(b) : SameVersion(b[i], b[j]) => Payload(b[i]) = Payload(b[j])
FitsSnapshot(b, snapshot, requireOrder, compareInstalled) == \A n \in InCut(b) :
    /\ FitsVectorKind(b[n])
    /\ requireOrder => InColumnOrder(b[n])
    /\ compareInstalled => snapshot[b[n].key] \in {Missing, Payload(b[n])}
Consistent(b, snapshot) == JsonAgrees(b) /\ SearchAgrees(b) /\ FitsSnapshot(b, snapshot, TRUE, TRUE)

RowsFor(b, k) == {n \in InCut(b) : b[n].key = k}
LastFor(b, k) == CHOOSE n \in RowsFor(b, k) : \A m \in RowsFor(b, k) : n >= m
Install(b, snapshot) == [k \in Keys |->
    IF RowsFor(b, k) = {} THEN snapshot[k] ELSE Payload(b[LastFor(b, k)])]

Idle == [target |-> 1, batch |-> <<>>, phase |-> "idle", attempt |-> 0, accepted |-> FALSE]
Init == /\ durable = [t \in Targets |-> [k \in Keys |-> Missing]]
        /\ clients = [c \in Clients |-> Idle]
        /\ crashes = 0
        /\ lostReplies = 0

Payloads == UNION {{Payload(b[n]) : n \in DOMAIN b} : b \in Batches}
TypeOK == /\ durable \in [Targets -> [Keys -> Payloads \cup {Missing}]]
          /\ clients \in [Clients -> [target : Targets, batch : Batches \cup {<<>>},
                           phase : {"idle", "queued", "reply", "answered", "retryable"},
                           attempt : 0..MaxAttempts, accepted : BOOLEAN]]
          /\ crashes \in 0..MaxCrashes
          /\ lostReplies \in 0..MaxLostReplies

Submit(c) == /\ clients[c].phase = "idle"
             /\ \E t \in Targets, b \in Batches : clients' =
                 [clients EXCEPT ![c] = [target |-> t, batch |-> b, phase |-> "queued",
                                         attempt |-> 1, accepted |-> FALSE]]
             /\ UNCHANGED <<durable, crashes, lostReplies>>

Admit(b, snapshot) ==
    /\ JsonAgrees(b)
    /\ FitsSnapshot(b, snapshot, Mutant # "ignore_vector_order", Mutant # "ignore_installed_payload")
    /\ Mutant = "prefix_json_only" \/ SearchAgrees(b)
    /\ Mutant # "reject_exact_duplicate" \/ Len(b) = Cardinality({b[n] : n \in DOMAIN b})
    /\ Mutant # "compare_raw_images" \/
        \A i, j \in InCut(b) : SameVersion(b[i], b[j]) => b[i] = b[j]

\* These mutations inject a partial write on refusal or lose a component after
\* validation. The expected projection has no mutant switch.
FirstOnly(b, snapshot) == IF 1 \in InCut(b) /\ Valid(b[1])
                         THEN [snapshot EXCEPT ![b[1].key] = Payload(b[1])]
                         ELSE snapshot
AppliedRows(b, snapshot) == LET installed == Install(b, snapshot) IN
    IF installed[1] = Missing THEN installed ELSE
        CASE Mutant = "drop_vector" -> [installed EXCEPT ![1].vectors = <<>>]
          [] Mutant = "drop_derived_embedding" -> [installed EXCEPT ![1].pending = <<>>]
          [] OTHER -> installed

Apply(c) == /\ clients[c].phase = "queued"
            /\ IF Mutant = "stall_admitted"
               THEN UNCHANGED vars
               ELSE LET t == clients[c].target
                        b == clients[c].batch
                        accepted == Admit(b, durable[t])
                    IN /\ clients' = [clients EXCEPT ![c].phase = "reply", ![c].accepted = accepted]
                       /\ durable' = [durable EXCEPT ![t] =
                              IF accepted THEN AppliedRows(b, @)
                              ELSE IF Mutant = "partial_refusal" THEN FirstOnly(b, @) ELSE @]
                       /\ UNCHANGED <<crashes, lostReplies>>

Deliver(c) == /\ clients[c].phase = "reply"
              /\ clients' = [clients EXCEPT ![c].phase = "answered"]
              /\ UNCHANGED <<durable, crashes, lostReplies>>

CrashBeforeApply(c) == /\ clients[c].phase = "queued" /\ crashes < MaxCrashes
                       /\ clients' = [clients EXCEPT ![c].phase = "retryable"]
                       /\ crashes' = crashes + 1
                       /\ UNCHANGED <<durable, lostReplies>>

LoseReply(c) == /\ clients[c].phase = "reply" /\ lostReplies < MaxLostReplies
                /\ clients' = [clients EXCEPT ![c].phase = "retryable"]
                /\ lostReplies' = lostReplies + 1
                /\ UNCHANGED <<durable, crashes>>

Retry(c) == /\ clients[c].phase \in {"answered", "retryable"}
            /\ clients[c].attempt < MaxAttempts
            /\ clients' = [clients EXCEPT ![c].phase = "queued", ![c].attempt = @ + 1]
            /\ UNCHANGED <<durable, crashes, lostReplies>>

Active(c) == clients[c].phase \in {"queued", "reply"}
Done == /\ \A c \in Clients : ~Active(c)
        /\ UNCHANGED vars
Next == Done \/ \E c \in Clients : Submit(c) \/ Apply(c) \/ Deliver(c)
                              \/ CrashBeforeApply(c) \/ LoseReply(c) \/ Retry(c)
Fair == \A c \in Clients : WF_vars(Apply(c)) /\ WF_vars(Deliver(c))
Spec == Init /\ [][Next]_vars /\ Fair

Applied(c) == clients[c].phase = "queued" /\ clients'[c].phase = "reply"
Expected(c) == Consistent(clients[c].batch, durable[clients[c].target])
RefusalIsAtomic == \A c \in Clients :
    /\ (Applied(c) /\ ~Expected(c)) => (~clients'[c].accepted /\ durable' = durable)
    /\ (Active(c) /\ clients'[c].phase = "retryable") => durable' = durable
ValidBatchAccepted == \A c \in Clients : (Applied(c) /\ Expected(c)) => clients'[c].accepted
ExactStatePublished == \A c \in Clients : (Applied(c) /\ clients'[c].accepted) =>
    durable' = [durable EXCEPT ![clients[c].target] = Install(clients[c].batch, @)]

\* OLTP-G11: refusing or interrupting a batch preserves all durable target state.
G11_ConflictIsAtomic == [][RefusalIsAtomic]_vars
\* OLTP-G11: consistent batches, including exact retries, remain accepted.
G11_ExactReplayAccepted == [][ValidBatchAccepted]_vars
\* VEC-G10: preserve the entire in-cut payload, including vector values.
G10_RestoredPayloadExact == [][ExactStatePublished]_vars
\* OLTP-G11: the executor and reply delivery are weakly fair; retry is optional.
G11_AdmissionCompletes == \A c \in Clients : Active(c) ~> ~Active(c)
=============================================================================
