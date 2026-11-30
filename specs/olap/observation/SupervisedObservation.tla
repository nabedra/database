---------------------- MODULE SupervisedObservation ----------------------
EXTENDS Naturals, FiniteSets

CONSTANTS Workers, Readers, Writers, Capacity, Mutant
Clients == Readers \cup Writers
Phases == {"waitSubmit", "holdSubmit", "sendSubmit", "pending",
           "waitLookup", "holdLookup", "sendLookup", "done"}
Answers == {"pending", "overloaded", "succeeded", "readUnavailable",
            "unknown", "closed"}

VARIABLES calls, owner, moved
vars == <<calls, owner, moved>>

SubmitHolders == {c \in Clients : calls[c].phase \in {"holdSubmit", "sendSubmit"}}
LookupHolders == {c \in Clients : calls[c].phase \in {"holdLookup", "sendLookup"}}

TypeOK ==
    /\ owner \in Workers
    /\ moved \in BOOLEAN
    /\ calls \in [Clients -> [phase : Phases, sends : 0..2, failures : 0..3,
                             destination : Workers, accepted : BOOLEAN,
                             settled : BOOLEAN, answer : Answers]]

Init ==
    /\ owner \in Workers
    /\ moved = FALSE
    /\ calls = [c \in Clients |-> [phase |-> "waitSubmit", sends |-> 0,
                  failures |-> 0, destination |-> owner, accepted |-> FALSE,
                  settled |-> FALSE, answer |-> "pending"]]

\* Q02, Q04. The existing worker and wire retain the accepted identity.
\* The API obtains a permit before reading the authority and starting a call.
TakeSubmit(c) ==
    /\ calls[c].phase = "waitSubmit"
    /\ Cardinality(SubmitHolders) < Capacity \/ Mutant = "ignore_permits"
    /\ calls' = [calls EXCEPT ![c].phase = "holdSubmit"]
    /\ UNCHANGED <<owner, moved>>

SendSubmit(c) ==
    /\ calls[c].phase = "holdSubmit"
    /\ calls[c].sends < 2
    /\ calls' = [calls EXCEPT ![c].phase = "sendSubmit", ![c].sends = @ + 1,
                             ![c].destination = owner]
    /\ UNCHANGED <<owner, moved>>

RejectWaitingSubmit(c) ==
    /\ calls[c].phase = "waitSubmit"
       \/ (Mutant = "late_overload" /\ calls[c].phase = "sendSubmit")
    /\ calls' = [calls EXCEPT ![c].phase = "done", ![c].answer = "overloaded"]
    /\ UNCHANGED <<owner, moved>>

AcceptSubmit(c) ==
    /\ calls[c].phase = "sendSubmit"
    /\ calls[c].destination = owner
    /\ ~calls[c].accepted
    /\ calls' = [calls EXCEPT ![c].accepted = TRUE]
    /\ UNCHANGED <<owner, moved>>

GetAcceptance(c) ==
    /\ calls[c].phase = "sendSubmit"
    /\ calls[c].accepted
    /\ calls' = [calls EXCEPT ![c].phase = "pending"]
    /\ UNCHANGED <<owner, moved>>

MoveAuthority ==
    /\ ~moved
    /\ owner' \in Workers \ {owner}
    /\ moved' = TRUE
    /\ UNCHANGED calls

\* T04/T06. The existing queue/commit protocol produces the proof.
\* Its worker may settle even after the API loses its response or exits.
Settle(c) ==
    /\ calls[c].accepted
    /\ ~calls[c].settled
    /\ calls' = [calls EXCEPT ![c].settled = TRUE]
    /\ UNCHANGED <<owner, moved>>

StartLookup(c) ==
    /\ calls[c].phase = "pending"
    /\ calls' = [calls EXCEPT ![c].phase = "waitLookup"]
    /\ UNCHANGED <<owner, moved>>

TakeLookup(c) ==
    /\ calls[c].phase = "waitLookup"
    /\ Cardinality(LookupHolders) < Capacity \/ Mutant = "ignore_permits"
    /\ calls' = [calls EXCEPT ![c].phase = "holdLookup"]
    /\ UNCHANGED <<owner, moved>>

SendLookup(c) ==
    /\ calls[c].phase = "holdLookup"
    /\ calls' = [calls EXCEPT ![c].phase = "sendLookup", ![c].destination = owner]
    /\ UNCHANGED <<owner, moved>>

PendingLookup(c) ==
    /\ calls[c].phase = "sendLookup"
    /\ calls[c].destination = owner
    /\ ~calls[c].settled
    /\ calls' = [calls EXCEPT ![c].phase = "pending", ![c].failures = 0]
    /\ UNCHANGED <<owner, moved>>

SuccessfulLookup(c) ==
    /\ calls[c].phase = "sendLookup"
    /\ calls[c].destination = owner
    /\ calls[c].settled \/ Mutant = "trust_pending_receipt"
    /\ calls' = [calls EXCEPT ![c].phase = "done", ![c].answer = "succeeded"]
    /\ UNCHANGED <<owner, moved>>

FailedLookup(c) ==
    /\ calls[c].phase \in {"waitLookup", "holdLookup", "sendLookup"}
    /\ calls' =
        IF c \in Writers /\ calls[c].failures = 2
        THEN [calls EXCEPT ![c].phase = "done", ![c].failures = 3, ![c].answer = "unknown"]
        ELSE [calls EXCEPT
                  ![c].phase = IF Mutant = "resubmit" /\ calls[c].sends = 1
                               THEN "waitSubmit" ELSE "pending",
                  ![c].failures = IF @ < 3 THEN @ + 1 ELSE @]
    /\ UNCHANGED <<owner, moved>>

\* The timer abstracts all deadline-bounded waits and late replies. A caller
\* disconnection releases its permits without deciding the worker's result.
Deadline(c) ==
    /\ calls[c].phase # "done"
    /\ Mutant # "no_deadline"
    /\ calls' = [calls EXCEPT ![c].phase = "done",
                             ![c].answer =
                                IF c \in Writers \/ Mutant = "ambiguous_read"
                                THEN "unknown" ELSE "readUnavailable"]
    /\ UNCHANGED <<owner, moved>>

Disconnect(c) ==
    /\ calls[c].phase # "done"
    /\ calls' = [calls EXCEPT ![c].phase = "done", ![c].answer = "closed"]
    /\ UNCHANGED <<owner, moved>>

Finished == /\ \A c \in Clients : calls[c].phase = "done"
            /\ UNCHANGED vars

Next ==
    \/ MoveAuthority
    \/ Finished
    \/ \E c \in Clients :
        \/ TakeSubmit(c) \/ SendSubmit(c) \/ RejectWaitingSubmit(c) \/ AcceptSubmit(c)
        \/ GetAcceptance(c) \/ Settle(c) \/ StartLookup(c) \/ TakeLookup(c) \/ SendLookup(c)
        \/ PendingLookup(c) \/ SuccessfulLookup(c) \/ FailedLookup(c)
        \/ Deadline(c) \/ Disconnect(c)

Spec == Init /\ [][Next]_vars /\ \A c \in Clients : WF_vars(Deadline(c))

\* OLAP-G07/Q01/Q02. The submit and receipt capacities are independent.
G07_BoundedExchanges ==
    Cardinality(SubmitHolders) <= Capacity /\ Cardinality(LookupHolders) <= Capacity

\* OLAP-G03/Q02/T04. A definite API-side refusal proves no Submit was sent.
G03_OverloadBeforeSend ==
    \A c \in Clients : calls[c].answer = "overloaded" => calls[c].sends = 0

\* OLAP-G07/Q04/Q06. Polling cannot cause a new submission.
G07_OncePerOperation == \A c \in Clients : calls[c].sends <= 1

\* OLAP-G05/T06. Successful observation requires the original terminal decision.
G05_TerminalProof ==
    \A c \in Clients : calls[c].answer = "succeeded" => calls[c].settled

\* OLAP-G07/Q04. Read observation has no ambiguous write outcome.
G07_DefiniteReadError == \A c \in Readers : calls[c].answer # "unknown"

\* OLAP-G07/Q04. The original timer remains enabled through retries.
G07_BoundedOperation == <>(\A c \in Clients : calls[c].phase = "done")

=============================================================================
