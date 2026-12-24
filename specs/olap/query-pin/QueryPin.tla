------------------------------ MODULE QueryPin ------------------------------
(* How long a query may read the files it has pinned, and when clean-up may  *)
(* delete them. The pin is one object with an end time. Whoever runs the     *)
(* query (the keeper) extends it with a conditional write, the reader stops  *)
(* at the end by its own clock, and clean-up closes the pin with a           *)
(* conditional write once the end and the clock margin have passed by its    *)
(* clock. Nobody asks who is alive: a suspicion is always possible here.     *)
(* One tick stands for two seconds.                                          *)
EXTENDS Integers

CONSTANTS Lease, PeerSkew, ExtendUntil, Mutant

Offsets == (-PeerSkew)..PeerSkew
Margin == IF Mutant = "one_peer_skew" THEN PeerSkew ELSE 2 * PeerSkew
MaxEnd == ExtendUntil + PeerSkew + Lease
\* By then every clock has passed the last possible end and the margin.
LastTick == MaxEnd + 3 * PeerSkew + 1
Ends == (Lease - PeerSkew)..MaxEnd
None == -100

VARIABLES now, offsets, pin, wire, reader, sweeper, dropped, file
vars == <<now, offsets, pin, wire, reader, sweeper, dropped, file>>

Clock(who) == now + offsets[who]
\* A machine that does nothing for a while is a machine whose steps come late.
Reading == reader.phase \in {"ready", "checked"}

Init ==
    /\ now = 0
    /\ offsets \in [{"reader", "keeper", "sweeper"} -> Offsets]
    /\ pin = [ends |-> offsets["keeper"] + Lease, closed |-> FALSE]
    /\ wire = None
    /\ reader = [phase |-> "ready", ends |-> pin.ends]
    /\ sweeper = None
    /\ dropped = FALSE
    /\ file = TRUE

\* The extension is computed by the keeper's clock and may arrive much later.
SendExtension ==
    /\ Reading
    /\ wire = None
    /\ now <= ExtendUntil
    /\ wire' = Clock("keeper") + Lease
    /\ UNCHANGED <<now, offsets, pin, reader, sweeper, dropped, file>>

ApplyExtension ==
    /\ wire # None
    /\ pin' = IF ~pin.closed /\ wire > pin.ends
              THEN [pin EXCEPT !.ends = wire]
              ELSE IF Mutant = "extend_closed" THEN [pin EXCEPT !.ends = wire]
              ELSE pin
    /\ wire' = None
    /\ UNCHANGED <<now, offsets, reader, sweeper, dropped, file>>

LoseExtension ==
    /\ wire # None
    /\ wire' = None
    /\ UNCHANGED <<now, offsets, pin, reader, sweeper, dropped, file>>

\* The reader learns of an extension from the object, never from a message.
LookAtPin ==
    /\ reader.phase = "ready"
    /\ ~pin.closed \/ Mutant = "extend_closed"
    /\ reader' = [reader EXCEPT !.ends = pin.ends]
    /\ UNCHANGED <<now, offsets, pin, wire, sweeper, dropped, file>>

\* The check and the read are two steps, and a freeze can come between them.
CheckEnd ==
    /\ reader.phase = "ready"
    /\ Clock("reader") < reader.ends
    /\ reader' = [reader EXCEPT !.phase = "checked"]
    /\ UNCHANGED <<now, offsets, pin, wire, sweeper, dropped, file>>

ReadFile ==
    /\ reader.phase = "checked"
    /\ reader' = [reader EXCEPT !.phase = IF file THEN "ready" ELSE "missing"]
    /\ UNCHANGED <<now, offsets, pin, wire, sweeper, dropped, file>>

StopAtEnd ==
    /\ Reading
    /\ Clock("reader") >= reader.ends
    /\ reader' = [reader EXCEPT !.phase = "failed"]
    /\ UNCHANGED <<now, offsets, pin, wire, sweeper, dropped, file>>

\* The query answers and takes its pin away.
Finish ==
    /\ reader.phase = "ready"
    /\ reader' = [reader EXCEPT !.phase = "answered"]
    /\ pin' = [pin EXCEPT !.closed = TRUE]
    /\ UNCHANGED <<now, offsets, wire, sweeper, dropped, file>>

Crash ==
    /\ Reading
    /\ reader' = [reader EXCEPT !.phase = "gone"]
    /\ UNCHANGED <<now, offsets, pin, wire, sweeper, dropped, file>>

DropTable ==
    /\ ~dropped
    /\ dropped' = TRUE
    /\ UNCHANGED <<now, offsets, pin, wire, reader, sweeper, file>>

\* Clean-up reads the pin, and closes it only if it is still what it read.
SeeEnded ==
    /\ ~pin.closed
    /\ sweeper # pin.ends
    /\ \/ Clock("sweeper") >= pin.ends + Margin
       \/ Mutant = "suspicion_is_proof"
    /\ sweeper' = pin.ends
    /\ UNCHANGED <<now, offsets, pin, wire, reader, dropped, file>>

ClosePin ==
    /\ sweeper # None
    /\ ~pin.closed
    /\ pin.ends = sweeper \/ Mutant = "close_without_condition"
    /\ Mutant # "wait_for_reader" \/ ~Reading
    /\ pin' = [pin EXCEPT !.closed = TRUE]
    /\ UNCHANGED <<now, offsets, wire, reader, sweeper, dropped, file>>

DeleteFile ==
    /\ dropped /\ file
    /\ pin.closed
    /\ file' = FALSE
    /\ UNCHANGED <<now, offsets, pin, wire, reader, sweeper, dropped>>

Tick ==
    /\ now < LastTick
    /\ now' = now + 1
    /\ UNCHANGED <<offsets, pin, wire, reader, sweeper, dropped, file>>

ClockHorizon == now = LastTick /\ UNCHANGED vars

Next ==
    \/ SendExtension \/ ApplyExtension \/ LoseExtension
    \/ LookAtPin \/ CheckEnd \/ ReadFile \/ StopAtEnd \/ Finish \/ Crash
    \/ DropTable \/ SeeEnded \/ ClosePin \/ DeleteFile \/ Tick \/ ClockHorizon

\* Only time and clean-up go on for sure. A frozen reader or keeper never
\* has to take another step.
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Tick) /\ WF_vars(SeeEnded) /\ WF_vars(ClosePin) /\ WF_vars(DeleteFile)

TypeOK ==
    /\ now \in 0..LastTick
    /\ offsets \in [{"reader", "keeper", "sweeper"} -> Offsets]
    /\ pin \in [ends : Ends, closed : BOOLEAN]
    /\ wire \in Ends \cup {None}
    /\ reader \in [phase : {"ready", "checked", "missing", "failed", "answered", "gone"},
                   ends : Ends]
    /\ sweeper \in Ends \cup {None}
    /\ dropped \in BOOLEAN /\ file \in BOOLEAN

\* OLAP-G04 (T05). While the pin holds by the reader's clock, its files are there.
HeldPinHasFile == (Reading /\ Clock("reader") < reader.ends) => file
\* OLAP-G04. A file that is gone is always explained by the end of the pin, so
\* the query says that its time was over and never that data is damaged.
MissingMeansEnded == reader.phase = "missing" => Clock("reader") >= reader.ends
\* OLAP-G06 (T06). A closed pin stays closed, whatever arrives later.
ClosedIsFinal == [][pin.closed => pin' = pin]_vars

\* OLAP-G06. A frozen or dead query does not keep the files of a dropped table.
DroppedFileEventuallyDeleted == dropped ~> ~file
=============================================================================
