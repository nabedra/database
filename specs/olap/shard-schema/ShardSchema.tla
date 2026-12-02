---------------------------- MODULE ShardSchema ----------------------------
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS WriterCount, ShardCount, MaxUploadFailures, Mutant

Writers == 1..WriterCount
Shards == 1..ShardCount
Phases == {"legacy", "added", "renamed", "dropped", "readded"}
WriteKinds == {"omit", "null", "value", "extend", "missing_key"}
Decided == {"committed", "conflict", "invalid"}
WriteStates == {"new", "pending"} \cup Decided
ColumnNames == {"key", "note", "memo", ""}
Null == 0
NoColumn == [id |-> 0, name |-> ""]
Key == [id |-> 1, name |-> "key"]
Note == [id |-> 2, name |-> "note"]
Memo == [Note EXCEPT !.name = "memo"]
NewNote == [Note EXCEPT !.id = 3]

AllowedEdits(phase) ==
    CASE phase = "legacy" -> {"added"}
      [] phase = "added" -> {"renamed", "dropped"}
      [] phase = "renamed" -> {"dropped"}
      [] phase = "dropped" -> {"readded"}
      [] OTHER -> {}

ExpectedColumn(phase) ==
    CASE phase = "added" -> Note
      [] phase = "renamed" -> Memo
      [] phase = "readded" -> NewNote
      [] OTHER -> NoColumn

EditedColumn(phase) ==
    IF phase = "readded" /\ Mutant = "reuse_dropped_id"
    THEN Note
    ELSE ExpectedColumn(phase)

VisibleColumns(optional) == {Key} \cup ({optional} \ {NoColumn})

Cell(column, value) == [id |-> column.id, name |-> column.name, value |-> value]
KeyValue(w, s) == 1 + w * ShardCount + s
NoteValue(w, s) == 1 + KeyValue(w, s)
Row(w, s, kind, column) ==
    [writer |-> w,
     range |-> s,
     cells |-> (IF kind = "missing_key" THEN {} ELSE {Cell(Key, KeyValue(w, s))}) \cup
               (IF kind \in {"omit", "missing_key"} THEN {}
                ELSE {Cell(column, IF kind = "null" THEN Null ELSE NoteValue(w, s))})]

LegacyRows == [s \in Shards |->
    IF s = 1 THEN {Row(0, range, "omit", NoColumn) : range \in Shards} ELSE {}]

VARIABLES history, writes, edit, uploadFailures, pin, scans

vars == <<history, writes, edit, uploadFailures, pin, scans>>
Version == Len(history)
TableHead == history[Version]

PhysicalShards(head) == IF head.split THEN Shards ELSE {1}
RowsForRange(head, s) == {row \in head.rows[IF head.split THEN s ELSE 1] : row.range = s}

NewEdit == [base |-> 0, target |-> "legacy"]
NewWrite == [status |-> "new", base |-> 0, kind |-> "omit",
             bound |-> NoColumn, encoded |-> NoColumn, uploaded |-> {}]

Init ==
    /\ history = <<[phase |-> "legacy", column |-> NoColumn, split |-> FALSE, rows |-> LegacyRows,
                    base |-> 0, writer |-> 0, uploaded |-> {}]>>
    /\ writes = [w \in Writers |-> NewWrite]
    /\ edit = NewEdit
    /\ uploadFailures = 0
    /\ pin = 0
    /\ scans = {}

\* OLAP-G01/G02. An edit and a write both capture the same table head.
CaptureEdit(target) ==
    /\ edit = NewEdit
    /\ target \in AllowedEdits(TableHead.phase)
    /\ edit' = [base |-> Version, target |-> target]
    /\ UNCHANGED <<history, writes, uploadFailures, pin, scans>>

RetryEdit ==
    /\ edit.base # 0
    /\ edit.base # Version
    /\ edit' = IF history[edit.base].phase = TableHead.phase
               THEN [edit EXCEPT !.base = Version]
               ELSE NewEdit
    /\ UNCHANGED <<history, writes, uploadFailures, pin, scans>>

PublishEdit ==
    /\ edit.base # 0
    /\ (edit.base = Version \/ Mutant = "skip_edit_cas")
    /\ history' = Append(history, [history[edit.base] EXCEPT
           !.phase = edit.target, !.column = EditedColumn(edit.target),
           !.base = edit.base, !.writer = 0, !.uploaded = {}])
    /\ edit' = NewEdit
    /\ UNCHANGED <<writes, uploadFailures, pin, scans>>

CaptureWrite(w, kind) ==
    LET bound == CASE kind \in {"omit", "missing_key"} -> NoColumn
                    [] kind = "extend" -> Note
                    [] OTHER -> TableHead.column
        valid == kind # "missing_key" \/ Mutant = "skip_required_key"
    IN /\ writes[w].status = "new"
       /\ CASE kind \in {"omit", "missing_key"} -> TRUE
             [] kind = "extend" -> TableHead.phase = "legacy"
             [] OTHER -> TableHead.column # NoColumn
       /\ writes' = [writes EXCEPT ![w] = IF ~valid
           THEN [NewWrite EXCEPT !.status = "invalid"]
           ELSE
              [status |-> "pending", base |-> Version, kind |-> kind,
               bound |-> bound, encoded |-> bound, uploaded |-> {}]]
       /\ UNCHANGED <<history, edit, uploadFailures, pin, scans>>

RebaseColumn(write) ==
    IF /\ Mutant = "rebind_by_name"
       /\ write.kind \in {"null", "value"}
       /\ TableHead.column.name = write.bound.name
    THEN TableHead.column
    ELSE write.bound

WriteFits(write, column) ==
    CASE write.kind \in {"omit", "missing_key"} -> TRUE
      [] write.kind = "extend" -> TableHead.phase = "legacy"
      [] OTHER -> column.id = TableHead.column.id

RetryWrite(w) ==
    LET write == writes[w]
        column == RebaseColumn(write)
    IN /\ write.status = "pending"
       /\ write.base # Version
       /\ IF Mutant = "stall_stale_write"
           THEN UNCHANGED writes
           ELSE writes' = [writes EXCEPT ![w] =
                    [write EXCEPT !.status = IF WriteFits(write, column)
                                             THEN "pending" ELSE "conflict",
                                  !.base = Version, !.encoded = column, !.uploaded = {}]]
       /\ UNCHANGED <<history, edit, uploadFailures, pin, scans>>

\* Only successful uploads of the current attempt can enter its manifest.
\* A failed attempt can leave objects in storage. Readers enumerate the head.
UploadShard(w, s) ==
    /\ writes[w].status = "pending"
    /\ s \notin writes[w].uploaded
    /\ writes' = [writes EXCEPT ![w].uploaded = @ \cup {s}]
    /\ UNCHANGED <<history, edit, uploadFailures, pin, scans>>

FailUpload(w) ==
    /\ writes[w].status = "pending"
    /\ uploadFailures < MaxUploadFailures
    /\ uploadFailures' = uploadFailures + 1
    /\ writes' = [writes EXCEPT ![w].uploaded = {}]
    /\ UNCHANGED <<history, edit, pin, scans>>

PublishWrite(w) ==
    LET write == writes[w]
        base == history[write.base]
        extendsSchema == write.kind = "extend"
        visible == IF extendsSchema /\ Mutant = "split_schema_data" THEN {} ELSE write.uploaded
    IN /\ write.status = "pending"
       /\ (write.base = Version \/ Mutant = "skip_write_cas")
       /\ (write.uploaded = Shards \/
           (Mutant = "partial_shards" /\ write.uploaded # {}))
       /\ history' = Append(history,
              [phase |-> IF extendsSchema THEN "added" ELSE base.phase,
               column |-> IF extendsSchema THEN write.encoded ELSE base.column,
               split |-> TRUE,
               rows |-> [s \in Shards |->
                   (IF Mutant = "drop_range_on_split" /\ ~base.split /\ s # 1
                    THEN {} ELSE RowsForRange(base, s)) \cup
                   (IF s \in visible THEN {Row(w, s, write.kind, write.encoded)} ELSE {})],
               base |-> write.base, writer |-> w, uploaded |-> write.uploaded])
       /\ writes' = [writes EXCEPT ![w].status = "committed", ![w].uploaded = {}]
       /\ UNCHANGED <<edit, uploadFailures, pin, scans>>

\* OLAP-G06. Every shard of one read uses the captured schema and manifest.
OpenSnapshot ==
    /\ pin = 0
    /\ pin' = Version
    /\ UNCHANGED <<history, writes, edit, uploadFailures, scans>>

Lookup(row, column) ==
    LET cells == {cell \in row.cells :
                  IF Mutant = "read_by_name" THEN cell.name = column.name
                  ELSE cell.id = column.id}
    IN IF cells = {}
       THEN IF Mutant = "default_missing" THEN 99 ELSE Null
       ELSE (CHOOSE cell \in cells : TRUE).value

ScanShard(s) ==
    LET revision == IF Mutant = "read_latest_head" THEN Version ELSE pin
        snapshot == history[revision]
        columns == VisibleColumns(snapshot.column)
    IN /\ pin # 0
       /\ s \in PhysicalShards(history[pin])
       /\ s \notin {scan.shard : scan \in scans}
       /\ scans' = scans \cup
             {[shard |-> s, revision |-> revision, columns |-> columns,
               rows |-> {[writer |-> row.writer,
                          cells |-> {Cell(column, Lookup(row, column)) : column \in columns}]
                         : row \in snapshot.rows[s]}]}
       /\ UNCHANGED <<history, writes, edit, uploadFailures, pin>>

Finished ==
    /\ TableHead.phase = "readded"
    /\ edit = NewEdit
    /\ \A w \in Writers : writes[w].status \in Decided
    /\ pin # 0
    /\ Cardinality(scans) = Cardinality(PhysicalShards(history[pin]))
    /\ UNCHANGED vars

Next ==
    \/ \E target \in Phases : CaptureEdit(target)
    \/ RetryEdit
    \/ PublishEdit
    \/ \E w \in Writers :
        \/ \E kind \in WriteKinds : CaptureWrite(w, kind)
        \/ RetryWrite(w)
        \/ \E s \in Shards : UploadShard(w, s)
        \/ FailUpload(w)
        \/ PublishWrite(w)
    \/ OpenSnapshot
    \/ \E s \in Shards : ScanShard(s)
    \/ Finished

Spec ==
    /\ Init
    /\ [][Next]_vars
    /\ WF_vars(RetryEdit)
    /\ WF_vars(PublishEdit)
    /\ \A w \in Writers :
        /\ WF_vars(RetryWrite(w))
        /\ WF_vars(PublishWrite(w))
        /\ \A s \in Shards : WF_vars(UploadShard(w, s))

Columns == [id : 0..3, name : ColumnNames]
Cells == [id : 1..3, name : ColumnNames, value : 0..(99 + WriterCount * ShardCount)]
Rows == [writer : {0} \cup Writers, range : Shards, cells : SUBSET Cells]
ResultRows == [writer : {0} \cup Writers, cells : SUBSET Cells]

TypeOK ==
    /\ Version > 0
    /\ TableHead \in [phase : Phases, column : Columns, split : BOOLEAN,
                      rows : [Shards -> SUBSET Rows], base : 0..(Version - 1),
                      writer : {0} \cup Writers, uploaded : SUBSET Shards]
    /\ writes \in [Writers -> [status : WriteStates, base : 0..Version,
                                kind : WriteKinds, bound : Columns, encoded : Columns,
                                uploaded : SUBSET Shards]]
    /\ edit \in [base : 0..Version, target : Phases]
    /\ uploadFailures \in 0..MaxUploadFailures
    /\ pin \in 0..Version
    /\ scans \subseteq [shard : Shards, revision : 1..Version,
                        columns : SUBSET Columns, rows : SUBSET ResultRows]

\* OLAP-G01 (T01/T02). A successful write installs exactly its complete
\* shard set and intended schema in one revision. A pure edit keeps all rows.
\* TLC checks each immutable revision when it becomes the head.
G01_AtomicPublication ==
    IF Version = 1 THEN TRUE
    ELSE
        LET before == history[Version - 1]
            after == TableHead
            w == after.writer
        IN IF w = 0
           THEN /\ after.phase \in AllowedEdits(before.phase)
                /\ after.split = before.split
                /\ after.rows = before.rows
           ELSE LET write == writes[w]
                    extendsSchema == write.kind = "extend"
                    previousRows == UNION {before.rows[s] : s \in PhysicalShards(before)}
                IN /\ after.uploaded = Shards
                   /\ after.split
                   /\ IF extendsSchema
                       THEN /\ before.phase = "legacy"
                            /\ after.phase = "added"
                            /\ after.column = Note
                       ELSE /\ after.phase = before.phase
                            /\ after.column = before.column
                   /\ \A s \in Shards :
                       after.rows[s] =
                           {row \in previousRows : row.range = s} \cup
                           {Row(w, s, write.kind, write.encoded)}

\* OLAP-G01 (T01/T06). Required values are validated before publication.
RequiredKeyPresent ==
    \A s \in PhysicalShards(TableHead) :
        \A row \in TableHead.rows[s] :
            \E cell \in row.cells : cell.id = Key.id /\ cell.value # Null

\* OLAP-G02 (T03). The conditional write compares the table revision, not
\* just the schema revision. This also covers two data writers on one schema.
G02_HeadCAS ==
    TableHead.base = Version - 1

\* Draft OLAP identity guarantees (T03/T06, U01). Rename keeps the ID,
\* re-add allocates a fresh ID, and a captured write never changes its target.
StableColumnIds ==
    TableHead.column = ExpectedColumn(TableHead.phase)

StableWriteBindings ==
    LET w == TableHead.writer
    IN IF w = 0 THEN TRUE
       ELSE LET write == writes[w]
            IN /\ write.encoded.id = write.bound.id
               /\ write.kind \in {"null", "value"} =>
                      write.bound.id = history[Version - 1].column.id

G06_PinnedSnapshot ==
    \A scan \in scans :
        /\ scan.revision = pin
        /\ scan.shard \in PhysicalShards(history[pin])
        /\ scan.columns = VisibleColumns(history[pin].column)

\* A missing stable ID reads as NULL, regardless of names or legacy layout.
\* Existing cells, including explicit NULL, keep their values.
ExpectedCell(row, column) ==
    LET values == {cell.value : cell \in {c \in row.cells : c.id = column.id}}
    IN Cell(column, CHOOSE value \in IF values = {} THEN {Null} ELSE values : TRUE)

G06_NullableProjection ==
    \A scan \in scans :
        scan.rows =
            {[writer |-> row.writer,
              cells |-> {ExpectedCell(row, column) : column \in scan.columns}]
             : row \in history[pin].rows[scan.shard]}

\* OLAP-G02 (T03). An in-flight edit or write settles after finite contention
\* and upload failures. A conflict is a terminal write decision.
G02_PendingSettles ==
    /\ (edit.base # 0) ~> (edit = NewEdit)
    /\ \A w \in Writers :
        (writes[w].status = "pending") ~> (writes[w].status \in Decided)

=============================================================================
