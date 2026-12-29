----------------------------- MODULE analytics -----------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* A-02 (#232): Track P — Bedrock Analytics end-to-end protocol
\* (docs/implementation-prototype/analytics/v1.md).
\*
\* Models one dataset's pipeline:
\*   3-slot ingest WAL (atomic quorum AcquireLeader / IngestAndAppend / AckCommit)
\*   -> Parquet flush upload (including concurrent stale-leader uploads)
\*   -> Catalog Actor SQLite txns (idempotent watermark-CAS RegisterFile, atomic compaction swap)
\*   -> WAL truncation gated on catalogWatermark
\*   -> Ephemeral queries with QueryBound-bounded snapshots & logical clock
\*   -> Delayed S3 GC gated on GraceTicks > QueryBound
\*   -> Single-slot wipe and repair on WipeSlotId (peers remain symmetric).
\*
\* Reservation and per-slot claim interleavings are verified in volume.tla (18 configs).
\* Here AcquireLeader acquires a 2-slot quorum atomically while keeping stale leaders active
\* so stale AckCommit fencing and stale UploadFlush races remain exercised.
\* Every committed batch is uniquely identified by its WAL sequence `seq \in 1..MaxSeq`.
\*
\* Bug names a deliberate bug for scripts/tlc.sh; "none" is the protocol.
\*   "ack_single_slot"           : AckCommit accepts 1 slot instead of a 2-of-3 quorum (NoLostAck)
\*   "register_no_watermark_cas" : RegisterFile skips start = catalogWatermark & idempotency (NoDuplicateFlush)
\*   "truncate_before_register"  : TruncateSlot drops committed WAL before catalogWatermark (NoEarlyTruncate)
\*   "compact_clobbers_late"     : CommitCompaction replaces all active files, dropping late arrivals (NoLostCompactedRows)
\*   "gc_no_grace"               : GcS3Object deletes REPLACED files without waiting GraceTicks (NoReadDeletedFile)
CONSTANTS Leaders, NoLeader, Peers, WipeSlotId, MaxEpoch, MaxSeq, MaxTime, GraceTicks, QueryBound,
          Wipes, Truncates, Compaction, Queries, MaxCompactions, Bug

ASSUME Cardinality(Peers) = 2 /\ WipeSlotId \notin Peers /\ NoLeader \notin Leaders
ASSUME MaxEpoch >= 1 /\ MaxSeq >= 1 /\ MaxTime >= 1
ASSUME GraceTicks >= 1 /\ QueryBound >= 0 /\ QueryBound < GraceTicks
ASSUME Wipes \in BOOLEAN /\ Truncates \in BOOLEAN /\ Compaction \in BOOLEAN /\ Queries \in BOOLEAN /\ MaxCompactions \in 0..2
ASSUME Bug \in {"none", "ack_single_slot", "register_no_watermark_cas",
                "truncate_before_register", "compact_clobbers_late", "gc_no_grace"}

VARIABLES
    \* 3 ingest WAL slots (Peers + WipeSlotId)
    promised, log, committed, flushed, wiped,
    \* Leaders & committed-entry oracle
    leaderEpoch, leaderActive, leaderWatermark, leaderLog, leaderCommitted, acked, ackedEpoch,
    \* S3 object store (bedrock-analytics-{home_region})
    s3Objects, pendingFlushes,
    \* Catalog Actor (SQLite state)
    catalogWatermark, manifest, compactionInFlight,
    \* Queries & discrete logical clock
    now, activeQueries

slotVars == <<promised, log, committed, flushed, wiped>>
leaderVars == <<leaderEpoch, leaderActive, leaderWatermark, leaderLog, leaderCommitted, acked, ackedEpoch>>
s3Vars == <<s3Objects, pendingFlushes>>
catalogVars == <<catalogWatermark, manifest, compactionInFlight>>
queryVars == <<now, activeQueries>>
vars == <<slotVars, leaderVars, s3Vars, catalogVars, queryVars>>

Slots == Peers \cup {WipeSlotId}
Alive(s) == s # WipeSlotId \/ wiped # "down"

LogEntry == [seq : 1..MaxSeq, epoch : 1..MaxEpoch]
PromiseRec == [e : 0..MaxEpoch, l : Leaders \cup {NoLeader}]
NoPromise == [e |-> 0, l |-> NoLeader]
FileIdType == [tier : {"raw", "compacted"}, start : 0..MaxSeq, end : 0..MaxSeq,
               epoch : 0..MaxEpoch, rows : SUBSET (1..MaxSeq)]
S3ObjType == [rows : SUBSET (1..MaxSeq), tier : {"raw", "compacted"}, deleted : BOOLEAN]
ManifestEntryType == [state : {"ACTIVE", "REPLACED"}, rows : SUBSET (1..MaxSeq),
                      tier : {"raw", "compacted"}, replacedAt : 0..MaxTime]
CompactionPlanType == [inputs : SUBSET FileIdType, outputId : FileIdType]
QueryType == [snapshot : SUBSET FileIdType, deadline : 0..MaxTime]

RawFid(start, end, ep) ==
    [tier |-> "raw", start |-> start, end |-> end, epoch |-> ep, rows |-> (start + 1)..end]
CompactFid(mergedRows) ==
    [tier |-> "compacted", start |-> 0, end |-> 0, epoch |-> 0, rows |-> mergedRows]

Put(fn, k, v) == [x \in DOMAIN fn \cup {k} |-> IF x = k THEN v ELSE fn[x]]
EmptyS3 == [x \in {} |-> [rows |-> {}, tier |-> "raw", deleted |-> FALSE]]
EmptyManifest == [x \in {} |-> [state |-> "ACTIVE", rows |-> {}, tier |-> "raw", replacedAt |-> 0]]

Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y
MaxSet(S) == CHOOSE x \in S : \A y \in S : y <= x

LastEntry(L) == IF L = <<>> THEN [seq |-> 0, epoch |-> 0]
                ELSE [seq |-> L[Len(L)].seq, epoch |-> L[Len(L)].epoch]

MoreAdvanced(L1, L2) ==
    LET a == LastEntry(L1)
        b == LastEntry(L2)
    IN a.epoch > b.epoch \/ (a.epoch = b.epoch /\ a.seq > b.seq)

MaxSeenEpoch ==
    MaxSet({promised[s].e : s \in Slots} \cup {leaderEpoch[k] : k \in Leaders})

ActiveFiles == {f \in DOMAIN manifest : manifest[f].state = "ACTIVE"}
ActiveRawFiles == {f \in ActiveFiles : manifest[f].tier = "raw"}

NextSeq(l) ==
    IF leaderLog[l] = <<>> THEN leaderWatermark[l] + 1
    ELSE leaderLog[l][Len(leaderLog[l])].seq + 1

RowsAfter(L, floor) ==
    LET Keep(e) == e.seq > floor
    IN SelectSeq(L, Keep)

QuorumCount == IF Bug = "ack_single_slot" THEN 1 ELSE 2

\* ---- Initial state ----
Init ==
    /\ promised = [s \in Slots |-> NoPromise]
    /\ log = [s \in Slots |-> <<>>]
    /\ committed = [s \in Slots |-> 0]
    /\ flushed = [s \in Slots |-> 0]
    /\ wiped = "none"
    /\ leaderEpoch = [l \in Leaders |-> 0]
    /\ leaderActive = [l \in Leaders |-> FALSE]
    /\ leaderWatermark = [l \in Leaders |-> 0]
    /\ leaderLog = [l \in Leaders |-> <<>>]
    /\ leaderCommitted = [l \in Leaders |-> 0]
    /\ acked = {}
    /\ ackedEpoch = [sq \in 1..MaxSeq |-> 0]
    /\ s3Objects = EmptyS3
    /\ pendingFlushes = {}
    /\ catalogWatermark = 0
    /\ manifest = EmptyManifest
    /\ compactionInFlight = {}
    /\ now = 0
    /\ activeQueries = {}

\* ---- Ingest WAL: Atomic Quorum Leader Acquisition ----
\* Leaves older leaders active at their stale epochs so stale AckCommit and UploadFlush still race.
AcquireLeader(l) ==
    LET e == MaxSeenEpoch + 1
        live == {s \in Slots : Alive(s)}
    IN /\ e <= MaxEpoch
       /\ \E Q \in SUBSET live :
            /\ Cardinality(Q) = 2
            /\ \A s \in Q : e > promised[s].e
            /\ LET logs == {log[s] : s \in Q}
                   best == CHOOSE L \in logs : \A M \in logs : ~MoreAdvanced(M, L)
                   wm == catalogWatermark
                   rec == RowsAfter(best, wm)
                   lastRec == IF rec = <<>> THEN wm ELSE rec[Len(rec)].seq
                   maxCom == MaxSet({committed[s] : s \in Q})
               IN /\ promised' = [s \in Slots |-> IF s \in Q THEN [e |-> e, l |-> l] ELSE promised[s]]
                  /\ leaderEpoch' = [leaderEpoch EXCEPT ![l] = e]
                  /\ leaderActive' = [leaderActive EXCEPT ![l] = TRUE]
                  /\ leaderWatermark' = [leaderWatermark EXCEPT ![l] = wm]
                  /\ leaderLog' = [leaderLog EXCEPT ![l] = rec]
                  /\ leaderCommitted' = [leaderCommitted EXCEPT ![l] = Max(wm, Min(maxCom, lastRec))]
    /\ UNCHANGED <<log, committed, flushed, wiped, acked, ackedEpoch, s3Vars, catalogVars, queryVars>>

\* ---- Ingest WAL: Append & Quorum Commit ----
IngestAndAppend(l) ==
    /\ leaderActive[l]
    /\ NextSeq(l) <= MaxSeq
    /\ leaderLog' = [leaderLog EXCEPT ![l] =
                         Append(@, [seq |-> NextSeq(l), epoch |-> leaderEpoch[l]])]
    /\ UNCHANGED <<slotVars, leaderEpoch, leaderActive, leaderWatermark, leaderCommitted,
                   acked, ackedEpoch, s3Vars, catalogVars, queryVars>>

\* 2-of-3 quorum fsync (or 1 slot under Bug = "ack_single_slot").
AckCommit(l) ==
    /\ leaderActive[l]
    /\ leaderLog[l] # <<>>
    /\ LET lastSeq == leaderLog[l][Len(leaderLog[l])].seq
           eligible == {s \in Slots : Alive(s) /\ promised[s] = [e |-> leaderEpoch[l], l |-> l]}
       IN \E Q \in SUBSET eligible :
            /\ Cardinality(Q) >= QuorumCount
            /\ \/ lastSeq > leaderCommitted[l]
               \/ \E s \in Q : committed[s] < lastSeq \/ log[s] # RowsAfter(leaderLog[l], flushed[s])
            /\ log' = [s \in Slots |-> IF s \in Q THEN RowsAfter(leaderLog[l], flushed[s]) ELSE log[s]]
            /\ committed' = [s \in Slots |-> IF s \in Q THEN Max(committed[s], lastSeq) ELSE committed[s]]
            /\ leaderCommitted' = [leaderCommitted EXCEPT ![l] = Max(@, lastSeq)]
            /\ acked' = acked \cup {leaderLog[l][i].seq : i \in DOMAIN leaderLog[l]}
            /\ ackedEpoch' = [sq \in 1..MaxSeq |->
                                IF ackedEpoch[sq] = 0
                                   /\ \E i \in DOMAIN leaderLog[l] : leaderLog[l][i].seq = sq
                                THEN leaderEpoch[l]
                                ELSE ackedEpoch[sq]]
    /\ UNCHANGED <<promised, flushed, wiped, leaderEpoch, leaderActive, leaderWatermark, leaderLog,
                   s3Vars, catalogVars, queryVars>>

\* ---- Flush to S3 & Catalog RegisterFile ----
UploadFlush(l) ==
    /\ leaderActive[l]
    /\ \E start \in {leaderWatermark[l], catalogWatermark} :
         /\ start < leaderCommitted[l]
         /\ \E end \in (start + 1)..leaderCommitted[l] :
              LET fid == RawFid(start, end, leaderEpoch[l])
              IN /\ fid \notin DOMAIN s3Objects
                 /\ fid.rows \subseteq {leaderLog[l][i].seq : i \in DOMAIN leaderLog[l]}
                 /\ s3Objects' = Put(s3Objects, fid, [rows |-> fid.rows, tier |-> "raw", deleted |-> FALSE])
                 /\ pendingFlushes' = pendingFlushes \cup {fid}
    /\ UNCHANGED <<slotVars, leaderVars, catalogVars, queryVars>>

\* Atomic Catalog txn: requires start = catalogWatermark, idempotent AlreadyRegistered when end <= catalogWatermark.
RegisterFile(fid) ==
    /\ fid \in pendingFlushes
    /\ IF Bug = "register_no_watermark_cas"
       THEN /\ manifest' = Put(manifest, fid, [state |-> "ACTIVE",
                                               rows |-> s3Objects[fid].rows,
                                               tier |-> "raw",
                                               replacedAt |-> 0])
            /\ catalogWatermark' = Max(catalogWatermark, fid.end)
            /\ pendingFlushes' = pendingFlushes \ {fid}
       ELSE \/ /\ fid.start = catalogWatermark
               /\ manifest' = Put(manifest, fid, [state |-> "ACTIVE",
                                                  rows |-> s3Objects[fid].rows,
                                                  tier |-> "raw",
                                                  replacedAt |-> 0])
               /\ catalogWatermark' = fid.end
               /\ pendingFlushes' = pendingFlushes \ {fid}
            \/ /\ fid.end <= catalogWatermark
               /\ pendingFlushes' = pendingFlushes \ {fid}
               /\ UNCHANGED <<manifest, catalogWatermark>>
            \/ /\ fid.start < catalogWatermark /\ fid.end > catalogWatermark
               /\ pendingFlushes' = pendingFlushes \ {fid}
               /\ UNCHANGED <<manifest, catalogWatermark>>
    /\ UNCHANGED <<slotVars, leaderVars, s3Objects, compactionInFlight, queryVars>>

\* ---- WAL Truncation ----
TruncateSlot(s, through) ==
    /\ Truncates
    /\ Alive(s)
    /\ through \in (flushed[s] + 1)..committed[s]
    /\ Bug = "truncate_before_register" \/ through <= catalogWatermark
    /\ flushed' = [flushed EXCEPT ![s] = through]
    /\ log' = [log EXCEPT ![s] = RowsAfter(@, through)]
    /\ UNCHANGED <<promised, committed, wiped, leaderVars, s3Vars, catalogVars, queryVars>>

\* ---- Single-Slot Wipe & Repair (WipeSlotId only, at most once) ----
WipeSlot ==
    /\ Wipes
    /\ wiped = "none"
    /\ (promised[WipeSlotId].e > 0 \/ log[WipeSlotId] # <<>>)
    /\ wiped' = "down"
    /\ promised' = [promised EXCEPT ![WipeSlotId] = NoPromise]
    /\ log' = [log EXCEPT ![WipeSlotId] = <<>>]
    /\ committed' = [committed EXCEPT ![WipeSlotId] = 0]
    /\ flushed' = [flushed EXCEPT ![WipeSlotId] = 0]
    /\ UNCHANGED <<leaderVars, s3Vars, catalogVars, queryVars>>

RepairSlot ==
    /\ Wipes
    /\ wiped = "down"
    /\ LET maxPromE == MaxSet({promised[p].e : p \in Peers})
           maxProm == CHOOSE x \in {promised[p] : p \in Peers} : x.e = maxPromE
           maxCom == MaxSet({committed[p] : p \in Peers})
           maxFl == MaxSet({flushed[p] : p \in Peers})
           peerLogs == {log[p] : p \in Peers}
           bestLog == CHOOSE L \in peerLogs : \A M \in peerLogs : ~MoreAdvanced(M, L)
       IN /\ wiped' = "repaired"
          /\ promised' = [promised EXCEPT ![WipeSlotId] = maxProm]
          /\ committed' = [committed EXCEPT ![WipeSlotId] = maxCom]
          /\ flushed' = [flushed EXCEPT ![WipeSlotId] = maxFl]
          /\ log' = [log EXCEPT ![WipeSlotId] = RowsAfter(bestLog, maxFl)]
    /\ UNCHANGED <<leaderVars, s3Vars, catalogVars, queryVars>>

\* ---- Compaction ----
PrepareCompaction ==
    /\ Compaction
    /\ Cardinality(compactionInFlight) < MaxCompactions
    /\ \E inputs \in SUBSET ActiveRawFiles :
         /\ inputs # {}
         /\ LET mergedRows == UNION {manifest[f].rows : f \in inputs}
                fid == CompactFid(mergedRows)
            IN /\ fid \notin DOMAIN s3Objects
               /\ s3Objects' = Put(s3Objects, fid, [rows |-> mergedRows, tier |-> "compacted", deleted |-> FALSE])
               /\ compactionInFlight' = compactionInFlight \cup {[inputs |-> inputs, outputId |-> fid]}
    /\ UNCHANGED <<slotVars, leaderVars, pendingFlushes, catalogWatermark, manifest, queryVars>>

CommitCompaction(plan) ==
    /\ Compaction
    /\ plan \in compactionInFlight
    /\ plan.outputId \in DOMAIN s3Objects
    /\ ~s3Objects[plan.outputId].deleted
    /\ IF Bug = "compact_clobbers_late" \/ (\A f \in plan.inputs : f \in ActiveFiles)
       THEN LET replaced == IF Bug = "compact_clobbers_late" THEN ActiveFiles ELSE plan.inputs
                updated == [f \in DOMAIN manifest |->
                              IF f \in replaced
                              THEN [manifest[f] EXCEPT !.state = "REPLACED", !.replacedAt = now]
                              ELSE manifest[f]]
            IN manifest' = Put(updated, plan.outputId, [state |-> "ACTIVE",
                                                        rows |-> s3Objects[plan.outputId].rows,
                                                        tier |-> "compacted",
                                                        replacedAt |-> 0])
       ELSE UNCHANGED manifest
    /\ compactionInFlight' = compactionInFlight \ {plan}
    /\ UNCHANGED <<slotVars, leaderVars, s3Vars, catalogWatermark, queryVars>>

\* ---- Queries & Discrete Clock ----
StartQuery ==
    /\ Queries
    /\ activeQueries = {}
    /\ ActiveFiles # {}
    /\ now + QueryBound <= MaxTime
    /\ activeQueries' = {[snapshot |-> ActiveFiles, deadline |-> now + QueryBound]}
    /\ UNCHANGED <<slotVars, leaderVars, s3Vars, catalogVars, now>>

FinishQuery(q) ==
    /\ Queries
    /\ q \in activeQueries
    /\ activeQueries' = activeQueries \ {q}
    /\ UNCHANGED <<slotVars, leaderVars, s3Vars, catalogVars, now>>

TickClock ==
    /\ Queries
    /\ now < MaxTime
    /\ (activeQueries # {} \/ \E f \in DOMAIN manifest : manifest[f].state = "REPLACED" /\ ~s3Objects[f].deleted)
    /\ \A q \in activeQueries : now < q.deadline
    /\ now' = now + 1
    /\ UNCHANGED <<slotVars, leaderVars, s3Vars, catalogVars, activeQueries>>

\* ---- Delayed S3 GC ----
GcS3Object(f) ==
    /\ Queries
    /\ f \in DOMAIN manifest
    /\ manifest[f].state = "REPLACED"
    /\ f \in DOMAIN s3Objects
    /\ ~s3Objects[f].deleted
    /\ Bug = "gc_no_grace" \/ now >= manifest[f].replacedAt + GraceTicks
    /\ s3Objects' = [s3Objects EXCEPT ![f].deleted = TRUE]
    /\ UNCHANGED <<slotVars, leaderVars, pendingFlushes, catalogVars, queryVars>>

Next ==
    \/ \E l \in Leaders : AcquireLeader(l) \/ IngestAndAppend(l) \/ AckCommit(l) \/ UploadFlush(l)
    \/ \E fid \in pendingFlushes : RegisterFile(fid)
    \/ \E s \in Slots : \E through \in 1..MaxSeq : TruncateSlot(s, through)
    \/ WipeSlot \/ RepairSlot
    \/ PrepareCompaction
    \/ \E plan \in compactionInFlight : CommitCompaction(plan)
    \/ StartQuery
    \/ \E q \in activeQueries : FinishQuery(q)
    \/ TickClock
    \/ \E f \in DOMAIN manifest : GcS3Object(f)

Spec == Init /\ [][Next]_vars

Sym == Permutations(Leaders) \cup Permutations(Peers)

\* ---- Safety invariants ----
TypeOK ==
    /\ promised \in [Slots -> PromiseRec]
    /\ \A s \in Slots : Len(log[s]) <= MaxSeq /\ \A i \in DOMAIN log[s] : log[s][i] \in LogEntry
    /\ committed \in [Slots -> 0..MaxSeq]
    /\ flushed \in [Slots -> 0..MaxSeq]
    /\ wiped \in {"none", "down", "repaired"}
    /\ leaderEpoch \in [Leaders -> 0..MaxEpoch]
    /\ leaderActive \in [Leaders -> BOOLEAN]
    /\ leaderWatermark \in [Leaders -> 0..MaxSeq]
    /\ \A l \in Leaders : Len(leaderLog[l]) <= MaxSeq /\ \A i \in DOMAIN leaderLog[l] : leaderLog[l][i] \in LogEntry
    /\ leaderCommitted \in [Leaders -> 0..MaxSeq]
    /\ acked \subseteq 1..MaxSeq
    /\ ackedEpoch \in [1..MaxSeq -> 0..MaxEpoch]
    /\ DOMAIN s3Objects \subseteq FileIdType /\ \A f \in DOMAIN s3Objects : s3Objects[f] \in S3ObjType
    /\ pendingFlushes \subseteq FileIdType
    /\ catalogWatermark \in 0..MaxSeq
    /\ DOMAIN manifest \subseteq FileIdType /\ \A f \in DOMAIN manifest : manifest[f] \in ManifestEntryType
    /\ compactionInFlight \subseteq CompactionPlanType
    /\ now \in 0..MaxTime
    /\ activeQueries \subseteq QueryType

\* 1. Every acked sequence above catalogWatermark stays on at least one live slot
\*    and in every later active leader's recovered WAL.
NoLostAck ==
    \A sq \in acked : sq > catalogWatermark =>
        /\ \E s \in Slots : Alive(s) /\ \E i \in DOMAIN log[s] : log[s][i].seq = sq
        /\ \A l \in Leaders :
               (leaderActive[l] /\ leaderEpoch[l] > ackedEpoch[sq]) =>
                   \E i \in DOMAIN leaderLog[l] : leaderLog[l][i].seq = sq

\* 2. Distinct ACTIVE manifest files never contain overlapping rows.
NoDuplicateFlush ==
    \A f1, f2 \in ActiveFiles : f1 # f2 => manifest[f1].rows \cap manifest[f2].rows = {}

\* 3. No slot truncates past the durable Catalog watermark.
NoEarlyTruncate ==
    \A s \in Slots : flushed[s] <= catalogWatermark

\* 4. Every acked sequence at or below catalogWatermark remains present in some ACTIVE manifest file.
NoLostCompactedRows ==
    \A sq \in acked : sq <= catalogWatermark =>
        \E f \in ActiveFiles : sq \in manifest[f].rows

\* 5. No active query snapshot ever references a deleted S3 object.
NoReadDeletedFile ==
    \A q \in activeQueries : \A f \in q.snapshot : ~s3Objects[f].deleted

\* ---- Non-vacuity reachability checks (expected violated with Bug = "none") ----
NeverCompacted ==
    ~(\E f \in ActiveFiles : manifest[f].tier = "compacted" /\ Cardinality(manifest[f].rows) >= 2)

NeverGcDeleted ==
    ~(\E f \in DOMAIN s3Objects : s3Objects[f].deleted)
=============================================================================
