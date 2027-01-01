----------------------------- MODULE analytics -----------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* A-02 (#232): Track P, the Bedrock Analytics pipeline of one dataset, from ingest to delayed S3 deletion.
\* analytics.md describes the state machine, the rules the code must keep, and what the model leaves out.
\*
\* The home source WAL is modeled slot by slot. A WAL in DirectSources commits a batch in one step instead: the second
\* source WAL (e.g. a second DC in home_region) always, the home source in the configs that check the catalog. A batch is
\* the entry [src, seq, epoch]: two leaders can give one sequence to different batches, so checks compare entries, not
\* sequences.
\*
\* Bug names a deliberate bug for scripts/tlc.sh; "none" is the protocol.
\*   "ack_single_slot"           : one slot's fsync commits (NoLostAck)
\*   "commit_old_epoch"          : an entry of an earlier epoch commits once two slots hold it (NoLostAck)
\*   "repaired_votes"            : a repaired slot counts towards quorums at once (NoLostAck)
\*   "stale_watermark"           : a new leader ignores what its slots truncated (NoLostCompactedRows)
\*   "recover_committed"         : a new leader takes its whole recovered log as committed (NoLostCompactedRows)
\*   "flush_uncommitted"         : a flush takes entries above the commit point (NoLostCompactedRows)
\*   "register_no_watermark_cas" : RegisterFile does not compare the flush with the watermark (NoDuplicateFlush)
\*   "register_gap"              : RegisterFile takes a flush that starts above the watermark (NoLostCompactedRows)
\*   "register_per_file"         : each hour's file of a flush registers alone (NoLostCompactedRows)
\*   "register_one_watermark"    : both source WALs share one watermark (NoLostCompactedRows)
\*   "register_reactivates"      : a repeated RegisterFile makes its files ACTIVE again (NoDuplicateFlush)
\*   "truncate_before_register"  : a slot drops committed entries above the watermark (NoEarlyTruncate)
\*   "compact_clobbers_late"     : CommitCompaction replaces every ACTIVE file (NoLostCompactedRows)
\*   "gc_no_grace"               : GcS3Object does not wait GraceTicks (NoReadDeletedFile)
CONSTANTS Leaders, NoLeader, Peers, WipeSlotId, MaxEpoch, MaxSeq, DirectSources, MaxPending, MaxHours, MaxTime,
          GraceTicks, QueryBound, Wipes, Truncates, Compaction, Queries, MaxCompactions, Bug

ASSUME Cardinality(Peers) = 2 /\ WipeSlotId \notin Peers /\ NoLeader \notin Leaders
ASSUME MaxEpoch >= 1 /\ MaxSeq >= 1 /\ MaxPending >= 0 /\ MaxHours >= 1 /\ MaxTime >= 1
ASSUME DirectSources \subseteq {"home", "remote"} /\ ("home" \in DirectSources => Leaders = {})
ASSUME GraceTicks >= 1 /\ QueryBound >= 0 /\ QueryBound < GraceTicks
ASSUME Wipes \in BOOLEAN /\ Truncates \in BOOLEAN /\ Compaction \in BOOLEAN /\ Queries \in BOOLEAN
ASSUME MaxCompactions \in 0..2
ASSUME Bug \in {"none", "ack_single_slot", "commit_old_epoch", "repaired_votes", "stale_watermark", "recover_committed",
                "flush_uncommitted", "register_no_watermark_cas", "register_gap", "register_per_file",
                "register_one_watermark", "register_reactivates", "truncate_before_register", "compact_clobbers_late",
                "gc_no_grace"}

VARIABLES
    \* Three ingest WAL slots (Peers + WipeSlotId)
    promised, log, committed, flushed, wiped,
    \* Leaders. leaderAcks[l][s] is the last sequence slot s fsynced for l's current epoch: l keeps counting it after s
    \* is wiped or promises a newer leader.
    leaderEpoch, leaderWatermark, leaderLog, leaderAcks, leaderCommitted,
    \* What clients were told: acked entries, and the leader epoch that first acked each home sequence
    acked, ackedEpoch,
    \* Uploaded flushes whose RegisterFile call is outstanding
    pendingFlushes,
    \* 2-level encrypted S3 CAS manifest catalog (`_catalog/current.bin` + child manifests), one watermark per source WAL
    catalogWatermark, manifest, compactionInFlight,
    \* Queries & discrete logical clock
    now, activeQueries

slotVars == <<promised, log, committed, flushed, wiped>>
leaderVars == <<leaderEpoch, leaderWatermark, leaderLog, leaderAcks, leaderCommitted>>
ackVars == <<acked, ackedEpoch>>
catalogVars == <<catalogWatermark, manifest, compactionInFlight>>
queryVars == <<now, activeQueries>>
vars == <<slotVars, leaderVars, ackVars, pendingFlushes, catalogVars, queryVars>>

Home == "home"
Remote == "remote"
Sources == {Home, Remote}

Slots == Peers \cup {WipeSlotId}
Alive(s) == s # WipeSlotId \/ wiped # "down"
\* A repaired slot takes claims and appends, but counts towards no quorum until it is "voting" again (volume.md).
Votes(s) == Alive(s) /\ (s # WipeSlotId \/ wiped # "repaired" \/ Bug = "repaired_votes")

Entries == [src : Sources, seq : 1..MaxSeq, epoch : 1..MaxEpoch]
PromiseRec == [e : 0..MaxEpoch, l : Leaders \cup {NoLeader}]
FlushType == [src : Sources, start : 0..MaxSeq, end : 1..MaxSeq, epoch : 1..MaxEpoch, hours : 1..MaxHours,
              rows : SUBSET Entries]
FileIdType == [tier : {"raw", "compacted"}, start : 0..MaxSeq, end : 0..MaxSeq, epoch : 0..MaxEpoch,
               rows : SUBSET Entries]
ManifestEntryType == [state : {"ACTIVE", "REPLACED", "DELETED"}, replacedAt : 0..MaxTime]
CompactionPlanType == [inputs : SUBSET FileIdType, outputId : FileIdType]
QueryType == [snapshot : SUBSET FileIdType, deadline : 0..MaxTime]

Max(x, y) == IF x > y THEN x ELSE y
Min(x, y) == IF x < y THEN x ELSE y
MaxSet(S) == CHOOSE x \in S : \A y \in S : y <= x
Range(L) == {L[i] : i \in DOMAIN L}

LastSeq(L) == IF L = <<>> THEN 0 ELSE L[Len(L)].seq
LastEpoch(L) == IF L = <<>> THEN 0 ELSE L[Len(L)].epoch
MoreAdvanced(L, M) == LastEpoch(L) > LastEpoch(M) \/ (LastEpoch(L) = LastEpoch(M) /\ LastSeq(L) > LastSeq(M))
RowsAfter(L, floor) == LET Keep(x) == x.seq > floor IN SelectSeq(L, Keep)

Active(l) == leaderEpoch[l] > 0
Mine(l) == [e |-> leaderEpoch[l], l |-> l]
Watermark(src) == catalogWatermark[IF Bug = "register_one_watermark" THEN Home ELSE src]
AckedFrom(src) == {x \in acked : x.src = src}
QuorumCount == IF Bug = "ack_single_slot" THEN 1 ELSE 2

\* A flush writes one Parquet file per hour partition its rows fall in.
FilesOf(fl) ==
    {[tier |-> "raw", start |-> fl.start, end |-> fl.end, epoch |-> fl.epoch,
      rows |-> {x \in fl.rows : x.seq % fl.hours = h}] : h \in {y.seq % fl.hours : y \in fl.rows}}
CompactFid(rows) == [tier |-> "compacted", start |-> 0, end |-> 0, epoch |-> 0, rows |-> rows]
ActiveFiles == {f \in DOMAIN manifest : manifest[f].state = "ACTIVE"}
WithActive(m, files) ==
    [f \in DOMAIN m \cup files |-> IF f \in files THEN [state |-> "ACTIVE", replacedAt |-> 0] ELSE m[f]]

Init ==
    /\ promised = [s \in Slots |-> [e |-> 0, l |-> NoLeader]]
    /\ log = [s \in Slots |-> <<>>]
    /\ committed = [s \in Slots |-> 0]
    /\ flushed = [s \in Slots |-> 0]
    /\ wiped = "none"
    /\ leaderEpoch = [l \in Leaders |-> 0]
    /\ leaderWatermark = [l \in Leaders |-> 0]
    /\ leaderLog = [l \in Leaders |-> <<>>]
    /\ leaderAcks = [l \in Leaders |-> [s \in Slots |-> 0]]
    /\ leaderCommitted = [l \in Leaders |-> 0]
    /\ acked = {}
    /\ ackedEpoch = [sq \in 1..MaxSeq |-> 0]
    /\ pendingFlushes = {}
    /\ catalogWatermark = [src \in Sources |-> 0]
    /\ manifest = [f \in {} |-> [state |-> "ACTIVE", replacedAt |-> 0]]
    /\ compactionInFlight = {}
    /\ now = 0
    /\ activeQueries = {}

\* ---- Ingest WAL ----
\* Epoch reservation and claim as one step at two voting slots; volume.tla checks their interleavings. Older leaders
\* keep running at their epochs. The leader read the catalog's watermark some time before, so `read` is any value it has
\* had, and the leader starts at the highest of that and what its slots truncated through.
AcquireLeader(l) ==
    LET e == MaxSet({promised[s].e : s \in Slots} \cup {leaderEpoch[k] : k \in Leaders}) + 1
    IN /\ e <= MaxEpoch
       /\ \E Q \in SUBSET {s \in Slots : Votes(s)}, read \in 0..catalogWatermark[Home] :
            /\ Cardinality(Q) = 2
            /\ LET logs == {log[s] : s \in Q}
                   best == CHOOSE L \in logs : \A M \in logs : ~MoreAdvanced(M, L)
                   start == IF Bug = "stale_watermark" THEN read ELSE MaxSet({read} \cup {flushed[s] : s \in Q})
                   recovered == RowsAfter(best, start)
                   known == IF Bug = "recover_committed" THEN LastSeq(recovered) ELSE MaxSet({committed[s] : s \in Q})
               IN /\ promised' = [s \in Slots |-> IF s \in Q THEN [e |-> e, l |-> l] ELSE promised[s]]
                  /\ leaderEpoch' = [leaderEpoch EXCEPT ![l] = e]
                  /\ leaderWatermark' = [leaderWatermark EXCEPT ![l] = start]
                  /\ leaderLog' = [leaderLog EXCEPT ![l] = recovered]
                  /\ leaderAcks' = [leaderAcks EXCEPT ![l] = [s \in Slots |-> 0]]
                  /\ leaderCommitted' = [leaderCommitted EXCEPT ![l] = Max(start, Min(known, LastSeq(recovered)))]
    /\ UNCHANGED <<log, committed, flushed, wiped, ackVars, pendingFlushes, catalogVars, queryVars>>

\* The slot outside the claim's quorum promises the leader later.
JoinSlot(l, s) ==
    /\ Active(l) /\ Alive(s)
    /\ promised[s].e < leaderEpoch[l]
    /\ promised' = [promised EXCEPT ![s] = Mine(l)]
    /\ UNCHANGED <<log, committed, flushed, wiped, leaderVars, ackVars, pendingFlushes, catalogVars, queryVars>>

IngestAndAppend(l) ==
    /\ Active(l)
    /\ LET next == Max(LastSeq(leaderLog[l]), leaderWatermark[l]) + 1
       IN /\ next <= MaxSeq
          /\ leaderLog' = [leaderLog EXCEPT ![l] = Append(@, [src |-> Home, seq |-> next, epoch |-> leaderEpoch[l]])]
    /\ UNCHANGED <<slotVars, leaderEpoch, leaderWatermark, leaderAcks, leaderCommitted, ackVars, pendingFlushes,
                   catalogVars, queryVars>>

\* The highest entry of the leader's own epoch that two slots fsynced. It commits the entries before it.
CommitPoint(l, acks) ==
    MaxSet({leaderCommitted[l]} \cup
           {x.seq : x \in {y \in Range(leaderLog[l]) :
                             /\ y.epoch = leaderEpoch[l] \/ Bug = "commit_old_epoch"
                             /\ Cardinality({s \in Slots : acks[s] >= y.seq}) >= QuorumCount}})

\* One slot fsyncs the leader's log and learns the leader's commit point. The leader acknowledges in the same step when
\* that completes a quorum.
Replicate(l, s) ==
    /\ Active(l) /\ Alive(s) /\ leaderLog[l] # <<>>
    /\ promised[s] = Mine(l)
    /\ LET base == Max(flushed[s], leaderWatermark[l])
           acks == IF Votes(s) THEN [leaderAcks[l] EXCEPT ![s] = LastSeq(leaderLog[l])] ELSE leaderAcks[l]
           point == CommitPoint(l, acks)
           done == {x \in Range(leaderLog[l]) : x.seq <= point}
       IN /\ \/ acks # leaderAcks[l] \/ log[s] # RowsAfter(leaderLog[l], base) \/ committed[s] < leaderCommitted[l]
          /\ log' = [log EXCEPT ![s] = RowsAfter(leaderLog[l], base)]
          /\ flushed' = [flushed EXCEPT ![s] = base]
          /\ committed' = [committed EXCEPT ![s] = MaxSet({@, base, leaderCommitted[l]})]
          /\ leaderAcks' = [leaderAcks EXCEPT ![l] = acks]
          /\ leaderCommitted' = [leaderCommitted EXCEPT ![l] = point]
          /\ IF point > leaderCommitted[l]
             THEN /\ acked' = acked \cup done
                  /\ ackedEpoch' = [sq \in 1..MaxSeq |-> IF ackedEpoch[sq] = 0 /\ \E x \in done : x.seq = sq
                                                         THEN leaderEpoch[l] ELSE ackedEpoch[sq]]
             ELSE UNCHANGED ackVars
          \* A claim above the repaired slot's floor has committed an entry of its own.
          /\ wiped' = IF s = WipeSlotId /\ wiped = "repaired"
                         /\ \E x \in Range(leaderLog[l]) : x.epoch = leaderEpoch[l] /\ x.seq <= leaderCommitted[l]
                      THEN "voting" ELSE wiped
    /\ UNCHANGED <<promised, leaderEpoch, leaderWatermark, leaderLog, pendingFlushes, catalogVars, queryVars>>

DirectIngest(src) ==
    /\ Cardinality(AckedFrom(src)) < MaxSeq
    /\ acked' = acked \cup {[src |-> src, seq |-> Cardinality(AckedFrom(src)) + 1, epoch |-> 1]}
    /\ UNCHANGED <<slotVars, leaderVars, ackedEpoch, pendingFlushes, catalogVars, queryVars>>

\* ---- Flush to S3 & Catalog RegisterFile ----
\* Uploads the files of one flush, the entries of `from` in (start, end].
Upload(src, epoch, from, start, end) ==
    /\ Cardinality(pendingFlushes) < MaxPending
    /\ \E hours \in 1..Min(MaxHours, end - start) :
        LET fl == [src |-> src, start |-> start, end |-> end, epoch |-> epoch, hours |-> hours,
                   rows |-> {x \in from : x.seq > start /\ x.seq <= end}]
        IN /\ {x.seq : x \in fl.rows} = (start + 1)..end
           /\ fl \notin pendingFlushes
           /\ ~(FilesOf(fl) \subseteq DOMAIN manifest)
           /\ pendingFlushes' = pendingFlushes \cup {fl}
           /\ UNCHANGED <<slotVars, leaderVars, ackVars, catalogVars, queryVars>>

\* A flush starts where the leader started, at the watermark, or after a flush of its own that is not registered yet.
Starts(src, epoch, first) ==
    {first, Watermark(src)} \cup {fl.end : fl \in {g \in pendingFlushes : g.src = src /\ g.epoch = epoch}}

UploadFlush(l) ==
    /\ Active(l)
    /\ \E start \in Starts(Home, leaderEpoch[l], leaderWatermark[l]) :
         \E end \in (start + 1)..(IF Bug = "flush_uncommitted" THEN LastSeq(leaderLog[l]) ELSE leaderCommitted[l]) :
           Upload(Home, leaderEpoch[l], Range(leaderLog[l]), start, end)

UploadDirect(src) ==
    \E start \in Starts(src, 1, 0) : \E end \in (start + 1)..Cardinality(AckedFrom(src)) :
        Upload(src, 1, AckedFrom(src), start, end)

\* One Catalog transaction for all files of a flush. It compares the flush with the watermark of its source WAL. The
\* answer can get lost, so a registered flush may stay pending and be sent again. A flush above the watermark waits.
RegisterFile(fl) ==
    /\ fl \in pendingFlushes
    /\ LET src == IF Bug = "register_one_watermark" THEN Home ELSE fl.src
           at == catalogWatermark[src]
           Register(files) == /\ manifest' = WithActive(manifest, files)
                              /\ catalogWatermark' = [catalogWatermark EXCEPT ![src] = Max(at, fl.end)]
       IN IF Bug = "register_no_watermark_cas"
          THEN Register(FilesOf(fl)) /\ pendingFlushes' = pendingFlushes \ {fl}
          ELSE \/ /\ fl.start = at \/ (Bug = "register_gap" /\ fl.start > at)
                  /\ IF Bug = "register_per_file" THEN \E f \in FilesOf(fl) : Register({f}) ELSE Register(FilesOf(fl))
                  /\ pendingFlushes' \in {pendingFlushes, pendingFlushes \ {fl}}
               \* AlreadyRegistered (end <= at), or rejected because it overlaps the watermark.
               \/ /\ fl.start < at
                  /\ manifest' = IF Bug = "register_reactivates" /\ fl.end <= at
                                 THEN WithActive(manifest, FilesOf(fl) \cap DOMAIN manifest) ELSE manifest
                  /\ pendingFlushes' = pendingFlushes \ {fl}
                  /\ UNCHANGED catalogWatermark
    /\ UNCHANGED <<slotVars, leaderVars, ackVars, compactionInFlight, queryVars>>

\* ---- WAL Truncation ----
TruncateSlot(s) ==
    /\ Truncates /\ Alive(s)
    /\ \E through \in (flushed[s] + 1)..committed[s] :
         /\ Bug = "truncate_before_register" \/ through <= Watermark(Home)
         /\ flushed' = [flushed EXCEPT ![s] = through]
         /\ log' = [log EXCEPT ![s] = RowsAfter(@, through)]
    /\ UNCHANGED <<promised, committed, wiped, leaderVars, ackVars, pendingFlushes, catalogVars, queryVars>>

\* ---- Single-Slot Wipe & Repair (WipeSlotId only, at most once) ----
WipeSlot ==
    /\ Wipes /\ wiped = "none" /\ promised[WipeSlotId].e > 0
    /\ wiped' = "down"
    /\ promised' = [promised EXCEPT ![WipeSlotId] = [e |-> 0, l |-> NoLeader]]
    /\ log' = [log EXCEPT ![WipeSlotId] = <<>>]
    /\ committed' = [committed EXCEPT ![WipeSlotId] = 0]
    /\ flushed' = [flushed EXCEPT ![WipeSlotId] = 0]
    /\ UNCHANGED <<leaderVars, ackVars, pendingFlushes, catalogVars, queryVars>>

\* Copies from both peers. The highest promise becomes a floor without a holder, so only a later claim appends here.
RepairSlot ==
    /\ wiped = "down"
    /\ LET best == CHOOSE L \in {log[p] : p \in Peers} : \A p \in Peers : ~MoreAdvanced(log[p], L)
           through == MaxSet({flushed[p] : p \in Peers})
       IN /\ wiped' = "repaired"
          /\ promised' = [promised EXCEPT ![WipeSlotId] =
                              [e |-> MaxSet({promised[p].e : p \in Peers}), l |-> NoLeader]]
          /\ committed' = [committed EXCEPT ![WipeSlotId] = MaxSet({committed[p] : p \in Peers})]
          /\ flushed' = [flushed EXCEPT ![WipeSlotId] = through]
          /\ log' = [log EXCEPT ![WipeSlotId] = RowsAfter(best, through)]
    /\ UNCHANGED <<leaderVars, ackVars, pendingFlushes, catalogVars, queryVars>>

\* ---- Compaction ----
\* Inputs may be compacted files: the daily merge reads the hourly merges' output.
PrepareCompaction ==
    /\ Compaction
    /\ Cardinality(compactionInFlight) < MaxCompactions
    /\ \E inputs \in (SUBSET ActiveFiles) \ {{}} :
         LET output == CompactFid(UNION {f.rows : f \in inputs})
         IN /\ output \notin DOMAIN manifest
            /\ \A plan \in compactionInFlight : plan.outputId # output
            /\ compactionInFlight' = compactionInFlight \cup {[inputs |-> inputs, outputId |-> output]}
    /\ UNCHANGED <<slotVars, leaderVars, ackVars, pendingFlushes, catalogWatermark, manifest, queryVars>>

CommitCompaction(plan) ==
    /\ plan \in compactionInFlight
    /\ IF Bug = "compact_clobbers_late" \/ plan.inputs \subseteq ActiveFiles
       THEN LET replaced == IF Bug = "compact_clobbers_late" THEN ActiveFiles ELSE plan.inputs
            IN manifest' = WithActive([f \in DOMAIN manifest |->
                                          IF f \in replaced THEN [state |-> "REPLACED", replacedAt |-> now]
                                                            ELSE manifest[f]], {plan.outputId})
       ELSE UNCHANGED manifest
    /\ compactionInFlight' = compactionInFlight \ {plan}
    /\ UNCHANGED <<slotVars, leaderVars, ackVars, pendingFlushes, catalogWatermark, queryVars>>

\* ---- Queries & Discrete Clock ----
StartQuery ==
    /\ Queries
    /\ activeQueries = {}
    /\ ActiveFiles # {}
    /\ now + QueryBound <= MaxTime
    /\ activeQueries' = {[snapshot |-> ActiveFiles, deadline |-> now + QueryBound]}
    /\ UNCHANGED <<slotVars, leaderVars, ackVars, pendingFlushes, catalogVars, now>>

FinishQuery(q) ==
    /\ q \in activeQueries
    /\ activeQueries' = activeQueries \ {q}
    /\ UNCHANGED <<slotVars, leaderVars, ackVars, pendingFlushes, catalogVars, now>>

TickClock ==
    /\ Queries
    /\ now < MaxTime
    /\ activeQueries # {} \/ \E f \in DOMAIN manifest : manifest[f].state = "REPLACED"
    /\ \A q \in activeQueries : now < q.deadline
    /\ now' = now + 1
    /\ UNCHANGED <<slotVars, leaderVars, ackVars, pendingFlushes, catalogVars, activeQueries>>

\* ---- Delayed S3 GC ----
GcS3Object(f) ==
    /\ Queries
    /\ manifest[f].state = "REPLACED"
    /\ Bug = "gc_no_grace" \/ now >= manifest[f].replacedAt + GraceTicks
    /\ manifest' = [manifest EXCEPT ![f] = [state |-> "DELETED", replacedAt |-> 0]]
    /\ UNCHANGED <<slotVars, leaderVars, ackVars, pendingFlushes, catalogWatermark, compactionInFlight, queryVars>>

Next ==
    \/ \E l \in Leaders : \/ AcquireLeader(l) \/ IngestAndAppend(l) \/ UploadFlush(l)
                          \/ \E s \in Slots : JoinSlot(l, s) \/ Replicate(l, s)
    \/ \E src \in DirectSources : DirectIngest(src) \/ UploadDirect(src)
    \/ \E fl \in pendingFlushes : RegisterFile(fl)
    \/ \E s \in Slots : TruncateSlot(s)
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
    /\ \A s \in Slots : Range(log[s]) \subseteq Entries
    /\ committed \in [Slots -> 0..MaxSeq]
    /\ flushed \in [Slots -> 0..MaxSeq]
    /\ wiped \in {"none", "down", "repaired", "voting"}
    /\ leaderEpoch \in [Leaders -> 0..MaxEpoch]
    /\ leaderWatermark \in [Leaders -> 0..MaxSeq]
    /\ \A l \in Leaders : Range(leaderLog[l]) \subseteq Entries
    /\ leaderAcks \in [Leaders -> [Slots -> 0..MaxSeq]]
    /\ leaderCommitted \in [Leaders -> 0..MaxSeq]
    /\ acked \subseteq Entries
    /\ ackedEpoch \in [1..MaxSeq -> 0..MaxEpoch]
    /\ pendingFlushes \subseteq FlushType
    /\ catalogWatermark \in [Sources -> 0..MaxSeq]
    /\ DOMAIN manifest \subseteq FileIdType /\ \A f \in DOMAIN manifest : manifest[f] \in ManifestEntryType
    /\ compactionInFlight \subseteq CompactionPlanType
    /\ now \in 0..MaxTime
    /\ activeQueries \subseteq QueryType

\* 1. Every acked entry of the slot-by-slot WAL above the watermark is on a live slot and in every later leader's log.
NoLostAck ==
    \A x \in acked : x.src = Home /\ x.src \notin DirectSources /\ x.seq > Watermark(Home) =>
        /\ \E s \in Slots : Alive(s) /\ x \in Range(log[s])
        /\ \A l \in Leaders : leaderEpoch[l] > ackedEpoch[x.seq] => x \in Range(leaderLog[l])

\* 2. No two ACTIVE files hold the same sequence of one source.
NoDuplicateFlush ==
    \A f, g \in ActiveFiles : f # g => \A x \in f.rows, y \in g.rows : x.src # y.src \/ x.seq # y.seq

\* 3. No slot truncates past its source's watermark.
NoEarlyTruncate ==
    \A s \in Slots : flushed[s] <= Watermark(Home)

\* 4. Every acked entry at or below its source's watermark, which the WAL may drop, is in an ACTIVE file.
NoLostCompactedRows ==
    \A x \in acked : x.seq <= Watermark(x.src) => \E f \in ActiveFiles : x \in f.rows

\* 5. No active query's snapshot holds a deleted S3 object.
NoReadDeletedFile ==
    \A q \in activeQueries : \A f \in q.snapshot : manifest[f].state # "DELETED"

\* ---- Reachability checks: TLC must find each violated with Bug = "none" ----
NeverCompacted ==
    ~\E f \in ActiveFiles : f.tier = "compacted" /\ Cardinality(f.rows) >= 2

\* A compacted file was itself compacted.
NeverRecompacted ==
    ~\E f \in DOMAIN manifest : f.tier = "compacted" /\ manifest[f].state # "ACTIVE"

NeverGcDeleted ==
    ~\E f \in DOMAIN manifest : manifest[f].state = "DELETED"

NeverVotesAgain ==
    wiped # "voting"
=============================================================================
