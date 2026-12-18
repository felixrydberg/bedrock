------------------------------ MODULE kv_actor ------------------------------
EXTENDS Naturals, Sequences, FiniteSets, TLC
\* #126 / S-18: KV semantics above the existing fenced volume quorum protocol.
CONSTANTS MaxSeq, MaxTime, MaxHolders, Quota, RetryWindow, EventWindow,
          CacheWindow, ValueWindow, Spread, Bug
Keys == {1, 2}
\* #88 / B-41: a hot key is spread over several cell value caches, each filled by its own fetch.
Caches == 1..Spread
Ids == {1, 2}
EmptyRow == [value |-> 0, expiry |-> 0, bytes |-> 0]
EmptyRows == [k \in Keys |-> EmptyRow]
EmptyRetry == [revision |-> 0, expiry |-> 0]
EmptyDB == [revision |-> 0, rows |-> EmptyRows, bytes |-> 0,
            retries |-> [id \in Ids |-> EmptyRetry], events |-> [s \in {} |-> s]]
EmptyFill == [cache |-> 1, key |-> 1, row |-> EmptyRow, revision |-> 0, at |-> 0]
\* at starts the entry's window; born is the actor fetch its row came from. They differ only if caches copy.
EmptyCache == [row |-> EmptyRow, revision |-> 0, until |-> 0, at |-> 0, born |-> 0]
VARIABLES history, buffered, durable, pending, acknowledged, now, holder,
          flight, cache, highWater, minimumOK, visibilityOK, retryOK
vars == <<history, buffered, durable, pending, acknowledged, now, holder,
          flight, cache, highWater, minimumOK, visibilityOK, retryOK>>

RowsAt(s) == IF s = 0 THEN EmptyRows ELSE history[s].rows
Bytes(rows) == rows[1].bytes + rows[2].bytes
Visible(row, at) == IF row.value # 0 /\ row.expiry > at THEN row.value ELSE 0
Latest(id, s) == LET matches == {i \in 1..s : history[i].id = id}
                 IN IF matches = {} THEN 0
                    ELSE CHOOSE i \in matches : \A j \in matches : j <= i
RetryAt(id, s) == LET i == Latest(id, s)
                 IN IF i = 0 THEN EmptyRetry
                    ELSE [revision |-> i, expiry |-> history[i].at + RetryWindow]
OriginalResult(id, s) == LET i == Latest(id, s)
                        IN [revision |-> i, committedAt |-> history[i].at]
LiveRetry(id) == durable.retries[id].revision > 0 /\ durable.retries[id].expiry > now
\* Key 2 lives one unit longer, so a cached row's end can come from its own expiry or from the cache window.
NewRow(k, s) == [value |-> s, expiry |-> now + ValueWindow + k - 1, bytes |-> k + s]
Mutate(rows, mode, s) == CASE mode = "put" -> [rows EXCEPT ![1] = NewRow(1, s)]
                           [] mode = "bulk" -> [k \in Keys |-> NewRow(k, s)]
                           [] OTHER -> [rows EXCEPT ![1] = EmptyRow]

Init == /\ history = <<>> /\ buffered = EmptyDB /\ durable = EmptyDB
        /\ pending = 0 /\ acknowledged = {} /\ now = 0 /\ holder = 1
        /\ flight = EmptyFill /\ cache = [c \in Caches |-> [k \in Keys |-> EmptyCache]]
        /\ highWater = [c \in Caches |-> [k \in Keys |-> 0]]
        /\ minimumOK = TRUE /\ visibilityOK = TRUE /\ retryOK = TRUE

\* Data, namespace revision, exact physical bytes, retry and event form one entry.
Stage(id, mode) ==
    /\ pending = 0 /\ buffered = durable /\ ~LiveRetry(id)
    /\ durable.revision < MaxSeq
    /\ LET s == durable.revision + 1
           rows == Mutate(durable.rows, mode, s)
           event == [id |-> id, rows |-> rows, at |-> now]
       IN /\ (Bytes(rows) <= Quota \/ Bug = "quota")
          /\ history' = Append(history, event)
          /\ buffered' = [revision |-> s,
                rows |-> IF Bug = "bulk" /\ mode = "bulk"
                         THEN [rows EXCEPT ![2] = durable.rows[2]] ELSE rows,
                bytes |-> IF Bug = "bytes" THEN durable.bytes + Bytes(rows) ELSE Bytes(rows),
                retries |-> IF Bug = "staged-retry" THEN durable.retries
                            ELSE [durable.retries EXCEPT
                                ![id] = [revision |-> s, expiry |-> now + RetryWindow]],
                events |-> IF Bug = "staged-event" THEN durable.events
                           ELSE [i \in DOMAIN durable.events \cup {s} |->
                                   IF i = s THEN event ELSE durable.events[i]]]
          /\ pending' = s
    /\ UNCHANGED <<durable, acknowledged, now, holder, flight, cache,
                    highWater, minimumOK, visibilityOK, retryOK>>

\* Commit abstracts the existing majority-fsynced, single-writer volume entry.
Commit == /\ pending > durable.revision
          /\ durable' = IF Bug = "torn" THEN [buffered EXCEPT !.rows = durable.rows]
                        ELSE buffered
          /\ UNCHANGED <<history, buffered, pending, acknowledged, now, holder,
                          flight, cache, highWater, minimumOK, visibilityOK, retryOK>>
Ack == /\ pending > 0
       /\ pending <= (IF Bug = "ack" THEN buffered.revision ELSE durable.revision)
       /\ acknowledged' = acknowledged \cup {pending} /\ pending' = 0
       /\ UNCHANGED <<history, buffered, durable, now, holder, flight, cache,
                       highWater, minimumOK, visibilityOK, retryOK>>

\* A claim no-op/holder move opens only committed state, without a KV revision.
Move == /\ holder < MaxHolders /\ holder' = holder + 1
        /\ LET recovered == IF Bug = "claim"
                            THEN [durable EXCEPT !.revision = @ + 1] ELSE durable
           IN /\ durable' = recovered /\ buffered' = recovered
        /\ history' = SubSeq(history, 1, durable.revision) /\ pending' = 0
        /\ UNCHANGED <<acknowledged, now, flight, cache, highWater,
                        minimumOK, visibilityOK, retryOK>>

Retry(id) == /\ pending = 0 /\ buffered = durable /\ LiveRetry(id)
             /\ LET result == [revision |-> IF Bug = "retry-result" THEN durable.revision
                                            ELSE durable.retries[id].revision,
                               committedAt |-> IF Bug = "retry-time" THEN now
                                               ELSE history[durable.retries[id].revision].at]
                IN retryOK' = (retryOK /\ result = OriginalResult(id, durable.revision))
             /\ durable' = IF Bug = "retry-expiry" THEN
                   [durable EXCEPT !.retries[id].expiry = now + RetryWindow] ELSE durable
             /\ buffered' = durable'
             /\ UNCHANGED <<history, pending, acknowledged, now, holder, flight,
                             cache, highWater, minimumOK, visibilityOK>>

\* Cleanup may lag arbitrarily; expiry is enforced logically even without it.
Cleanup == /\ pending = 0 /\ buffered = durable
           /\ durable' = [durable EXCEPT
                !.events = [s \in {i \in DOMAIN durable.events :
                    history[i].at + EventWindow > now /\ Bug # "events"} |-> durable.events[s]],
                !.retries = [id \in Ids |-> IF LiveRetry(id) /\ Bug # "retry-drop"
                                          THEN durable.retries[id] ELSE EmptyRetry]]
           /\ buffered' = durable'
           /\ UNCHANGED <<history, pending, acknowledged, now, holder, flight,
                           cache, highWater, minimumOK, visibilityOK, retryOK>>

\* Network responses can be delayed across writes, expiry and holder changes.
Fetch(c, k) == /\ flight' = [cache |-> c, key |-> k, row |-> durable.rows[k],
                         revision |-> durable.revision, at |-> now]
            /\ UNCHANGED <<history, buffered, durable, pending, acknowledged,
                            now, holder, cache, highWater, minimumOK, visibilityOK, retryOK>>
\* Each cache keeps its own revision high-water mark; caches never copy from each other, since a copy would restart
\* the window. Reads across caches may therefore return an older live version after a newer one. Absences are never
\* cached: after a delete, a cache keeps its older row until its window or the row's expiry ends.
Fill(response) == /\ response.row.value # 0
        /\ (response.revision >= highWater[response.cache][response.key] \/ Bug = "cache-regress")
        /\ LET deadline == response.at + CacheWindow + (IF Bug = "cache-ttl" THEN 1 ELSE 0)
               until == IF deadline < response.row.expiry THEN deadline ELSE response.row.expiry
           IN cache' = [cache EXCEPT ![response.cache][response.key] =
                 [row |-> response.row, revision |-> response.revision,
                  until |-> until, at |-> response.at, born |-> response.at]]
        /\ highWater' = [highWater EXCEPT ![response.cache][response.key] =
             IF @ > response.revision THEN @ ELSE response.revision]
        /\ UNCHANGED <<history, buffered, durable, pending, acknowledged, now,
                        holder, flight, minimumOK, visibilityOK, retryOK>>
\* Never enabled in the protocol: filling a cache from another cache's answer restarts the window (bug cache-copy).
Copy(from, to, k) ==
    /\ Bug = "cache-copy" /\ cache[from][k].until > now
    /\ cache[from][k].revision >= highWater[to][k]
    /\ LET row == cache[from][k].row
           until == IF row.expiry < now + CacheWindow THEN row.expiry ELSE now + CacheWindow
       IN cache' = [cache EXCEPT ![to][k] = [cache[from][k] EXCEPT !.at = now, !.until = until]]
    /\ highWater' = [highWater EXCEPT ![to][k] = cache[from][k].revision]
    /\ UNCHANGED <<history, buffered, durable, pending, acknowledged, now,
                    holder, flight, minimumOK, visibilityOK, retryOK>>
HolderRead(k, minimum) ==
    /\ durable.revision >= minimum
    /\ minimumOK' = (minimumOK /\ durable.revision >= minimum)
    /\ visibilityOK' = (visibilityOK /\
          ((IF Bug = "expired" THEN durable.rows[k].value ELSE Visible(durable.rows[k], now))
           = Visible(RowsAt(durable.revision)[k], now)))
    /\ UNCHANGED <<history, buffered, durable, pending, acknowledged, now,
                    holder, flight, cache, highWater, retryOK>>
CacheRead(c, k, minimum) ==
    /\ cache[c][k].until > now
    /\ (cache[c][k].revision >= minimum \/ Bug = "minimum")
    /\ minimumOK' = (minimumOK /\ cache[c][k].revision >= minimum)
    /\ visibilityOK' = (visibilityOK /\
          (Visible(cache[c][k].row, now) = Visible(RowsAt(cache[c][k].revision)[k], now)))
    /\ UNCHANGED <<history, buffered, durable, pending, acknowledged, now,
                    holder, flight, cache, highWater, retryOK>>
Tick == /\ now < MaxTime /\ now' = now + 1
        /\ UNCHANGED <<history, buffered, durable, pending, acknowledged, holder,
                        flight, cache, highWater, minimumOK, visibilityOK, retryOK>>

Next == \/ \E id \in Ids, mode \in {"put", "bulk", "delete"} : Stage(id, mode)
        \/ Commit \/ Ack \/ Move \/ Cleanup \/ Tick \/ Fill(flight)
        \/ \E id \in Ids : Retry(id)
        \/ \E c \in Caches, k \in Keys :
              Fetch(c, k) \/ Fill([cache |-> c, key |-> k, row |-> durable.rows[k],
                                  revision |-> durable.revision, at |-> now])
        \/ \E k \in Keys, minimum \in 0..MaxSeq : HolderRead(k, minimum)
        \/ \E c \in Caches, k \in Keys, minimum \in 0..MaxSeq : CacheRead(c, k, minimum)
        \/ \E from, to \in Caches, k \in Keys : Copy(from, to, k)
Spec == Init /\ [][Next]_vars

Consistent(db) == /\ db.revision \in 0..Len(history)
                  /\ db.rows = RowsAt(db.revision)
                  /\ db.bytes = Bytes(db.rows)
                  /\ \A id \in Ids : db.retries[id] \in {EmptyRetry, RetryAt(id, db.revision)}
                  /\ \A s \in DOMAIN db.events : s \in 1..db.revision /\ db.events[s] = history[s]
AtomicBuffered == /\ Consistent(buffered)
                  /\ pending > durable.revision =>
                       LET staged == history[pending]
                       IN /\ buffered.retries[staged.id] =
                               [revision |-> pending, expiry |-> staged.at + RetryWindow]
                          /\ pending \in DOMAIN buffered.events
                          /\ buffered.events[pending] = staged
AtomicCommitted == Consistent(durable)
OrderedRevisions == /\ durable.revision <= buffered.revision
                    /\ buffered.revision = Len(history)
                    /\ buffered.revision <= durable.revision + 1
NoLostAck == acknowledged \subseteq 1..durable.revision
ExactQuota == /\ buffered.bytes = Bytes(buffered.rows) /\ durable.bytes = Bytes(durable.rows)
              /\ buffered.bytes <= Quota /\ durable.bytes <= Quota
RetryProtection == \A id \in Ids :
    RetryAt(id, durable.revision).expiry > now => durable.retries[id] = RetryAt(id, durable.revision)
RetryOriginalResult == retryOK
YoungEventsSurvive == \A s \in 1..durable.revision :
    history[s].at + EventWindow > now => s \in DOMAIN durable.events
CacheMonotonic == \A c \in Caches, k \in Keys : cache[c][k].revision = highWater[c][k]
CacheLifetime == \A c \in Caches, k \in Keys :
    /\ cache[c][k].until <= cache[c][k].at + CacheWindow
    /\ cache[c][k].row.value # 0 => cache[c][k].until <= cache[c][k].row.expiry
\* No cache serves a row for longer than one window after the actor fetch it came from, however it got there.
CacheAge == \A c \in Caches, k \in Keys : cache[c][k].until <= cache[c][k].born + CacheWindow
ReadMinimum == minimumOK
\* Reachability, not safety: TLC must find two live caches holding different revisions of a key, the accepted
\* non-monotonic read across a spread key (kv.md §16). Checked only with Spread > 1.
SpreadAgree == \A c, d \in Caches, k \in Keys :
    (cache[c][k].until > now /\ cache[d][k].until > now) => cache[c][k].revision = cache[d][k].revision
ReadVisibility == visibilityOK
=============================================================================
