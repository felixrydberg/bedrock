# S-18 KV actor safety model

`kv_actor.tla` models #126 / S-18's namespace semantics on the existing volume
protocol. `Commit` abstracts a complete entry replicated to the fenced holder's
SSD quorum, not an S3 flush. `Move` discards an uncommitted candidate and opens the
committed state. The volume models remain responsible for claims, fencing,
quorum intersection, recovery, cold storage and handoff; this model introduces no
new quorum protocol and does not re-prove those properties.

One namespace has two keys and two retry identities. Each accepted single-key or
bulk mutation creates one namespace revision with a complete reference snapshot,
fixed original commit time and retry result. Buffered and committed state
must match that snapshot, including exact physical byte accounting. Replacing a
key subtracts its old size; deletion subtracts its full size. Expired physical
rows remain charged until removed. Oversized requests are disabled. Byte sizes
are small abstract units; real API limits, checked arithmetic, namespace/tenant
authorization and wire validation require Rust tests.
Quota is fixed throughout a trace, starting from an empty namespace. External
quota decreases and the resulting already-over-quota state are outside this
model: production permits a write in that state only when its physical bytes do
not increase after expiry cleanup. Rust acceptance checks cover that admission
rule; this model introduces no dynamic quota or control-plane protocol.
The snapshot history is an oracle: production keeps no copy of a mutation (#247).
While an entry is staged but not committed, `AtomicBuffered` requires both its
exact retry result, rather than merely checking any record that
happens to be present. Cleanup is still legal after commitment and acknowledgement.

Only a data mutation allocates a namespace revision. Claims and recovery do not.
Acknowledgement requires committed progress. The model can commit without
acknowledging, recover on another holder, commit another request, and retry the
first identity. Its response must retain the original revision and commit time,
checked against the original history entry independently of the stored retry
expiry. Retention must preserve that expiry too. Expired retry identities may be
reused. Retry cleanup can lag indefinitely and must preserve young records.
The configured units compress the real fixed 24-hour retry window; changing the model constants does
not configure production retention. Data-row compaction is omitted: it may remove
expired physical rows and adjust bytes atomically without allocating a revision.

Holder reads prove the namespace revision for both presence and absence. Cache
fetches carry that proof and their original fetch time through a delayed network
response. A later-arriving response cannot regress a key's cache revision, even
after expiry. Cache deadlines are bounded by both the original fetch time plus
the cache window (60 seconds in production), and the value's expiry. Reads never
return expired values and a minimum-revision cache read requires its proof to meet
the minimum. Ordinary cache reads may return a still-live older version.
Read and retry responses update Boolean safety monitors instead of retaining all
response tuples, keeping observations from multiplying the reachable state space.

`Spread` is the number of cell value caches a key may be read from (#88 / B-41). Each cache keeps its own revision
high-water mark and window, and caches never copy from each other. The four original configurations keep one cache.
`kv_actor-spread` checks two caches with two revisions, two time units and one holder (holder moves do not touch the
caches), and only the cache bugs: the other eleven are writer bugs the original configurations already catch. Four
(stale overwrite, extended TTL, unproved minimum, expired read) need one cache. The fifth, `cache-copy`, needs two: it
fills a cache from another cache's answer, which restarts the window. `CacheAge` catches it by bounding each entry by
the actor fetch it came from (`born`), where `CacheLifetime` uses the entry's own window. This configuration alone has
a cache window of two, so that a copy can start after the fetch. Key 2's rows live one unit longer than `ValueWindow`, so
a cached value can outlive the window and both window bugs break their invariants on values. Caches never store
absences, as in `bedrock-kv`: after a delete, a cache keeps its older row until its window or the row's expiry ends. Its
`SpreadAgree` entry is a reachability check, not a safety property: TLC must find two live caches holding different
revisions of one key, the accepted non-monotonic read across a spread key.

All configurations use the same safety invariants, plus `CacheAge` with two caches; all but `kv_actor-spread` check the fifteen deliberate bugs:

| Configuration | Revisions | Time | Holders | Quota |
| --- | ---: | ---: | ---: | ---: |
| `kv_actor.cfg` | 3 | 4 | 2 | 5 |
| `kv_actor-local.cfg` | 2 | 4 | 2 | 5 |
| `kv_actor-overwrite.cfg` | 3 | 4 | 2 | 7 |
| `kv_actor-review.cfg` | 3 | 3 | 2 | 7 |
| `kv_actor-spread.cfg` (two caches) | 2 | 2 | 1 | 5 |

The original full and local configurations retain their committed bounds. With
quota 5 a bulk at revision 1 fills both keys, but a bulk at revision 2 costs 7 and
cannot be accepted. The additional quota-7 configurations allow a committed row
to be overwritten by an accepted two-key bulk, including replacement-byte
accounting. The separate review configuration limits time to 3. It keeps three
revisions so the quota-bypass bug can exceed quota 7, and two holders to exercise
recovery and the deliberate claim bug. Three time units allow a retry identity to
expire before its reuse for the third revision.

Safety invariants cover both sides of the atomic commit, revision ordering, committed
acknowledgement, quota, retry retention/results, cache monotonicity
and lifetime, minimum reads and value/absence visibility. There is no fairness or
liveness claim. Listing pagination, directory deletion, multiple namespaces,
production resource limits and the runtime/sandbox binding contract require
implementation acceptance checks.

Every deliberate bug is registered in `scripts/tlc.sh`: partial bulk application,
torn commit, early acknowledgement, claim-induced revision, double-counted bytes,
quota bypass, lost/renewed retry, retry returning the latest revision, stale cache overwrite, extended cache TTL, unproved minimum reads,
expired-value reads, one cache copying another, a missing staged retry record,
and a retry reporting a later commit time while retaining the original expiry. Each bug checks its named
invariant alone.

Historical validation before these model changes: on 2026-11-23 the local command
`TLC_WORKERS=1 TLC_HEAP=4g scripts/tlc.sh kv_actor-local` completed with 10,188,440
distinct states, depth 16, in 12 minutes 46 seconds; its then-fourteen bugs all
broke their named invariants. That result does not validate the strengthened
model. The separate full `scripts/tlc.sh kv_actor` run used two workers and a
4 GiB heap and was stopped after 24,061,202 distinct states with 10,318,417 still
queued; it did not finish. Subsequent runs use one worker.

Reproduce the strengthened local check with
`TLC_WORKERS=1 TLC_HEAP=4g scripts/tlc.sh kv_actor-local`; use
`TLC_WORKERS=1 TLC_HEAP=4g scripts/tlc.sh kv_actor-review` for the additional
bounded overwrite coverage. Full commands are
`TLC_WORKERS=1 TLC_HEAP=4g scripts/tlc.sh kv_actor` and
`TLC_WORKERS=1 TLC_HEAP=4g scripts/tlc.sh kv_actor-overwrite`.
Each command checks its normal configuration and its registered bugs.

On 2026-11-24 the strengthened `kv_actor-local` passed 10,188,440 distinct states,
depth 16, in 801 seconds, with one worker and a 4 GiB heap; all seventeen bugs
broke their named invariants. A separate temporary quota-7 smoke config kept two
revisions, one time unit and two holders: all invariants passed 215,752 states in
19 seconds. An independent negative reachability assertion found an accepted
second bulk overwriting a committed first-revision row. This supplements the
quota-5 check without pretending the larger quota-7 configs finished. Neither
`kv_actor-review` nor either full three-revision config was run in this review.

On 2026-12-12 (#88 / B-41), after adding `Spread`, `kv_actor-local` with one cache again passed exactly 10,188,440
distinct states, depth 16, in 767 seconds with one worker and a 4 GiB heap, and all seventeen bugs broke their named
invariants. `kv_actor-spread` passed 14,971,400 distinct states, depth 15, in 1,740 seconds with the same settings;
its four cache bugs broke their invariants and `SpreadAgree` was violated as required. A first `kv_actor-spread`
draft with three time units was stopped past 17.5 million distinct states with 10 million queued, hence its bound of
two. The three-revision configurations were not run for this change.

On 2026-12-16 (#88 / B-41), after adding `born`, `CacheAge` and `cache-copy` and widening its cache window to two,
`kv_actor-spread` passed 14,971,400 distinct states, depth 15, in 2,094 seconds with the same settings. The count is
unchanged because `born` and `until` follow from the fetch time and the row. Its five cache bugs broke their invariants
and `SpreadAgree` was violated as required. `kv_actor-local` again passed 10,188,440 distinct states, depth 16,
in 857 seconds, and all seventeen bugs broke their named invariants. The three-revision configurations were not run.

On 2026-12-17 (#88 / B-41) the model stopped caching absences, which `bedrock-kv` never does, and key 2's rows got one
more time unit. Earlier counts therefore no longer apply; every committed bound is unchanged. With two workers and a
4 GiB heap, all invariants passed and every registered bug broke its invariant:

| Configuration | Distinct states | Depth | Seconds |
| --- | ---: | ---: | ---: |
| `kv_actor-spread` | 511,016 | 15 | 39 |
| `kv_actor-local` | 1,055,432 | 17 | 51 |
| `kv_actor-review` | 3,529,140 | 19 | 208 |
| `kv_actor` | 4,459,564 | 20 | 244 |
| `kv_actor-overwrite` | 19,939,680 | 20 | 1,162 |

On 2026-12-23 (#247) the retained event copy left the model, with `EventWindow`, `YoungEventsSurvive` and the
`staged-event` and `events` bugs. Every committed bound is unchanged. With four workers and a 4 GiB heap, all invariants
passed and every registered bug broke its invariant:

| Configuration | Distinct states | Depth | Seconds |
| --- | ---: | ---: | ---: |
| `kv_actor-spread` | 287,016 | 14 | 14 |
| `kv_actor-local` | 637,940 | 17 | 20 |
| `kv_actor-review` | 1,996,856 | 19 | 66 |
| `kv_actor` | 2,451,476 | 20 | 90 |
| `kv_actor-overwrite` | 10,886,756 | 20 | 366 |
