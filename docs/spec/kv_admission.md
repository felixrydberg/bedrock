# S-18 namespace admission model

`kv_admission.tla` models how a KV namespace is deleted (#248) and the directory revision floors of #126 / S-18, above
the existing authorized CAS and Actors transport. The namespace exists at abstract revision 0. A rename or the record's
removal takes the next revision. The two clients are authenticated namespace management and an ordinary binding. Tenant
and canonical actor-ID checks are Boolean abstractions.

A delete has two steps. Management sends a purge through Actors, and the host tombstones the actor if the record it
reads exists, names the request's tenant and derives this actor's ID. Then management removes the record. No step
depends on which process ran the one before, so the model covers a crash between them, a repeated delete and two
deletes at once. A rename commits only at the head it was planned from, so it cannot restore a removed record.

The model assumes only management can send a purge. In Rust, `Directory::delete` is its only sender, a KV binding cannot
build one, and a Durable Object's calls carry another actor kind. It does not prove bearer authentication, wire
validation, CAS or transport authorization; Rust checks cover those boundaries. `volume.tla` checks the tombstone.

`knownFloor` represents the shared `DirectoryView`'s observed infrastructure
revision. Every successful directory read must be at least the maximum of that
floor and the caller's minimum. Only the returned, observed revision can raise
the shared floor. A failed read cannot advance it; a caller's request alone does
not publish progress. `Attempt` combines a successful directory read and its
admission decision, so floor checks apply at that read, without asserting a
barrier against concurrent future observations.

- `PurgeAuthorized`: every accepted purge came from management, for the record's tenant and its canonical actor, while
  the record it read existed.
- `RecordOutlivesData`: a removed record means a tombstoned actor, so a delete that stops partway stays listed and
  repeating it finishes it.
- `TombstoneFinal`: the actor accepts nothing after its tombstone, also from a host whose directory still has the record.
- `KnownDeletionFences`: directory results meet both the observed and the caller's floor, and neither the actor nor a
  value cache answers once that floor includes the removal.

A value cache may still answer with a value it holds while its directory read shows the record: before the removal, or
after it on a node that has not seen it. That ordinary propagation delay is allowed, and in Rust the 60-second cache
lifetime bounds it. This model has no clock and adds no authoritative global read barrier or replication protocol.
There is no liveness claim, physical data deletion, namespace recreation or multi-namespace interaction in this model.

`kv_admission.cfg` has two clients and revisions 0 through 2. The deliberate bugs, registered in `scripts/tlc.sh`:

| Bug | Breaks |
| --- | --- |
| `admin-bypass`: a binding's purge is accepted | `PurgeAuthorized` |
| `tenant-bypass`: a purge for another tenant is accepted | `PurgeAuthorized` |
| `record-first`: the record is removed before the tombstone | `RecordOutlivesData` |
| `revive`: a stale record reopens a tombstoned actor | `TombstoneFinal` |
| `stale-floor`: directory results below the required floor are accepted | `KnownDeletionFences` |

#248 replaced the `Deleting` state, the 20-minute grace and the purge grant that this model checked before.

Run `TLC_WORKERS=1 TLC_HEAP=4g scripts/tlc.sh kv_admission` for the normal model and every isolated bug check.
On 2026-12-23 it passed all 20 reachable states at depth 6 with four workers and a 4 GiB heap, and all five bugs broke
their named invariants.
