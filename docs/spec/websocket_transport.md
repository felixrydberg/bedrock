# WebSocket transport refinement (#123 / S-15)

`websocket_transport.tla` refines the logical socket lifecycle in
`websockets.tla`. It separates callback availability, accepted input, and
physical ownership. The existing lifecycle model and all its bounds,
invariants and deliberate bugs remain unchanged.

The finite bounds are two lifetime-unique socket IDs, one physical connection
slot, two input frames per socket and a two-unit Gateway byte budget. A frame
represents one unit of retained bytes. New IDs can be admitted only while a
physical slot is available; closing an old socket does not itself free one.

A graceful peer Close stops reads. Input already accepted into the bounded
queue, including the frame being dispatched, runs in order before the actor's
Close callback. Lookup remains available with attachments throughout that
drain; Apply is unavailable after peer Close. An abort can discard pending
input and hide the socket immediately. In either path, the owner retains its
physical slot and outstanding byte charges until transport cleanup. Moving
input from the queue into the actor call does not release its reservation.
Once graceful input has drained, physical cleanup may precede delivery of
the actor Close callback; it does not wait for that remote acknowledgement.

`InputBeforeClose`, `BytesRemainCharged`, `PhysicalSlotsCharged`,
`ResourceBounds`, `DrainRemainsVisible` and `StoppedHidden` check these safety
contracts. The four deliberate bugs registered in `scripts/tlc.sh` are:

| Bug | Required failure |
| --- | --- |
| `close-before-drain` | `InputBeforeClose` |
| `release-inflight` | `BytesRemainCharged` |
| `release-closing-bytes` | `BytesRemainCharged` |
| `release-closing-slot` | `PhysicalSlotsCharged` |

Run `TLC_WORKERS=1 TLC_HEAP=2g scripts/tlc.sh websocket_transport` sequentially
with other heavy jobs. Local validation on 2026-11-28 completed all 2,068
distinct states at depth 23, with one worker and a 2 GiB heap. All four
deliberate bugs violated their intended invariants. It abstracts transport
buffers and counts, not the WebSocket wire format, control-frame limits,
deadline scheduling, callback paging or quorum recovery. Runtime tests cover
those boundaries; `websockets.tla` continues to check durable references,
gated output, identity and no automatic replay.
