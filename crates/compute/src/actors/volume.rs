//! The holder's client of an actor's three `bedrock-volume` slots (#112 / S-04, `statefull/v2.md` §5,
//! `docs/spec/volume.tla`). The holder is the actor's only writer and its sequencer.
//!
//! - **Open** ([`Writer::open`]). Reserve an epoch at two voting slots, retrying above the highest one a slot names, then
//!   claim at it. With two voting grants, read the most advanced log (highest last-entry epoch, then sequence) from its
//!   slot, append a no-op at the new epoch and open once the no-op commits. A repaired slot's answers count towards no
//!   quorum, and a claim refused for a live lease names the holder ([`Error::Held`]).
//! - **Appends.** One task per slot sends the log from that slot's next entry, so a slow slot never holds up the other
//!   two. A slot that did not grant the claim in time is sent it again before any append, so it catches up (#217). A
//!   log gap backs the slot off until its log matches, which also replaces an old epoch's uncommitted tail. An entry
//!   commits once two voting slots hold it and the claim's no-op (Raft's Figure 8 rule). Commits wait for room in a
//!   window bounded by entries and bytes. Appends carry the commit point; an idle slot learns it within [`HEARTBEAT`].
//! - **Lease.** [`Host`] heartbeats every volume node it holds actors on once per [`HEARTBEAT`]. A writer stops serving
//!   for good once fewer than two of the slots that promised its epoch acknowledged a heartbeat sent within [`FENCE`],
//!   or a slot promised a newer epoch, or fewer than two slots still take its appends. A lease task wakes at that
//!   deadline, so a later heartbeat cannot hide a lapse. Slots refuse another claim for 5 s after the host's last
//!   heartbeat, so the writer stops first. A slot that heard no heartbeat for longer may have promised another holder,
//!   and its heartbeats do not say so: it counts again only once it has answered the claim, sent again, with this
//!   writer's epoch (#217). The same holds after its node sealed a range for a handoff, which it says in its heartbeat
//!   answers (#259). The writer keeps the slots it opened with, so it goes on with two after one of them moved and stops
//!   after a second; the next event claims the actor where its slots are then.
//! - **Deleted namespaces.** A heartbeat answer also names the Durable Object namespaces its node closed, which stops
//!   their writers for good. [`close`] closes one on every volume node of this cell (#245).
//! - **Reads** go to the nearest slot (the holder's cell first) with `min_seq` = the commit point, and to the next slot
//!   when one is behind or not promised to this writer's epoch. A slot's overlay also holds this writer's own appended
//!   but uncommitted entries, so a read may see this writer's pending writes, never another holder's: a claim truncates
//!   an old epoch's tail before a slot takes its appends. The actor host keeps pending pages in its cache, returns no
//!   storage call before its commit, and drops an instance whose commit failed (`super::storage`, #115 / S-07), so a
//!   pending write that is later lost never leaves the host (user decision 2026-11-15).
//!   The first slot asked has 2 s to answer, so a hung node is passed over quickly. A reply can be 200 MiB, so the slots
//!   after it get the time an entry of that size needs (#215).
//! - **Placement.** [`slot_nodes`] maps an actor to its slots' nodes through each slot cell's `volume` routing table.
//!   The `bedrock-compute` binary uses the shared topology and sibling-cell route lookup (#148 / S-20b).
//!
//! Topology transitions (joint majorities of two slot sets) are not here yet: a writer uses one slot set and carries its
//! topology version (user decision 2026-11-15).

mod close;
mod handover;
mod host;
mod slot;
mod state;
mod writer;

pub use close::close;
pub use handover::{HANDOVER_FLUSH, handover, import, moved};
pub use host::Host;
pub use slot::{
    CHUNK_PAGES, Error, FENCE, HEARTBEAT, MAX_ENTRY_BYTES, Slot, WINDOW_BYTES, WINDOW_ENTRIES,
    slot_nodes, slot_nodes_without,
};
pub use writer::Writer;

#[cfg(test)]
use std::sync::Mutex;
#[cfg(test)]
use std::time::Duration;

#[cfg(test)]
use bedrock_lib::actors::SLOTS;
#[cfg(test)]
use bedrock_lib::transport::tls;
#[cfg(test)]
use bedrock_lib::volume::{self as pb, Refusal, entry::Kind};
#[cfg(test)]
use prost::Message;
#[cfg(test)]
use tokio::sync::Notify;

#[cfg(test)]
use host::{requeue, select_ended};
#[cfg(test)]
use slot::{
    CALL, FLOOR_BYTES_PER_SEC, LOG_PAGE_BYTES, RETAIN_BYTES, buried, counts, deadline,
    quorum_point, refused, repaired_above,
};
#[cfg(test)]
use state::{Next, Shared, State};
#[cfg(test)]
use writer::extend;

#[cfg(test)]
#[path = "../../tests/unit/volume.rs"]
mod tests;
