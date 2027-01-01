//! 3-slot intra-DC analytics WAL quorum leader (#232 / A-04, `docs/spec/analytics.md`).
//!
//! Rules enforced:
//! - Rule 1 (`ack_single_slot`, `commit_old_epoch`): 2 voting slots must fsync before acking, and
//!   only an entry of the leader's own `epoch` advances `committed` (Raft Figure 8). Claiming
//!   leadership appends a `NOOP` in the leader's own `epoch` before acking client writes.
//! - Rule 2 (`recover_committed`): initial `committed` comes strictly from the highest `committed`
//!   reported by claimed slots, never from the recovered tail's `end_seq`.
//! - Rule 3 (`stale_watermark`): new sequences start strictly above
//!   `max(catalog_watermark, max_slot_flushed, recovered_end_seq)`.
//! - Rule 4 (`repaired_votes`): non-voting (repaired) slots receive claims and appends to catch up
//!   and eventually resume voting, but never count toward reserve, claim, or commit quorums.
//! - E-05 encryption: every `DATA` entry is encrypted with `encrypt_wal_batch` before `Append`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bedrock_lib::analytics::RowBatch;
use bedrock_lib::analytics::pb::{self, SlotRefusal};
use bedrock_lib::crypto::KeyVersion;
use bedrock_lib::crypto::analytics::{AnalyticsKeyResolver, encrypt_wal_batch};
use bedrock_lib::replication::pb::Member;
use bedrock_lib::transport::{Class, Peers, tls};
use prost::Message;
use tokio::sync::Mutex;
use tonic::Status;

use crate::flusher::CatalogClient;

const SLOT_RPC_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_CLAIM_ATTEMPTS: usize = 8;
const LOG_PAGE_LIMIT: u32 = 500;
const QUORUM: usize = 2;
/// Maximum cached WAL entries retained in `LeaderState::history` for lagging/repaired slot catch-up.
const MAX_HISTORY_ENTRIES: usize = 4096;
/// Maximum encoded byte size retained in `LeaderState::history` for lagging/repaired slot catch-up.
const MAX_HISTORY_BYTES: usize = 32 * 1024 * 1024;
/// Maximum backward steps when resolving a `LogGap` on a slot with a diverging uncommitted tail.
const MAX_LOG_GAP_STEPS: usize = 8;

/// Network identity and address for one WAL slot replica.
#[derive(Clone, Debug)]
pub struct SlotEndpoint {
    pub cell: String,
    pub host: String,
    pub address: String,
    pub member: Option<Member>,
}

/// RPC seam over the 3 `AnalyticsSlot` replicas (stubbable in unit/sim tests).
#[async_trait]
pub trait SlotClient: Send + Sync {
    async fn reserve(
        &self,
        slot: &SlotEndpoint,
        req: pb::ReserveRequest,
    ) -> Result<pb::SlotAnswer, Status>;
    async fn claim(
        &self,
        slot: &SlotEndpoint,
        req: pb::ClaimRequest,
    ) -> Result<pb::SlotAnswer, Status>;
    async fn append(
        &self,
        slot: &SlotEndpoint,
        req: pb::AppendRequest,
    ) -> Result<pb::SlotAnswer, Status>;
    async fn log(&self, slot: &SlotEndpoint, req: pb::LogRequest) -> Result<pb::LogReply, Status>;
    async fn truncate(
        &self,
        slot: &SlotEndpoint,
        req: pb::TruncateRequest,
    ) -> Result<pb::SlotAnswer, Status>;
}

/// Production [`SlotClient`] over tonic gRPC and [`Peers`].
pub struct GrpcSlotClient {
    peers: Arc<Peers>,
}

impl GrpcSlotClient {
    pub fn new(peers: Arc<Peers>) -> Self {
        Self { peers }
    }

    async fn call<T, F, Fut>(&self, slot: &SlotEndpoint, f: F) -> Result<T, Status>
    where
        F: FnOnce(pb::analytics_slot_client::AnalyticsSlotClient<tonic::transport::Channel>) -> Fut,
        Fut: std::future::Future<Output = Result<tonic::Response<T>, Status>>,
    {
        let channel = match &slot.member {
            Some(member) => self.peers.pinned(
                &slot.address,
                Class::Control,
                tls::Identity::from_member(member),
            ),
            None => self.peers.channel(&slot.address, Class::Control),
        }
        .map_err(|e| Status::unavailable(e.to_string()))?;
        let client = pb::analytics_slot_client::AnalyticsSlotClient::new(channel)
            .max_decoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(bedrock_lib::kv::MAX_MESSAGE_BYTES);
        let resp = self
            .peers
            .call(&slot.address, Class::Control, SLOT_RPC_TIMEOUT, f(client))
            .await?;
        Ok(resp.into_inner())
    }
}

#[async_trait]
impl SlotClient for GrpcSlotClient {
    async fn reserve(
        &self,
        slot: &SlotEndpoint,
        req: pb::ReserveRequest,
    ) -> Result<pb::SlotAnswer, Status> {
        self.call(slot, |mut c| async move { c.reserve(req).await })
            .await
    }

    async fn claim(
        &self,
        slot: &SlotEndpoint,
        req: pb::ClaimRequest,
    ) -> Result<pb::SlotAnswer, Status> {
        self.call(slot, |mut c| async move { c.claim(req).await })
            .await
    }

    async fn append(
        &self,
        slot: &SlotEndpoint,
        req: pb::AppendRequest,
    ) -> Result<pb::SlotAnswer, Status> {
        self.call(slot, |mut c| async move { c.append(req).await })
            .await
    }

    async fn log(&self, slot: &SlotEndpoint, req: pb::LogRequest) -> Result<pb::LogReply, Status> {
        self.call(slot, |mut c| async move { c.log(req).await })
            .await
    }

    async fn truncate(
        &self,
        slot: &SlotEndpoint,
        req: pb::TruncateRequest,
    ) -> Result<pb::SlotAnswer, Status> {
        self.call(slot, |mut c| async move { c.truncate(req).await })
            .await
    }
}

/// Read-only snapshot of a [`QuorumWriter`]'s leadership state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterSnapshot {
    pub claimed: bool,
    pub epoch: u64,
    pub last_seq: u64,
    pub last_epoch: u64,
    pub next_seq: u64,
    pub committed: u64,
    pub max_flushed: u64,
}

#[derive(Default)]
struct LeaderState {
    claimed: bool,
    epoch: u64,
    last_seq: u64,
    last_epoch: u64,
    next_seq: u64,
    committed: u64,
    max_flushed: u64,
    /// Cached log entries above `min_flushed` so lagging/repaired slots can catch up cleanly.
    history: BTreeMap<u64, pb::WalEntry>,
    /// Total encoded byte length of entries currently stored in `history`.
    history_bytes: usize,
    /// Per-slot observed state from the most recent RPC.
    slot_states: [Option<pb::SlotState>; 3],
}

fn push_history_entry(
    history: &mut BTreeMap<u64, pb::WalEntry>,
    history_bytes: &mut usize,
    entry: pb::WalEntry,
) {
    let added = entry.encoded_len();
    if let Some(old) = history.insert(entry.seq, entry) {
        *history_bytes = history_bytes.saturating_sub(old.encoded_len());
    }
    *history_bytes = history_bytes.saturating_add(added);
}

fn bound_history(history: &mut BTreeMap<u64, pb::WalEntry>, history_bytes: &mut usize) {
    while history.len() > MAX_HISTORY_ENTRIES
        || (history.len() > 1 && *history_bytes > MAX_HISTORY_BYTES)
    {
        if let Some((_, old)) = history.pop_first() {
            *history_bytes = history_bytes.saturating_sub(old.encoded_len());
        } else {
            break;
        }
    }
}

impl LeaderState {
    fn insert_history(&mut self, entry: pb::WalEntry) {
        push_history_entry(&mut self.history, &mut self.history_bytes, entry);
    }

    fn trim_history_below(&mut self, keep_from_seq: u64) {
        let to_remove: Vec<u64> = self
            .history
            .range(..keep_from_seq)
            .map(|(&seq, _)| seq)
            .collect();
        for seq in to_remove {
            if let Some(old) = self.history.remove(&seq) {
                self.history_bytes = self.history_bytes.saturating_sub(old.encoded_len());
            }
        }
    }

    /// Prunes entries already flushed on every known slot and enforces entry/byte caps so a single
    /// permanently offline slot cannot grow `history` without bound.
    fn prune_history(&mut self) {
        let min_flushed = self
            .slot_states
            .iter()
            .flatten()
            .map(|s| s.flushed)
            .min()
            .unwrap_or(self.max_flushed);
        self.trim_history_below(min_flushed.saturating_add(1));
        bound_history(&mut self.history, &mut self.history_bytes);
    }
}

/// 3-slot intra-DC WAL quorum writer for one `(dataset_id, source_id)`.
pub struct QuorumWriter {
    dataset_id: String,
    tenant_id: String,
    source_id: String,
    leader: pb::SlotLeader,
    slots: [SlotEndpoint; 3],
    client: Arc<dyn SlotClient>,
    catalog: Arc<dyn CatalogClient>,
    keys: Arc<AnalyticsKeyResolver>,
    min_revision: u64,
    state: Mutex<LeaderState>,
}

impl QuorumWriter {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dataset_id: impl Into<String>,
        tenant_id: impl Into<String>,
        source_id: impl Into<String>,
        leader: pb::SlotLeader,
        slots: [SlotEndpoint; 3],
        client: Arc<dyn SlotClient>,
        catalog: Arc<dyn CatalogClient>,
        keys: Arc<AnalyticsKeyResolver>,
        min_revision: u64,
    ) -> Self {
        Self {
            dataset_id: dataset_id.into(),
            tenant_id: tenant_id.into(),
            source_id: source_id.into(),
            leader,
            slots,
            client,
            catalog,
            keys,
            min_revision,
            state: Mutex::new(LeaderState::default()),
        }
    }

    pub fn dataset_id(&self) -> &str {
        &self.dataset_id
    }

    pub fn source_id(&self) -> &str {
        &self.source_id
    }

    pub fn slots(&self) -> &[SlotEndpoint; 3] {
        &self.slots
    }

    pub async fn snapshot(&self) -> WriterSnapshot {
        let s = self.state.lock().await;
        WriterSnapshot {
            claimed: s.claimed,
            epoch: s.epoch,
            last_seq: s.last_seq,
            last_epoch: s.last_epoch,
            next_seq: s.next_seq,
            committed: s.committed,
            max_flushed: s.max_flushed,
        }
    }

    /// Reserves and claims a quorum of voting slots, recovers log state, enforces Rules 2 and 3,
    /// and commits a `NOOP` entry in the new epoch (Raft Figure 8 / Rule 1).
    pub async fn claim_leadership(&self) -> Result<u64, Status> {
        self.claim_with_options(true).await
    }

    /// Like [`Self::claim_leadership`], allowing tests to inspect state before appending a `NOOP`.
    pub async fn claim_with_options(&self, write_noop: bool) -> Result<u64, Status> {
        let catalog_watermark = self
            .catalog
            .get_watermark(&self.tenant_id, &self.dataset_id, &self.source_id)
            .await?;
        let mut state = self.state.lock().await;
        // Never leave `claimed == true` if a re-claim fails partway through.
        state.claimed = false;
        let mut candidate_epoch = state.epoch.saturating_add(1).max(1);

        // Steps 1 & 2: Reserve and Claim on a quorum of voting slots (Rule 4 excludes repaired slots).
        // Retry only when at least one slot reported `StaleEpoch` or a higher observed epoch.
        let mut granted_states: [Option<pb::SlotState>; 3] = [None, None, None];
        let mut claimed_quorum = false;
        for _ in 0..MAX_CLAIM_ATTEMPTS {
            let mut voting_reserved = 0usize;
            let mut highest_seen = candidate_epoch;
            let mut saw_stale = false;
            for slot in &self.slots {
                let req = pb::ReserveRequest {
                    dataset_id: self.dataset_id.clone(),
                    source_id: self.source_id.clone(),
                    epoch: candidate_epoch,
                };
                match self.client.reserve(slot, req).await {
                    Ok(answer) => {
                        let refused = SlotRefusal::try_from(answer.refused)
                            .unwrap_or(SlotRefusal::StaleEpoch);
                        if refused == SlotRefusal::StaleEpoch {
                            saw_stale = true;
                        }
                        if let Some(s) = answer.slot {
                            if s.reserved > candidate_epoch || s.epoch > candidate_epoch {
                                saw_stale = true;
                            }
                            highest_seen = highest_seen.max(s.reserved).max(s.epoch);
                            if refused == SlotRefusal::None && s.voting {
                                voting_reserved += 1;
                            }
                        }
                    }
                    Err(err) => {
                        tracing::debug!(%err, host = %slot.host, "analytics reserve failed");
                    }
                }
            }
            if voting_reserved < QUORUM || (saw_stale && highest_seen >= candidate_epoch) {
                if saw_stale && highest_seen >= candidate_epoch {
                    candidate_epoch = highest_seen.saturating_add(1);
                    continue;
                }
                return Err(Status::unavailable(
                    "failed to reserve a voting quorum of analytics WAL slots",
                ));
            }

            // Step 2: Claim on all 3 slots (including repaired/non-voting slots so they catch up).
            let mut voting_granted = 0usize;
            granted_states = [None, None, None];
            let mut claim_stale = false;
            for (idx, slot) in self.slots.iter().enumerate() {
                let req = pb::ClaimRequest {
                    dataset_id: self.dataset_id.clone(),
                    source_id: self.source_id.clone(),
                    leader: Some(self.leader.clone()),
                    epoch: candidate_epoch,
                };
                match self.client.claim(slot, req).await {
                    Ok(answer) => {
                        let refused = SlotRefusal::try_from(answer.refused)
                            .unwrap_or(SlotRefusal::StaleEpoch);
                        if refused == SlotRefusal::StaleEpoch {
                            claim_stale = true;
                        }
                        if let Some(s) = answer.slot {
                            if s.reserved > candidate_epoch || s.epoch > candidate_epoch {
                                claim_stale = true;
                            }
                            highest_seen = highest_seen.max(s.reserved).max(s.epoch);
                            if refused == SlotRefusal::None && s.voting {
                                voting_granted += 1;
                            }
                            granted_states[idx] = Some(s);
                        }
                    }
                    Err(err) => {
                        tracing::debug!(%err, host = %slot.host, "analytics claim failed");
                    }
                }
            }
            if voting_granted >= QUORUM && !(claim_stale && highest_seen >= candidate_epoch) {
                claimed_quorum = true;
                break;
            }
            if claim_stale && highest_seen >= candidate_epoch {
                candidate_epoch = highest_seen.saturating_add(1);
            } else {
                return Err(Status::unavailable(
                    "failed to claim a voting quorum of analytics WAL slots",
                ));
            }
        }
        if !claimed_quorum {
            return Err(Status::unavailable(
                "failed to claim a voting quorum of analytics WAL slots",
            ));
        }

        // Step 3: Recover highest committed (Rule 2), max flushed (Rule 3), and most advanced log.
        // Prefer voting slots unless no voting slot holds a claimed entry.
        let mut recovered_committed = 0u64;
        let mut max_flushed = 0u64;
        let mut best_slot: Option<(usize, pb::SlotState)> = None;
        for (idx, opt_state) in granted_states.iter().enumerate() {
            let Some(s) = opt_state else { continue };
            if s.leader.as_ref() != Some(&self.leader) || s.epoch != candidate_epoch {
                continue;
            }
            max_flushed = max_flushed.max(s.flushed);
            if s.voting {
                recovered_committed = recovered_committed.max(s.committed);
            }
            let better = match &best_slot {
                None => true,
                Some((_, cur)) => {
                    (s.voting, s.end_epoch, s.end_seq, s.flushed)
                        > (cur.voting, cur.end_epoch, cur.end_seq, cur.flushed)
                }
            };
            if better {
                best_slot = Some((idx, s.clone()));
            }
        }
        if let Some((_, best)) = &best_slot
            && !best.voting
        {
            for s in granted_states.iter().flatten() {
                if s.leader.as_ref() == Some(&self.leader) && s.epoch == candidate_epoch {
                    recovered_committed = recovered_committed.max(s.committed);
                }
            }
        }

        let Some((best_idx, best_state)) = best_slot else {
            return Err(Status::unavailable("no claimed analytics WAL slot found"));
        };

        // Fetch recovered log entries from the best claimed slot, bounding retained history on
        // every page so recovery never spikes memory on a large uncommitted tail.
        let mut history = BTreeMap::new();
        let mut history_bytes = 0usize;
        let mut from_seq = best_state.flushed.saturating_add(1);
        if best_state.end_seq >= from_seq {
            loop {
                let req = pb::LogRequest {
                    dataset_id: self.dataset_id.clone(),
                    source_id: self.source_id.clone(),
                    leader: Some(self.leader.clone()),
                    epoch: candidate_epoch,
                    from_seq,
                    limit: LOG_PAGE_LIMIT,
                };
                let reply = self.client.log(&self.slots[best_idx], req).await?;
                let refused = reply
                    .answer
                    .as_ref()
                    .and_then(|a| SlotRefusal::try_from(a.refused).ok())
                    .unwrap_or(SlotRefusal::None);
                if refused != SlotRefusal::None {
                    return Err(Status::aborted(format!(
                        "analytics slot refused log recovery: {refused:?}"
                    )));
                }
                let last = reply.entries.last().map(|e| e.seq);
                for entry in reply.entries {
                    push_history_entry(&mut history, &mut history_bytes, entry);
                    bound_history(&mut history, &mut history_bytes);
                }
                if !reply.more {
                    break;
                }
                let Some(last_seq) = last else {
                    break;
                };
                from_seq = last_seq.saturating_add(1);
            }
        }

        // Rule 2: NEVER assume recovered tail entries are committed.
        // Do NOT set `state.claimed = true` until gap-fill and Figure 8 NOOP replication succeed.
        state.claimed = false;
        state.epoch = candidate_epoch;
        state.last_seq = best_state.end_seq;
        state.last_epoch = best_state.end_epoch;
        state.committed = recovered_committed;
        state.max_flushed = max_flushed;
        state.history = history;
        state.history_bytes = history_bytes;
        state.slot_states = granted_states;
        state.prune_history();

        // Rule 3: Start assigning new sequences strictly above max(catalog_watermark, max_flushed, end_seq).
        let base_seq = catalog_watermark.max(max_flushed).max(best_state.end_seq);
        state.next_seq = base_seq.saturating_add(1);

        // If `base_seq > best_state.end_seq`, fill the gap with chunked NOOP entries in `candidate_epoch`
        // so contiguous slot appends continue safely above both catalog watermark and flushed.
        if base_seq > best_state.end_seq {
            let mut next_gap = best_state.end_seq.saturating_add(1);
            while next_gap <= base_seq {
                let chunk_end = next_gap
                    .saturating_add(u64::from(LOG_PAGE_LIMIT) - 1)
                    .min(base_seq);
                let gap_entries: Vec<pb::WalEntry> = (next_gap..=chunk_end)
                    .map(|seq| pb::WalEntry {
                        seq,
                        epoch: candidate_epoch,
                        committed_at_ms: bedrock_lib::wall_ms(),
                        kind: pb::wal_entry::Kind::Noop as i32,
                        ciphertext: Default::default(),
                        key_version: 0,
                    })
                    .collect();
                self.replicate_entries_locked(&mut state, gap_entries)
                    .await?;
                if chunk_end == u64::MAX {
                    break;
                }
                next_gap = chunk_end.saturating_add(1);
            }
        }

        // Rule 1 (Raft Figure 8): append a NOOP entry in the leader's own epoch so any recovered
        // tail entries commit cleanly before client writes are acked.
        if write_noop {
            let noop = pb::WalEntry {
                seq: state.next_seq,
                epoch: candidate_epoch,
                committed_at_ms: bedrock_lib::wall_ms(),
                kind: pb::wal_entry::Kind::Noop as i32,
                ciphertext: Default::default(),
                key_version: 0,
            };
            self.replicate_entries_locked(&mut state, vec![noop])
                .await?;
        }

        state.claimed = true;
        Ok(candidate_epoch)
    }

    /// Encrypts and replicates a client [`RowBatch`] across the 3 slots.
    ///
    /// Returns the assigned sequence number ONLY after 2 voting slots have fsynced the entry
    /// (Rule 1). Plaintext rows are never sent to or persisted on WAL slots (E-05).
    pub async fn append_batch(
        &self,
        batch: &RowBatch,
        committed_at_ms: u64,
    ) -> Result<u64, Status> {
        self.append_batch_at(batch, committed_at_ms, self.min_revision)
            .await
    }

    /// Like [`Self::append_batch`], resolving dataset keys at an explicit `min_revision`.
    pub async fn append_batch_at(
        &self,
        batch: &RowBatch,
        committed_at_ms: u64,
        min_revision: u64,
    ) -> Result<u64, Status> {
        batch.validate()?;
        let (key_version, dek) = self
            .keys
            .resolve(&self.dataset_id, None, min_revision)
            .await
            .map_err(|e| Status::failed_precondition(format!("analytics key resolution: {e}")))?;
        let plaintext = batch.to_proto().encode_to_vec();

        let mut state = self.state.lock().await;
        if !state.claimed {
            return Err(Status::failed_precondition(
                "analytics quorum writer has not claimed leadership",
            ));
        }
        let seq = state.next_seq;
        let epoch = state.epoch;
        let ciphertext = encrypt_wal_batch(
            &dek,
            &self.tenant_id,
            &self.dataset_id,
            &self.source_id,
            epoch,
            seq,
            key_version,
            &plaintext,
        )
        .map_err(|e| Status::internal(format!("analytics WAL encryption failed: {e}")))?;

        let entry = pb::WalEntry {
            seq,
            epoch,
            committed_at_ms,
            kind: pb::wal_entry::Kind::Data as i32,
            ciphertext: ciphertext.into(),
            key_version: key_version.get(),
        };
        self.replicate_entries_locked(&mut state, vec![entry])
            .await?;
        Ok(seq)
    }

    /// Appends a `NOOP` entry in the leader's current epoch to advance commit (e.g. Raft Figure 8).
    pub async fn append_noop(&self) -> Result<u64, Status> {
        let mut state = self.state.lock().await;
        if !state.claimed {
            return Err(Status::failed_precondition(
                "analytics quorum writer has not claimed leadership",
            ));
        }
        let seq = state.next_seq;
        let entry = pb::WalEntry {
            seq,
            epoch: state.epoch,
            committed_at_ms: bedrock_lib::wall_ms(),
            kind: pb::wal_entry::Kind::Noop as i32,
            ciphertext: Default::default(),
            key_version: 0,
        };
        self.replicate_entries_locked(&mut state, vec![entry])
            .await?;
        Ok(seq)
    }

    /// Encrypts and replicates a batch using an explicit key version (used for key rotation tests).
    pub async fn append_batch_with_version(
        &self,
        batch: &RowBatch,
        committed_at_ms: u64,
        version: KeyVersion,
    ) -> Result<u64, Status> {
        batch.validate()?;
        let (key_version, dek) = self
            .keys
            .resolve(&self.dataset_id, Some(version), self.min_revision)
            .await
            .map_err(|e| Status::failed_precondition(format!("analytics key resolution: {e}")))?;
        let plaintext = batch.to_proto().encode_to_vec();

        let mut state = self.state.lock().await;
        if !state.claimed {
            return Err(Status::failed_precondition(
                "analytics quorum writer has not claimed leadership",
            ));
        }
        let seq = state.next_seq;
        let epoch = state.epoch;
        let ciphertext = encrypt_wal_batch(
            &dek,
            &self.tenant_id,
            &self.dataset_id,
            &self.source_id,
            epoch,
            seq,
            key_version,
            &plaintext,
        )
        .map_err(|e| Status::internal(format!("analytics WAL encryption failed: {e}")))?;

        let entry = pb::WalEntry {
            seq,
            epoch,
            committed_at_ms,
            kind: pb::wal_entry::Kind::Data as i32,
            ciphertext: ciphertext.into(),
            key_version: key_version.get(),
        };
        self.replicate_entries_locked(&mut state, vec![entry])
            .await?;
        Ok(seq)
    }

    /// Pushes the leader's current `committed` watermark to all 3 slots with empty entries.
    pub async fn broadcast_commit(&self) -> Result<u64, Status> {
        let mut state = self.state.lock().await;
        if !state.claimed {
            return Err(Status::failed_precondition(
                "analytics quorum writer has not claimed leadership",
            ));
        }
        self.broadcast_commit_locked(&mut state).await;
        Ok(state.committed)
    }

    /// Returns `(entry_count, encoded_bytes)` currently retained in `LeaderState::history`.
    pub async fn history_stats(&self) -> (usize, usize) {
        let s = self.state.lock().await;
        (s.history.len(), s.history_bytes)
    }

    /// Drops cached entries strictly below `keep_from_seq` from `LeaderState::history`.
    /// Lagging slots that still need evicted entries reload them durably via `SlotClient::log`.
    pub async fn trim_history(&self, keep_from_seq: u64) {
        let mut state = self.state.lock().await;
        state.trim_history_below(keep_from_seq);
    }

    /// Loads contiguous entries `[from_seq..=to_seq]` from `state.history`, fetching any prefix
    /// evicted from memory from a durable claimed replica via `SlotClient::log`.
    async fn catchup_entries(
        &self,
        state: &LeaderState,
        target_slot_idx: usize,
        from_seq: u64,
        to_seq: u64,
    ) -> Option<Vec<pb::WalEntry>> {
        if from_seq > to_seq {
            return Some(Vec::new());
        }
        if to_seq.saturating_sub(from_seq) >= MAX_HISTORY_ENTRIES as u64 {
            return None;
        }
        let in_mem_start = state.history.first_key_value().map(|(&seq, _)| seq);
        let need_fetch_through = match in_mem_start {
            Some(oldest) if oldest <= from_seq => None,
            Some(oldest) => Some(oldest.saturating_sub(1).min(to_seq)),
            None => Some(to_seq),
        };

        let mut out = Vec::new();
        let mut total_bytes = 0usize;
        if let Some(fetch_end) = need_fetch_through {
            let mut fetched = Vec::new();
            let mut donors = Vec::with_capacity(2);
            for (idx, opt_s) in state.slot_states.iter().enumerate() {
                if idx == target_slot_idx {
                    continue;
                }
                let Some(s) = opt_s else { continue };
                if s.leader.as_ref() == Some(&self.leader)
                    && s.epoch == state.epoch
                    && s.flushed < from_seq
                    && s.end_seq >= fetch_end
                {
                    let matches_head =
                        s.end_seq >= state.last_seq && s.end_epoch == state.last_epoch;
                    let covers_committed = s.committed >= fetch_end;
                    donors.push((
                        !s.voting,
                        !matches_head,
                        !covers_committed,
                        std::cmp::Reverse(s.end_epoch),
                        std::cmp::Reverse(s.end_seq),
                        idx,
                    ));
                }
            }
            donors.sort_unstable();
            let donor_idx = donors.first().map(|d| d.5)?;
            let mut cursor = from_seq;
            while cursor <= fetch_end {
                let req = pb::LogRequest {
                    dataset_id: self.dataset_id.clone(),
                    source_id: self.source_id.clone(),
                    leader: Some(self.leader.clone()),
                    epoch: state.epoch,
                    from_seq: cursor,
                    limit: LOG_PAGE_LIMIT,
                };
                let reply = self.client.log(&self.slots[donor_idx], req).await.ok()?;
                let refused = reply
                    .answer
                    .as_ref()
                    .and_then(|a| SlotRefusal::try_from(a.refused).ok())
                    .unwrap_or(SlotRefusal::None);
                if refused != SlotRefusal::None || reply.entries.is_empty() {
                    return None;
                }
                let mut reached_end = false;
                for entry in reply.entries {
                    if entry.seq != cursor {
                        return None;
                    }
                    if entry.seq > fetch_end {
                        reached_end = true;
                        break;
                    }
                    total_bytes = total_bytes.saturating_add(entry.encoded_len());
                    if total_bytes > crate::store::MAX_PAGE_BYTES {
                        return None;
                    }
                    let seq = entry.seq;
                    fetched.push(entry);
                    if seq == fetch_end {
                        reached_end = true;
                        break;
                    }
                    cursor = seq.saturating_add(1);
                }
                if reached_end {
                    break;
                }
                if !reply.more {
                    return None;
                }
            }
            out.extend(fetched);
        }

        let mem_from = match out.last() {
            Some(last) if last.seq == to_seq => return Some(out),
            Some(last) => last.seq.saturating_add(1),
            None => from_seq,
        };
        if mem_from <= to_seq {
            let mem: Vec<pb::WalEntry> = state
                .history
                .range(mem_from..=to_seq)
                .map(|(_, e)| e.clone())
                .collect();
            if mem.first().is_none_or(|e| e.seq != mem_from) {
                return None;
            }
            for entry in &mem {
                total_bytes = total_bytes.saturating_add(entry.encoded_len());
                if total_bytes > crate::store::MAX_PAGE_BYTES {
                    return None;
                }
            }
            out.extend(mem);
        }
        Some(out)
    }

    /// Resolves the leader's authoritative epoch for `seq` from `state.history` or another claimed
    /// durable replica (never trusting `target_slot_idx`'s own `end_epoch` or `flushed_epoch`).
    async fn leader_epoch_for_seq(
        &self,
        state: &LeaderState,
        target_slot_idx: usize,
        seq: u64,
    ) -> Option<u64> {
        if seq == 0 {
            return Some(0);
        }
        if let Some(entry) = state.history.get(&seq) {
            return Some(entry.epoch);
        }
        let mut donors = Vec::with_capacity(2);
        for (idx, opt_s) in state.slot_states.iter().enumerate() {
            if idx == target_slot_idx {
                continue;
            }
            let Some(s) = opt_s else { continue };
            if s.leader.as_ref() != Some(&self.leader) || s.epoch != state.epoch {
                continue;
            }
            donors.push((
                !s.voting,
                std::cmp::Reverse(s.end_epoch),
                std::cmp::Reverse(s.end_seq),
                idx,
                s,
            ));
        }
        donors.sort_by_key(|(non_voting, end_epoch, end_seq, idx, _)| {
            (*non_voting, *end_epoch, *end_seq, *idx)
        });
        for (_, _, _, idx, s) in donors {
            if seq == s.flushed {
                return Some(s.flushed_epoch);
            }
            if s.flushed < seq && s.end_seq >= seq {
                let req = pb::LogRequest {
                    dataset_id: self.dataset_id.clone(),
                    source_id: self.source_id.clone(),
                    leader: Some(self.leader.clone()),
                    epoch: state.epoch,
                    from_seq: seq,
                    limit: 1,
                };
                if let Ok(reply) = self.client.log(&self.slots[idx], req).await
                    && reply
                        .answer
                        .as_ref()
                        .and_then(|a| SlotRefusal::try_from(a.refused).ok())
                        .unwrap_or(SlotRefusal::None)
                        == SlotRefusal::None
                    && let Some(entry) = reply.entries.first()
                    && entry.seq == seq
                {
                    return Some(entry.epoch);
                }
            }
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    async fn replicate_slot(
        &self,
        state: &LeaderState,
        idx: usize,
        prev_seq: u64,
        prev_epoch: u64,
        entries: &[pb::WalEntry],
        leader_epoch: u64,
        target_seq: u64,
        commit_seq: u64,
    ) -> SlotAppendOutcome {
        let slot = &self.slots[idx];
        let (mut slot_prev_seq, mut slot_prev_epoch, mut send_entries) =
            match state.slot_states[idx].as_ref() {
                Some(s) if s.end_seq < prev_seq => {
                    let catchup_from = s.end_seq.saturating_add(1).max(s.flushed.saturating_add(1));
                    // Validate the lagging slot's boundary against the leader's authoritative epoch
                    // at `s.end_seq`; never send `s.end_epoch` directly, or a shorter divergent
                    // suffix could skip rewind and keep conflicting uncommitted entries.
                    let auth_epoch = self.leader_epoch_for_seq(state, idx, s.end_seq).await;
                    if auth_epoch == Some(s.end_epoch)
                        && let Some(catchup) = self
                            .catchup_entries(state, idx, catchup_from, target_seq)
                            .await
                        && catchup
                            .first()
                            .is_some_and(|e| e.seq == s.end_seq.saturating_add(1))
                    {
                        (s.end_seq, s.end_epoch, catchup)
                    } else {
                        (prev_seq, prev_epoch, entries.to_vec())
                    }
                }
                _ => (prev_seq, prev_epoch, entries.to_vec()),
            };

        let mut last_state = None;
        for _ in 0..=MAX_LOG_GAP_STEPS {
            let req = pb::AppendRequest {
                dataset_id: self.dataset_id.clone(),
                source_id: self.source_id.clone(),
                leader: Some(self.leader.clone()),
                epoch: leader_epoch,
                prev_seq: slot_prev_seq,
                prev_epoch: slot_prev_epoch,
                entries: send_entries.clone(),
                commit_seq,
            };
            match self.client.append(slot, req).await {
                Ok(answer) => {
                    let refused =
                        SlotRefusal::try_from(answer.refused).unwrap_or(SlotRefusal::StaleEpoch);
                    let Some(s) = answer.slot else {
                        return SlotAppendOutcome {
                            idx,
                            voting_ack: false,
                            stepped_down: false,
                            slot_state: last_state,
                        };
                    };
                    if refused == SlotRefusal::NotPromised
                        && (s.epoch > leader_epoch
                            || (s.epoch == leader_epoch && s.leader.as_ref() != Some(&self.leader)))
                    {
                        return SlotAppendOutcome {
                            idx,
                            voting_ack: false,
                            stepped_down: true,
                            slot_state: Some(s),
                        };
                    }
                    if refused == SlotRefusal::LogGap {
                        // Step back using `state.history` (or durable replicas if evicted) down to
                        // `s.flushed` so multi-entry diverging uncommitted tails converge cleanly.
                        let floor = s.flushed;
                        let target_prev = s.end_seq.min(slot_prev_seq.saturating_sub(1));
                        let rewind_from = if s.end_seq > prev_seq {
                            floor
                        } else {
                            target_prev.max(floor)
                        };
                        if rewind_from == slot_prev_seq || rewind_from < floor {
                            return SlotAppendOutcome {
                                idx,
                                voting_ack: false,
                                stepped_down: false,
                                slot_state: Some(s),
                            };
                        }
                        let rewind_start = rewind_from.saturating_add(1);
                        let prev_ep = match self.leader_epoch_for_seq(state, idx, rewind_from).await
                        {
                            Some(ep) => Some(ep),
                            None if rewind_from == s.flushed && rewind_from <= state.committed => {
                                Some(s.flushed_epoch)
                            }
                            None => None,
                        };
                        if let Some(catchup) = self
                            .catchup_entries(state, idx, rewind_start, target_seq)
                            .await
                            && let Some(first) = catchup.first()
                            && first.seq == rewind_start
                            && let Some(prev_ep) = prev_ep
                        {
                            slot_prev_seq = rewind_from;
                            slot_prev_epoch = prev_ep;
                            send_entries = catchup;
                            last_state = Some(s);
                            continue;
                        }
                    }
                    return SlotAppendOutcome {
                        idx,
                        voting_ack: refused == SlotRefusal::None && s.voting,
                        stepped_down: false,
                        slot_state: Some(s),
                    };
                }
                Err(err) => {
                    tracing::debug!(%err, host = %slot.host, "analytics append failed");
                    return SlotAppendOutcome {
                        idx,
                        voting_ack: false,
                        stepped_down: false,
                        slot_state: last_state,
                    };
                }
            }
        }
        SlotAppendOutcome {
            idx,
            voting_ack: false,
            stepped_down: false,
            slot_state: last_state,
        }
    }

    async fn replicate_entries_locked(
        &self,
        state: &mut LeaderState,
        entries: Vec<pb::WalEntry>,
    ) -> Result<(), Status> {
        let Some(last_entry) = entries.last() else {
            return Ok(());
        };
        let prev_seq = state.last_seq;
        let prev_epoch = state.last_epoch;
        let target_seq = last_entry.seq;
        let target_epoch = last_entry.epoch;
        let leader_epoch = state.epoch;
        let commit_seq = state.committed.min(target_seq);

        for entry in &entries {
            state.insert_history(entry.clone());
        }
        // If the future is dropped/cancelled mid-replication after a slot persisted an entry,
        // clear `claimed` so the writer MUST re-claim a new epoch and never reuse `(seq, epoch)`.
        let completed = std::sync::atomic::AtomicBool::new(false);
        {
            struct ResetOnDrop<'a> {
                state: &'a mut LeaderState,
                completed: &'a std::sync::atomic::AtomicBool,
            }
            impl Drop for ResetOnDrop<'_> {
                fn drop(&mut self) {
                    if !self.completed.load(std::sync::atomic::Ordering::Relaxed) {
                        self.state.claimed = false;
                    }
                }
            }
            let guard = ResetOnDrop {
                state,
                completed: &completed,
            };

            let mut voting_acks = 0usize;
            let mut stepped_down = false;
            let mut responded = [false; 3];
            let mut outcomes = Vec::with_capacity(3);
            {
                let snapshot: &LeaderState = guard.state;
                let mut f0 = std::pin::pin!(self.replicate_slot(
                    snapshot,
                    0,
                    prev_seq,
                    prev_epoch,
                    &entries,
                    leader_epoch,
                    target_seq,
                    commit_seq,
                ));
                let mut f1 = std::pin::pin!(self.replicate_slot(
                    snapshot,
                    1,
                    prev_seq,
                    prev_epoch,
                    &entries,
                    leader_epoch,
                    target_seq,
                    commit_seq,
                ));
                let mut f2 = std::pin::pin!(self.replicate_slot(
                    snapshot,
                    2,
                    prev_seq,
                    prev_epoch,
                    &entries,
                    leader_epoch,
                    target_seq,
                    commit_seq,
                ));
                let mut done = [false; 3];
                while done.iter().any(|&d| !d) {
                    let remaining = done.iter().filter(|&&d| !d).count();
                    if stepped_down || voting_acks + remaining < QUORUM {
                        break;
                    }
                    let maybe_out = if voting_acks >= QUORUM {
                        // Once 2 voting fsyncs are durable, let any remaining slot that is
                        // immediately Ready complete in this turn, without waiting for a slow or
                        // hung 3rd replica.
                        tokio::select! { biased;
                            res = &mut f0, if !done[0] => { done[0] = true; Some(res) }
                            res = &mut f1, if !done[1] => { done[1] = true; Some(res) }
                            res = &mut f2, if !done[2] => { done[2] = true; Some(res) }
                            _ = std::future::ready(()) => None,
                        }
                    } else {
                        let out = tokio::select! { biased;
                            res = &mut f0, if !done[0] => { done[0] = true; res }
                            res = &mut f1, if !done[1] => { done[1] = true; res }
                            res = &mut f2, if !done[2] => { done[2] = true; res }
                        };
                        Some(out)
                    };
                    let Some(out) = maybe_out else {
                        break;
                    };
                    responded[out.idx] = out.slot_state.is_some();
                    if out.voting_ack {
                        voting_acks += 1;
                    }
                    if out.stepped_down {
                        stepped_down = true;
                    }
                    outcomes.push(out);
                }
            }

            for out in outcomes {
                if let Some(s) = out.slot_state {
                    guard.state.max_flushed = guard.state.max_flushed.max(s.flushed);
                    guard.state.slot_states[out.idx] = Some(s);
                }
            }

            if stepped_down {
                guard.state.claimed = false;
                guard.state.prune_history();
                completed.store(true, std::sync::atomic::Ordering::Relaxed);
                Err(Status::failed_precondition(
                    "analytics quorum writer lost leadership to a newer epoch",
                ))
            } else {
                // Advance leader's local log cursor only once we reached quorum or tried all slots.
                guard.state.last_seq = target_seq;
                guard.state.last_epoch = target_epoch;
                guard.state.next_seq = target_seq.saturating_add(1);

                // Rule 1 (`ack_single_slot`, `commit_old_epoch`):
                // - Require at least 2 voting slots to fsync before acking.
                // - Only advance `committed` when the entry's own epoch equals the leader's epoch.
                if voting_acks < QUORUM {
                    guard.state.prune_history();
                    completed.store(true, std::sync::atomic::Ordering::Relaxed);
                    Err(Status::unavailable(format!(
                        "analytics quorum not reached ({voting_acks}/2 voting slots fsynced)"
                    )))
                } else {
                    if target_epoch == leader_epoch {
                        guard.state.committed = guard.state.committed.max(target_seq);
                    }
                    // Broadcast commit only to slots that responded in this round so a hung 3rd
                    // replica cannot block acknowledgement after 2 voting fsyncs.
                    self.broadcast_commit_to(guard.state, &responded).await;
                    guard.state.prune_history();
                    completed.store(true, std::sync::atomic::Ordering::Relaxed);
                    Ok(())
                }
            }
        }
    }

    async fn broadcast_commit_locked(&self, state: &mut LeaderState) {
        self.broadcast_commit_to(state, &[true; 3]).await;
    }

    async fn broadcast_commit_to(&self, state: &mut LeaderState, targets: &[bool; 3]) {
        if state.committed == 0 {
            return;
        }
        for (idx, slot) in self.slots.iter().enumerate() {
            if !targets[idx] {
                continue;
            }
            let Some(s) = state.slot_states[idx].as_ref() else {
                continue;
            };
            if s.leader.as_ref() != Some(&self.leader) || s.epoch != state.epoch {
                continue;
            }
            if s.committed >= state.committed || s.end_seq < state.committed {
                continue;
            }
            let req = pb::AppendRequest {
                dataset_id: self.dataset_id.clone(),
                source_id: self.source_id.clone(),
                leader: Some(self.leader.clone()),
                epoch: state.epoch,
                prev_seq: s.end_seq,
                prev_epoch: s.end_epoch,
                entries: Vec::new(),
                commit_seq: state.committed.min(s.end_seq),
            };
            if let Ok(answer) = self.client.append(slot, req).await
                && let Some(updated) = answer.slot
            {
                state.slot_states[idx] = Some(updated);
            }
        }
    }
}

struct SlotAppendOutcome {
    idx: usize,
    voting_ack: bool,
    stepped_down: bool,
    slot_state: Option<pb::SlotState>,
}
