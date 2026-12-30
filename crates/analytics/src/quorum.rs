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
    /// Cached log entries above `max_flushed` so lagging/repaired slots can catch up cleanly.
    history: BTreeMap<u64, pb::WalEntry>,
    /// Per-slot observed state from the most recent RPC.
    slot_states: [Option<pb::SlotState>; 3],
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
        let catalog_watermark = self.catalog.get_watermark(&self.source_id).await?;
        let mut state = self.state.lock().await;
        let mut candidate_epoch = state.epoch.saturating_add(1).max(1);

        // Step 1: Reserve on a quorum of voting slots (Rule 4 excludes repaired slots).
        let mut reserved_ok = false;
        let mut reserved_states = [None, None, None];
        for _ in 0..MAX_CLAIM_ATTEMPTS {
            let mut voting_ok = 0usize;
            let mut highest_seen = candidate_epoch;
            for (idx, slot) in self.slots.iter().enumerate() {
                let req = pb::ReserveRequest {
                    dataset_id: self.dataset_id.clone(),
                    source_id: self.source_id.clone(),
                    epoch: candidate_epoch,
                };
                match self.client.reserve(slot, req).await {
                    Ok(answer) => {
                        let refused = SlotRefusal::try_from(answer.refused)
                            .unwrap_or(SlotRefusal::StaleEpoch);
                        if let Some(s) = answer.slot {
                            highest_seen = highest_seen.max(s.reserved).max(s.epoch);
                            if refused == SlotRefusal::None && s.voting {
                                voting_ok += 1;
                            }
                            reserved_states[idx] = Some(s);
                        }
                    }
                    Err(err) => {
                        tracing::debug!(%err, host = %slot.host, "analytics reserve failed");
                    }
                }
            }
            if voting_ok >= QUORUM {
                reserved_ok = true;
                break;
            }
            if highest_seen >= candidate_epoch {
                candidate_epoch = highest_seen.saturating_add(1);
            } else {
                return Err(Status::unavailable(
                    "failed to reserve a voting quorum of analytics WAL slots",
                ));
            }
        }
        if !reserved_ok {
            return Err(Status::unavailable(
                "failed to reserve a voting quorum of analytics WAL slots",
            ));
        }

        // Step 2: Claim on all 3 slots (including repaired/non-voting slots so they catch up).
        let mut voting_granted = 0usize;
        let mut granted_states: [Option<pb::SlotState>; 3] = [None, None, None];
        for (idx, slot) in self.slots.iter().enumerate() {
            let req = pb::ClaimRequest {
                dataset_id: self.dataset_id.clone(),
                source_id: self.source_id.clone(),
                leader: Some(self.leader.clone()),
                epoch: candidate_epoch,
            };
            match self.client.claim(slot, req).await {
                Ok(answer) => {
                    if let Some(s) = answer.slot {
                        let refused = SlotRefusal::try_from(answer.refused)
                            .unwrap_or(SlotRefusal::StaleEpoch);
                        if refused == SlotRefusal::None {
                            if s.voting {
                                voting_granted += 1;
                            }
                            granted_states[idx] = Some(s);
                        } else {
                            granted_states[idx] = Some(s);
                        }
                    }
                }
                Err(err) => {
                    tracing::debug!(%err, host = %slot.host, "analytics claim failed");
                }
            }
        }
        if voting_granted < QUORUM {
            return Err(Status::unavailable(
                "failed to claim a voting quorum of analytics WAL slots",
            ));
        }

        // Step 3: Recover highest committed (Rule 2), max flushed (Rule 3), and most advanced log.
        let mut recovered_committed = 0u64;
        let mut max_flushed = 0u64;
        let mut best_slot: Option<(usize, pb::SlotState)> = None;
        for (idx, opt_state) in granted_states.iter().enumerate() {
            let Some(s) = opt_state else { continue };
            if s.leader.as_ref() != Some(&self.leader) || s.epoch != candidate_epoch {
                continue;
            }
            recovered_committed = recovered_committed.max(s.committed);
            max_flushed = max_flushed.max(s.flushed);
            let better = match &best_slot {
                None => true,
                Some((_, cur)) => {
                    (s.end_epoch, s.end_seq, s.flushed) > (cur.end_epoch, cur.end_seq, cur.flushed)
                }
            };
            if better {
                best_slot = Some((idx, s.clone()));
            }
        }

        let Some((best_idx, best_state)) = best_slot else {
            return Err(Status::unavailable("no claimed analytics WAL slot found"));
        };

        // Fetch recovered log entries from the best claimed slot.
        let mut history = BTreeMap::new();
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
                    history.insert(entry.seq, entry);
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
        state.claimed = true;
        state.epoch = candidate_epoch;
        state.last_seq = best_state.end_seq;
        state.last_epoch = best_state.end_epoch;
        state.committed = recovered_committed;
        state.max_flushed = max_flushed;
        state.history = history;
        state.slot_states = granted_states;

        // Rule 3: Start assigning new sequences strictly above max(catalog_watermark, max_flushed, end_seq).
        let base_seq = catalog_watermark.max(max_flushed).max(best_state.end_seq);
        state.next_seq = base_seq.saturating_add(1);

        // If `base_seq > best_state.end_seq`, fill the gap with NOOP entries in `candidate_epoch`
        // so contiguous slot appends continue safely above both catalog watermark and flushed.
        if base_seq > best_state.end_seq {
            let gap_entries: Vec<pb::WalEntry> = (best_state.end_seq + 1..=base_seq)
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
        batch.validate()?;
        let (key_version, dek) = self
            .keys
            .resolve(&self.dataset_id, None, self.min_revision)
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

        for entry in &entries {
            state.history.insert(entry.seq, entry.clone());
        }

        let mut voting_acks = 0usize;
        for (idx, slot) in self.slots.iter().enumerate() {
            let (slot_prev_seq, slot_prev_epoch, send_entries) =
                match state.slot_states[idx].as_ref() {
                    Some(s) if s.end_seq < prev_seq => {
                        let catchup_from = s.end_seq.saturating_add(1).max(s.flushed + 1);
                        let catchup: Vec<pb::WalEntry> = state
                            .history
                            .range(catchup_from..=target_seq)
                            .map(|(_, e)| e.clone())
                            .collect();
                        if catchup.first().is_some_and(|e| e.seq == s.end_seq + 1) {
                            (s.end_seq, s.end_epoch, catchup)
                        } else {
                            (prev_seq, prev_epoch, entries.clone())
                        }
                    }
                    _ => (prev_seq, prev_epoch, entries.clone()),
                };

            let commit_seq = state.committed.min(target_seq);
            let req = pb::AppendRequest {
                dataset_id: self.dataset_id.clone(),
                source_id: self.source_id.clone(),
                leader: Some(self.leader.clone()),
                epoch: leader_epoch,
                prev_seq: slot_prev_seq,
                prev_epoch: slot_prev_epoch,
                entries: send_entries,
                commit_seq,
            };
            match self.client.append(slot, req).await {
                Ok(answer) => {
                    let refused =
                        SlotRefusal::try_from(answer.refused).unwrap_or(SlotRefusal::StaleEpoch);
                    if let Some(s) = answer.slot {
                        if refused == SlotRefusal::None && s.voting {
                            voting_acks += 1;
                        }
                        state.slot_states[idx] = Some(s);
                    }
                }
                Err(err) => {
                    tracing::debug!(%err, host = %slot.host, "analytics append failed");
                }
            }
        }

        // Advance leader's local log cursor only once we tried all slots.
        state.last_seq = target_seq;
        state.last_epoch = target_epoch;
        state.next_seq = target_seq.saturating_add(1);

        // Rule 1 (`ack_single_slot`, `commit_old_epoch`):
        // - Require at least 2 voting slots to fsync before acking.
        // - Only advance `committed` when the entry's own epoch equals the leader's epoch.
        if voting_acks < QUORUM {
            return Err(Status::unavailable(format!(
                "analytics quorum not reached ({voting_acks}/2 voting slots fsynced)"
            )));
        }
        if target_epoch == leader_epoch {
            state.committed = state.committed.max(target_seq);
        }

        self.broadcast_commit_locked(state).await;
        Ok(())
    }

    async fn broadcast_commit_locked(&self, state: &mut LeaderState) {
        if state.committed == 0 {
            return;
        }
        for (idx, slot) in self.slots.iter().enumerate() {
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
