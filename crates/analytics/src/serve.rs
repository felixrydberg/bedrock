//! Tonic gRPC `AnalyticsSlot` server (#232 / A-04).

use std::collections::BTreeSet;
use std::sync::{Arc, PoisonError, RwLock};

use bedrock_lib::analytics::pb;
use bedrock_lib::datasets::capabilities::ANALYTICS;
use bedrock_lib::placement::{self, Directory};
use bedrock_lib::transport::Caller;
use tonic::{Request, Response, Status};

use crate::store::{self, SlotKey, Store};

pub struct SlotService {
    store: Arc<Store>,
    node: String,
    pub directory: Arc<RwLock<Directory>>,
    gated: bool,
    allowed_cells: Option<BTreeSet<String>>,
}

impl SlotService {
    pub fn new(store: Arc<Store>, node: &str) -> Self {
        Self {
            store,
            node: node.to_owned(),
            directory: Arc::default(),
            gated: false,
            allowed_cells: None,
        }
    }

    /// Gate RPCs on holding a complete copy of the range (after repair bootstrap).
    pub fn with_repair(mut self) -> Self {
        self.gated = true;
        self
    }

    /// Restricts `reserve`, `truncate`, and `repair` mTLS callers to cells in this DC.
    pub fn with_allowed_cells(mut self, cells: BTreeSet<String>) -> Self {
        self.allowed_cells = Some(cells);
        self
    }

    fn owns(&self, hash: u64) -> Result<(), Status> {
        if !self.gated {
            let directory = self
                .directory
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            if directory.is_empty() || placement::serves(&directory, &self.node, hash) {
                return Ok(());
            }
            return Err(Status::failed_precondition(format!(
                "{} does not serve analytics range holding {hash:016x}",
                self.node
            )));
        }
        let directory = self
            .directory
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        if placement::serves(&directory, &self.node, hash) && self.store.holds(hash) {
            return Ok(());
        }
        Err(Status::failed_precondition(format!(
            "{} is not a ready owner holding analytics range {hash:016x}",
            self.node
        )))
    }

    fn slot_key(&self, dataset_id: &str, source_id: &str) -> Result<SlotKey, Status> {
        let key = SlotKey::new(dataset_id, source_id).map_err(status)?;
        self.owns(key.hash)?;
        Ok(key)
    }
}

pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Status> {
    bedrock_lib::blocking(work)
        .await
        .map_err(|e| Status::internal(format!("analytics store task failed: {e}")))
}

pub(crate) fn status(err: store::Error) -> Status {
    match err {
        store::Error::Invalid(detail) => Status::invalid_argument(detail),
        store::Error::Sealed => Status::unavailable("analytics range is sealed for handoff"),
        store::Error::Unconfirmed => {
            Status::unavailable("relays have not confirmed this analytics range recently")
        }
        store::Error::Storage(error) => match error {
            bedrock_lib::storage::StorageError::Corruption(_) => {
                Status::data_loss(error.to_string())
            }
            _ => Status::unavailable(error.to_string()),
        },
    }
}

/// Binds verified mTLS caller identity to the named `SlotLeader` (`cell` and `host`),
/// and checks `leader.cell` against `allowed_cells` when configured.
pub fn check_leader_caller(
    caller: Option<&Caller>,
    leader: &pb::SlotLeader,
    allowed_cells: Option<&BTreeSet<String>>,
) -> Result<(), Status> {
    check_dc_analytics_caller(caller, allowed_cells)?;
    let Some(caller) = caller else {
        return Ok(());
    };
    caller.require(&[ANALYTICS], Some(&leader.cell))?;
    if caller.node_id != leader.host {
        return Err(Status::permission_denied(format!(
            "{} may not act as analytics leader {}",
            caller.node_id, leader.host
        )));
    }
    Ok(())
}

/// Restricts `reserve`, `truncate`, and `repair` mTLS callers to `analytics` peers in allowed cells.
pub fn check_dc_analytics_caller(
    caller: Option<&Caller>,
    allowed_cells: Option<&BTreeSet<String>>,
) -> Result<(), Status> {
    let Some(caller) = caller else {
        return Ok(());
    };
    caller.require(&[ANALYTICS], None)?;
    if let Some(allowed) = allowed_cells
        && !allowed.contains(&caller.cell)
    {
        return Err(Status::permission_denied(format!(
            "cell {} is not allowed to call this analytics slot",
            caller.cell
        )));
    }
    Ok(())
}

#[tonic::async_trait]
impl pb::analytics_slot_server::AnalyticsSlot for SlotService {
    async fn reserve(
        &self,
        request: Request<pb::ReserveRequest>,
    ) -> Result<Response<pb::SlotAnswer>, Status> {
        check_dc_analytics_caller(Caller::of(&request), self.allowed_cells.as_ref())?;
        let req = request.into_inner();
        let key = self.slot_key(&req.dataset_id, &req.source_id)?;
        let store = self.store.clone();
        let answer = blocking(move || store.reserve(&key, req.epoch))
            .await?
            .map_err(status)?;
        Ok(Response::new(answer))
    }

    async fn claim(
        &self,
        request: Request<pb::ClaimRequest>,
    ) -> Result<Response<pb::SlotAnswer>, Status> {
        let leader = request
            .get_ref()
            .leader
            .clone()
            .ok_or_else(|| Status::invalid_argument("leader is required"))?;
        check_leader_caller(Caller::of(&request), &leader, self.allowed_cells.as_ref())?;
        let req = request.into_inner();
        let key = self.slot_key(&req.dataset_id, &req.source_id)?;
        let store = self.store.clone();
        let answer = blocking(move || store.claim(&key, &leader, req.epoch))
            .await?
            .map_err(status)?;
        Ok(Response::new(answer))
    }

    async fn append(
        &self,
        request: Request<pb::AppendRequest>,
    ) -> Result<Response<pb::SlotAnswer>, Status> {
        let leader = request
            .get_ref()
            .leader
            .clone()
            .ok_or_else(|| Status::invalid_argument("leader is required"))?;
        check_leader_caller(Caller::of(&request), &leader, self.allowed_cells.as_ref())?;
        let req = request.into_inner();
        let key = self.slot_key(&req.dataset_id, &req.source_id)?;
        let store = self.store.clone();
        let answer = blocking(move || store.append(&key, &req))
            .await?
            .map_err(status)?;
        Ok(Response::new(answer))
    }

    async fn log(
        &self,
        request: Request<pb::LogRequest>,
    ) -> Result<Response<pb::LogReply>, Status> {
        let leader = request
            .get_ref()
            .leader
            .clone()
            .ok_or_else(|| Status::invalid_argument("leader is required"))?;
        check_leader_caller(Caller::of(&request), &leader, self.allowed_cells.as_ref())?;
        let req = request.into_inner();
        let key = self.slot_key(&req.dataset_id, &req.source_id)?;
        let store = self.store.clone();
        let (answer, entries, more) =
            blocking(move || store.log(&key, &leader, req.epoch, req.from_seq, req.limit))
                .await?
                .map_err(status)?;
        Ok(Response::new(pb::LogReply {
            answer: Some(answer),
            entries,
            more,
        }))
    }

    async fn truncate(
        &self,
        request: Request<pb::TruncateRequest>,
    ) -> Result<Response<pb::SlotAnswer>, Status> {
        check_dc_analytics_caller(Caller::of(&request), self.allowed_cells.as_ref())?;
        let req = request.into_inner();
        let key = self.slot_key(&req.dataset_id, &req.source_id)?;
        let store = self.store.clone();
        let answer = blocking(move || store.truncate(&key, req.through_seq))
            .await?
            .map_err(status)?;
        Ok(Response::new(answer))
    }

    async fn repair(
        &self,
        request: Request<pb::RepairRequest>,
    ) -> Result<Response<pb::RepairReply>, Status> {
        check_dc_analytics_caller(Caller::of(&request), self.allowed_cells.as_ref())?;
        let req = request.into_inner();
        if !placement::valid_span(&bedrock_lib::replication::pb::Span {
            start: req.start,
            end: req.end,
        }) {
            return Err(Status::invalid_argument("empty repair span"));
        }
        self.owns(req.start)?;
        let (within_range, leaving) = {
            let directory = self
                .directory
                .read()
                .unwrap_or_else(PoisonError::into_inner);
            if directory.is_empty() {
                (true, false)
            } else {
                let start = placement::start_of(&directory, req.start);
                let within = bedrock_lib::relays::ranges::within(
                    (req.start, req.end),
                    (start, placement::end_of(&directory, start)),
                );
                let leaving = req.seal
                    && placement::owners(&directory, req.start)
                        .iter()
                        .any(|o| o.node == self.node && o.state == placement::State::Leaving);
                (within, leaving)
            }
        };
        if !within_range {
            return Err(Status::failed_precondition(
                "repair span crosses a range boundary",
            ));
        }
        if req.seal {
            if !leaving {
                return Err(Status::failed_precondition(format!(
                    "{} is not the leaving owner of analytics range {:016x}",
                    self.node, req.start
                )));
            }
            let store = self.store.clone();
            blocking(move || store.seal(req.start, req.end))
                .await?
                .map_err(status)?;
        }
        let store = self.store.clone();
        let (records, more) =
            blocking(move || store.records(req.start, req.end, &req.after, req.limit))
                .await?
                .map_err(status)?;
        let repaired = self
            .store
            .repaired()
            .within(req.start, req.end)
            .list()
            .into_iter()
            .map(|(start, end)| pb::RepairHashSpan { start, end })
            .collect();
        Ok(Response::new(pb::RepairReply {
            records,
            more,
            repaired,
        }))
    }
}
