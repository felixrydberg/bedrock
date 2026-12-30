//! Quicksilver `infrastructure` directory records for analytics datasets (`analytics/datasets/{id}`).

use prost::Message;
use tonic::Status;

use crate::actors::{self, ActorId, Regions, Topology};
use crate::cdn::{self, Bulks, retry};
use crate::client::Client;
use crate::records::{self, Record};

/// Tenant ID reserved for per-region Bedrock platform telemetry.
pub const SYSTEM_TENANT: &str = "_system";
/// Maximum length for customer tenant IDs (32-char lowercase hex UUIDv4).
pub const MAX_TENANT: usize = 32;
/// Maximum retention period allowed on a dataset (10 years).
pub const MAX_RETENTION_DAYS: u32 = 3650;
/// Current protobuf format version.
pub const FORMAT_VERSION: u32 = 1;
const PLANS: u32 = 16;
const YEAR_10000_MS: u64 = 253_402_300_800_000;

/// How a dataset shards its `analytics_catalog` SQLite actor(s).
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum CatalogSharding {
    Single = 0,
    Monthly = 1,
}

/// Lifecycle state of an [`AnalyticsDataset`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum DatasetState {
    Active = 1,
    Deleting = 2,
}

/// Directory record stored at `analytics/datasets/{id}` in `quicksilver/infrastructure`.
///
/// `tenant`, `home_region`, and `jurisdiction_pinned` are immutable once created.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyticsDataset {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(string, tag = "2")]
    pub tenant: String,
    #[prost(string, tag = "3")]
    pub name: String,
    #[prost(string, tag = "4")]
    pub home_region: String,
    #[prost(bool, tag = "5")]
    pub jurisdiction_pinned: bool,
    #[prost(uint32, tag = "6")]
    pub retention_days: u32,
    #[prost(enumeration = "CatalogSharding", tag = "7")]
    pub catalog_sharding: i32,
    #[prost(enumeration = "DatasetState", tag = "8")]
    pub state: i32,
    #[prost(uint64, tag = "9")]
    pub created_at_ms: u64,
}

impl AnalyticsDataset {
    pub fn decode_record(bytes: &[u8]) -> Result<Self, Status> {
        records::decode(bytes)
    }

    pub fn sharding(&self) -> Result<CatalogSharding, Status> {
        CatalogSharding::try_from(self.catalog_sharding)
            .map_err(|_| Status::data_loss("unknown analytics catalog sharding"))
    }

    pub fn dataset_state(&self) -> Result<DatasetState, Status> {
        DatasetState::try_from(self.state)
            .map_err(|_| Status::data_loss("unknown analytics dataset state"))
    }
}

fn valid_tenant(tenant: &str) -> bool {
    if tenant == SYSTEM_TENANT {
        return true;
    }
    (1..=MAX_TENANT).contains(&tenant.len())
        && tenant
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn valid_region(region: &str) -> bool {
    (1..=32).contains(&region.len())
        && region
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl Record for AnalyticsDataset {
    const PREFIX: &'static str = "analytics/datasets/";
    const KIND: &'static str = "analytics dataset";

    fn valid(&self) -> bool {
        self.version == FORMAT_VERSION
            && valid_tenant(&self.tenant)
            && !self.name.is_empty()
            && valid_region(&self.home_region)
            && (1..=MAX_RETENTION_DAYS).contains(&self.retention_days)
            && CatalogSharding::try_from(self.catalog_sharding).is_ok()
            && DatasetState::try_from(self.state).is_ok()
            && self.created_at_ms < YEAR_10000_MS
    }

    fn owner(&self) -> &str {
        &self.tenant
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// Returns the Quicksilver `infrastructure` key `analytics/datasets/{id}`.
pub fn key(id: &str) -> Result<Vec<u8>, Status> {
    records::key::<AnalyticsDataset>(id)
}

/// Reads dataset `id` and its proving revision at `min_revision` or later.
pub async fn read(
    client: &Client,
    id: &str,
    min_revision: u64,
) -> Result<(Option<AnalyticsDataset>, u64), Status> {
    records::read(client, id, min_revision).await
}

/// Lists datasets belonging to `tenant` in ID order.
pub async fn list(
    client: &Client,
    tenant: &str,
    min_revision: u64,
) -> Result<(Vec<(String, AnalyticsDataset)>, u64), Status> {
    records::list(client, tenant, min_revision).await
}

/// Creates a customer analytics dataset record in `home_region`.
pub async fn create(
    client: &Client,
    bulks: &dyn Bulks,
    home_region: &str,
    record: &AnalyticsDataset,
) -> Result<(String, AnalyticsDataset), cdn::Error> {
    if record.home_region != home_region {
        return Err(cdn::Error::Invalid(format!(
            "dataset home_region {} does not match requested region {home_region}",
            record.home_region
        )));
    }
    if record.dataset_state().ok() != Some(DatasetState::Active) {
        return Err(cdn::Error::Invalid(
            "new analytics dataset must be Active".into(),
        ));
    }
    records::create(client, bulks, home_region, record, |_| Ok(())).await
}

/// Deterministic ID for a region's built-in `_system` telemetry dataset.
pub fn system_dataset_id(regions: &Regions, region: &str) -> Result<String, actors::Error> {
    Ok(ActorId::from_name(regions, region, "analytics_system", SYSTEM_TENANT)?.to_string())
}

/// Idempotently creates the per-region `_system` telemetry dataset (pinned to `region`, monthly sharded).
pub async fn create_system(
    client: &Client,
    bulks: &dyn Bulks,
    region: &str,
    retention_days: u32,
) -> Result<(String, AnalyticsDataset), cdn::Error> {
    let (topology, _) = Topology::read(client, region, 0)
        .await
        .map_err(|e| cdn::Error::Unavailable(e.to_string()))?;
    let regions = [(region.to_owned(), topology)].into();
    let id = system_dataset_id(&regions, region).map_err(|e| cdn::Error::Invalid(e.to_string()))?;
    let record_key = key(&id).map_err(|e| cdn::Error::Invalid(e.message().to_owned()))?;
    let record = AnalyticsDataset {
        version: FORMAT_VERSION,
        tenant: SYSTEM_TENANT.into(),
        name: SYSTEM_TENANT.into(),
        home_region: region.into(),
        jurisdiction_pinned: true,
        retention_days,
        catalog_sharding: CatalogSharding::Monthly as i32,
        state: DatasetState::Active as i32,
        created_at_ms: crate::wall_ms(),
    };
    if !record.valid() {
        return Err(cdn::Error::Invalid(
            "invalid _system analytics dataset settings".into(),
        ));
    }
    let change = vec![(record_key, Some(record.encode_to_vec()))];
    let mut at = bulks
        .head(actors::DATASET, actors::NAMESPACE)
        .await?
        .unwrap_or(0);
    for _ in 0..PLANS {
        let (existing, read_rev) = retry(|| async {
            read(client, &id, at)
                .await
                .map_err(|e| cdn::Error::Unavailable(e.to_string()))
        })
        .await?;
        if let Some(existing) = existing {
            return Ok((id, existing));
        }
        match retry(|| {
            bulks.commit(
                actors::DATASET,
                actors::NAMESPACE,
                change.clone(),
                Some(read_rev),
            )
        })
        .await
        {
            Err(cdn::Error::Conflict(head)) => at = head,
            Err(err) => return Err(err),
            Ok(_) => return Ok((id, record)),
        }
    }
    Err(cdn::Error::Unavailable(format!(
        "infrastructure changed under {PLANS} plans in a row"
    )))
}

/// Transitions dataset `id` to `DatasetState::Deleting` without changing immutable residency fields.
pub async fn mark_deleting(
    client: &Client,
    bulks: &dyn Bulks,
    id: &str,
    owner: &str,
) -> Result<AnalyticsDataset, cdn::Error> {
    let (record, _) = read(client, id, 0)
        .await
        .map_err(|e| cdn::Error::Unavailable(e.to_string()))?;
    let Some(mut dataset) = record else {
        return Err(cdn::Error::Invalid("analytics dataset not found".into()));
    };
    if dataset.tenant != owner {
        return Err(cdn::Error::Invalid("analytics dataset not found".into()));
    }
    dataset.state = DatasetState::Deleting as i32;
    records::update(client, bulks, id, &dataset, |_| Ok(())).await?;
    Ok(dataset)
}

/// Deletes dataset `id`'s directory record once its catalog actor(s) and objects are purged.
pub async fn remove(bulks: &dyn Bulks, id: &str) -> Result<(), cdn::Error> {
    records::remove::<AnalyticsDataset>(bulks, id).await
}

/// Enforces regional residency before persisting any ingest WAL bytes.
///
/// Jurisdiction-pinned datasets must never write to a foreign region's SSD WAL.
pub fn check_ingest_region(dataset: &AnalyticsDataset, local_region: &str) -> Result<(), Status> {
    if dataset.dataset_state()? != DatasetState::Active {
        return Err(Status::failed_precondition("analytics dataset is deleting"));
    }
    if dataset.jurisdiction_pinned && dataset.home_region != local_region {
        return Err(Status::permission_denied(format!(
            "jurisdiction-pinned dataset belongs to {}, refusing ingest in {local_region}",
            dataset.home_region
        )));
    }
    Ok(())
}
