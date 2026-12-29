//! Tenants and their API keys.
//!
//! No record says that a tenant exists: it is the name on API keys and on the records of what it owns. So creating one
//! issues its first key, and deleting one deletes its keys once it owns nothing.

use std::collections::BTreeMap;
use std::net::IpAddr;

use bedrock_lib::auth::{self, ApiKey, Status};
use bedrock_lib::datasets::capabilities::AUTH;
use clap::{Args, Subcommand};
use prost::Message;
use serde_json::{Value, json};

use super::cluster::Cluster;
use super::decode::{self, Row};
use super::{Answer, Result};

const KEYS: &str = "keys";
/// Every permission a service checks for.
const PERMISSIONS: [&str; 7] = [
    "d1:read",
    "d1:write",
    "queues:read",
    "queues:write",
    "workflows:read",
    "workflows:write",
    "workers:write",
];

#[derive(Subcommand)]
pub enum Tenant {
    /// Every tenant and how many records of each kind it owns
    List,
    /// A tenant's keys and everything it owns
    Get { name: String },
    /// Issues a new tenant's first API key and prints it; it cannot be read again
    Create {
        name: String,
        #[command(flatten)]
        grant: Grant,
    },
    /// Deletes a tenant's API keys; refused while it owns anything. Until every Gateway has the change, a client can still
    /// create something with one: `left` lists what was, and `tenant get` shows what came later. `key create` issues a
    /// key to delete it with
    Delete { name: String },
}

#[derive(Subcommand)]
pub enum Key {
    /// Every key, or those of `--tenant`. A key's ID is its SHA-256
    List,
    /// A key's tenant, permissions, address ranges, expiry and status
    Get {
        /// The key, or its ID
        id: String,
    },
    /// Issues a key for the tenant and prints it; it cannot be read again
    Create {
        #[command(flatten)]
        grant: Grant,
    },
    /// Changes what is given and keeps the rest
    Update {
        /// The key, or its ID
        id: String,
        #[command(flatten)]
        grant: Grant,
        /// Refuses the key while true
        #[arg(long)]
        revoked: Option<bool>,
    },
    /// Deletes a key for good; `key update --revoked true` can be undone
    Delete {
        /// The key, or its ID
        id: String,
    },
}

#[derive(Args)]
pub struct Grant {
    /// May be repeated [default for a new key: every permission]
    #[arg(long = "permission", value_name = "PERMISSION", value_parser = PERMISSIONS)]
    permissions: Vec<String>,
    /// An address or CIDR range the key may be used from, or `any`; may be repeated [default: any]
    #[arg(long = "allowed-ip", value_name = "RANGE", value_parser = range)]
    allowed_ips: Vec<String>,
    /// Unix milliseconds; 0 never expires
    #[arg(long, value_name = "MS")]
    expires_at_ms: Option<u64>,
}

/// Checked here because a Gateway never matches a range it cannot parse, which would lock the key out.
fn range(text: &str) -> std::result::Result<String, String> {
    let valid = text == "any" || {
        let (address, length) = match text.split_once('/') {
            Some((address, length)) => (address, Some(length.parse::<u8>())),
            None => (text, None),
        };
        let lengths = match address.parse() {
            Ok(IpAddr::V4(_)) => Some(0..=32),
            // An IPv4 address, after 96 bits that say so.
            Ok(IpAddr::V6(address)) if address.to_ipv4_mapped().is_some() => Some(96..=128),
            Ok(IpAddr::V6(_)) => Some(0..=128),
            Err(_) => None,
        };
        lengths.is_some_and(|lengths| {
            length.is_none_or(|length| length.is_ok_and(|length| lengths.contains(&length)))
        })
    };
    if valid {
        Ok(text.into())
    } else {
        Err("not an IP address, a CIDR range or `any`".into())
    }
}

impl Grant {
    fn apply(self, key: &mut ApiKey) {
        if !self.permissions.is_empty() {
            key.permissions = self.permissions;
        }
        if !self.allowed_ips.is_empty() {
            key.allowed_ips = self.allowed_ips;
            if key.allowed_ips.iter().any(|range| range == "any") {
                key.allowed_ips.clear();
            }
        }
        if let Some(at) = self.expires_at_ms {
            key.expires_at_ms = at;
        }
    }
}

pub async fn tenants(cluster: &Cluster, command: Tenant) -> Result<Answer> {
    match command {
        Tenant::List => {
            let mut tenants: BTreeMap<String, BTreeMap<&str, u64>> = BTreeMap::new();
            let (_, keys) = cluster.rows(AUTH, KEYS, "").await?;
            let owned = cluster.resources().await?;
            for row in keys.iter().chain(&owned).filter(|row| !row.deleted()) {
                if let Some(tenant) = &row.tenant {
                    let counts = tenants.entry(tenant.clone()).or_default();
                    *counts.entry(row.kind).or_default() += 1;
                }
            }
            Ok(json!(tenants).into())
        }
        Tenant::Get { name } => {
            let (_, keys, owned) = holdings(cluster, &name).await?;
            let ok = !(keys.is_empty() && owned.is_empty());
            let body = json!({ "tenant": name, "keys": values(keys), "resources": values(owned) });
            Ok(Answer { ok, ..body.into() })
        }
        Tenant::Create { name, grant } => {
            // It is a path segment of every API URL.
            let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.');
            if name.is_empty() || !name.chars().all(plain) {
                return Err("a tenant's name is letters, digits, '-', '_' and '.'".into());
            }
            let (revision, keys, owned) = holdings(cluster, &name).await?;
            if !(keys.is_empty() && owned.is_empty()) {
                return Err(
                    format!("tenant {name} exists; `key create` issues another key").into(),
                );
            }
            // At that revision, so two creates cannot both succeed.
            issue(cluster, name, grant, Some(revision)).await
        }
        Tenant::Delete { name } => {
            let (revision, keys, owned) = holdings(cluster, &name).await?;
            if !owned.is_empty() {
                let owned: Vec<_> = owned.into_iter().map(|row| row.key).collect();
                return Err(format!("tenant {name} still owns {}", owned.join(", ")).into());
            }
            if keys.is_empty() {
                return Err(format!("no tenant {name}").into());
            }
            let ids: Vec<_> = keys.into_iter().map(|row| row.key).collect();
            let changes = ids.iter().map(|id| (id.clone().into_bytes(), None));
            let revision = (cluster.commit(AUTH, KEYS, changes.collect(), Some(revision))).await?;
            // Creating a resource changes nothing that the commit checks.
            let left = resources(cluster, &name).await?;
            let ok = left.is_empty();
            let left: Vec<_> = left.into_iter().map(|row| row.key).collect();
            let body =
                json!({ "tenant": name, "deleted_keys": ids, "revision": revision, "left": left });
            Ok(Answer { ok, ..body.into() })
        }
    }
}

/// The revision of `auth/keys`, `tenant`'s keys, and what else it owns.
async fn holdings(cluster: &Cluster, tenant: &str) -> Result<(u64, Vec<Row>, Vec<Row>)> {
    // Before the rest, so a key issued while reading makes a commit at this revision fail.
    let (revision, mut keys) = cluster.rows(AUTH, KEYS, "").await?;
    keys.retain(|row| row.tenant.as_deref() == Some(tenant));
    Ok((revision, keys, resources(cluster, tenant).await?))
}

/// What `tenant` owns besides its keys.
async fn resources(cluster: &Cluster, tenant: &str) -> Result<Vec<Row>> {
    let mut rows = cluster.resources().await?;
    rows.retain(|row| row.tenant.as_deref() == Some(tenant) && !row.deleted());
    Ok(rows)
}

fn values(rows: Vec<Row>) -> Vec<Value> {
    rows.into_iter().map(Value::from).collect()
}

async fn issue(
    cluster: &Cluster,
    tenant: String,
    grant: Grant,
    expected: Option<u64>,
) -> Result<Answer> {
    let mut record = ApiKey {
        tenant,
        permissions: PERMISSIONS.map(String::from).into(),
        ..Default::default()
    };
    grant.apply(&mut record);
    let key = auth::generate();
    let id = auth::hash(&key);
    let change = vec![(id.clone().into_bytes(), Some(record.encode_to_vec()))];
    let revision = cluster.commit(AUTH, KEYS, change, expected).await?;
    let body = json!({
        "tenant": record.tenant,
        "id": id,
        "api_key": key,
        "permissions": record.permissions,
        "revision": revision,
    });
    Ok(body.into())
}

/// `tenant` is the `--tenant` given, and `acting` the one to act for without it.
pub async fn keys(
    cluster: &Cluster,
    command: Key,
    tenant: Option<String>,
    acting: String,
) -> Result<Answer> {
    match command {
        Key::List => {
            let (revision, mut keys) = cluster.rows(AUTH, KEYS, "").await?;
            keys.retain(|row| tenant.is_none() || row.tenant == tenant);
            Ok(json!({ "revision": revision, "keys": values(keys) }).into())
        }
        Key::Get { id } => {
            let (_, id, bytes) = stored(cluster, id, tenant).await?;
            Ok(Value::from(decode::row(AUTH, KEYS, id.as_bytes(), &bytes)).into())
        }
        Key::Create { grant } => issue(cluster, acting, grant, None).await,
        Key::Update { id, grant, revoked } => {
            let (revision, id, bytes) = stored(cluster, id, tenant).await?;
            let mut record = ApiKey::decode(bytes.as_slice())?;
            grant.apply(&mut record);
            if let Some(revoked) = revoked {
                let status = if revoked {
                    Status::Revoked
                } else {
                    Status::Active
                };
                record.status = status as i32;
            }
            let bytes = record.encode_to_vec();
            let row = decode::row(AUTH, KEYS, id.as_bytes(), &bytes);
            let change = vec![(id.into_bytes(), Some(bytes))];
            cluster.commit(AUTH, KEYS, change, Some(revision)).await?;
            Ok(Value::from(row).into())
        }
        Key::Delete { id } => {
            let (revision, id, _) = stored(cluster, id, tenant).await?;
            let change = vec![(id.clone().into_bytes(), None)];
            let revision = cluster.commit(AUTH, KEYS, change, Some(revision)).await?;
            Ok(json!({ "deleted": id, "revision": revision }).into())
        }
    }
}

/// The record of the key `id` names, by itself or by its ID, and the revision it was read at. Refuses a key of another
/// tenant than `tenant`, the `--tenant` given.
async fn stored(
    cluster: &Cluster,
    id: String,
    tenant: Option<String>,
) -> Result<(u64, String, Vec<u8>)> {
    let id = if auth::well_formed(&id) {
        auth::hash(&id)
    } else {
        id
    };
    let (revision, bytes) = cluster.get(AUTH, KEYS, &id).await?;
    let bytes = bytes.ok_or_else(|| format!("no key {id}"))?;
    if let Some(tenant) = tenant
        && ApiKey::decode(bytes.as_slice())?.tenant != tenant
    {
        return Err(format!("key {id} is not tenant {tenant}'s").into());
    }
    Ok((revision, id, bytes))
}
