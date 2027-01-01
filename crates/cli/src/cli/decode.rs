//! Stored records and routing tables as JSON.

use bedrock_lib::actors::{self, ActorNamespace, Topology};
use bedrock_lib::auth::{self, ApiKey};
use bedrock_lib::cdn::{Hash, PathRow};
use bedrock_lib::client::Table;
use bedrock_lib::d1::Database;
use bedrock_lib::datasets::capabilities::{AUTH, CDN, QUICKSILVER};
use bedrock_lib::deploy::{Claim, Deployment, Missing, State};
use bedrock_lib::placement;
use bedrock_lib::queue::Queue;
use bedrock_lib::replication::pb;
use bedrock_lib::{kv, volume};
use prost::Message;
use serde_json::{Value, json};

/// One stored record.
#[derive(Clone, Debug)]
pub struct Row {
    pub key: String,
    /// What the key's prefix says it is.
    pub kind: &'static str,
    /// Who it belongs to, for the kinds that say.
    pub tenant: Option<String>,
    /// The record, or an `error` for one its readers would refuse.
    pub value: Value,
}

impl Row {
    /// The key's last part: the ID of every kind but `worker`.
    pub fn id(&self) -> &str {
        self.key.rsplit('/').next().unwrap_or_default()
    }

    /// A deleted deployment's record stays, so that its ID is never used again.
    pub fn deleted(&self) -> bool {
        self.kind == "deployment" && self.value["state"] == "deleted"
    }
}

impl From<Row> for Value {
    fn from(row: Row) -> Self {
        json!({ "key": row.key, "kind": row.kind, "tenant": row.tenant, "value": row.value })
    }
}

type Decoded = Result<(Option<String>, Value), String>;

pub fn row(dataset: &str, namespace: &str, key: &[u8], value: &[u8]) -> Row {
    let key = String::from_utf8_lossy(key).into_owned();
    let (kind, decoded) = decode((dataset, namespace), &key, value);
    let (tenant, value) = decoded.unwrap_or_else(|error| (None, json!({ "error": error })));
    Row {
        key,
        kind,
        tenant,
        value,
    }
}

fn decode(scope: (&str, &str), key: &str, value: &[u8]) -> (&'static str, Decoded) {
    let is = |prefix: &str| key.starts_with(prefix);
    let after = |prefix: &str| key.strip_prefix(prefix).unwrap_or_default();
    match scope {
        (AUTH, _) => ("key", api_key(value)),
        (QUICKSILVER, "infrastructure") if is("topology/region/") => {
            ("topology", topology(after("topology/region/"), value))
        }
        (QUICKSILVER, "infrastructure") if is("actor_ns/") => ("actor_ns", actor_ns(value)),
        (QUICKSILVER, "infrastructure") if is("d1/") => ("d1", database(value)),
        (QUICKSILVER, "infrastructure") if is("queue/") => ("queue", queue(value)),
        (QUICKSILVER, "infrastructure") if is(kv::NAMESPACE_PREFIX) => {
            ("kv", kv_namespace(after(kv::NAMESPACE_PREFIX), value))
        }
        (QUICKSILVER, "infrastructure") if is("gateways/") => ("gateways", gateways(value)),
        (QUICKSILVER, "deployments") if is("deployment/") => ("deployment", deployment(value)),
        (QUICKSILVER, "deployments") if is("worker/") && key.ends_with("/claim") => {
            ("claim", claim(value))
        }
        (QUICKSILVER, "deployments") if is("worker/") => ("worker", Ok((None, text(value)))),
        (QUICKSILVER, "deployments") if is("host/") => ("host", Ok((None, text(value)))),
        (CDN, _) if is("path/") => ("path", path(value)),
        (CDN, _) if is("ref/") => ("ref", Ok((None, text(value)))),
        _ => ("unknown", Ok((None, text(value)))),
    }
}

/// `bytes` as a string when they are printable, and otherwise as `{"hex": …}`.
pub fn text(bytes: &[u8]) -> Value {
    match std::str::from_utf8(bytes) {
        Ok(text) if !text.chars().any(|c| c.is_control() && !c.is_whitespace()) => text.into(),
        _ => json!({ "hex": hex(bytes) }),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The lowercase name of a prost enumeration's variant.
fn name<E: TryFrom<i32> + std::fmt::Debug>(value: i32) -> String {
    E::try_from(value).map_or_else(
        |_| format!("unknown ({value})"),
        |known| format!("{known:?}").to_lowercase(),
    )
}

fn api_key(value: &[u8]) -> Decoded {
    let key = ApiKey::decode(value).map_err(|e| e.to_string())?;
    let value = json!({
        "status": name::<auth::Status>(key.status),
        "permissions": key.permissions,
        "allowed_ips": key.allowed_ips,
        "expires_at_ms": key.expires_at_ms,
    });
    Ok((Some(key.tenant), value))
}

fn topology(code: &str, value: &[u8]) -> Decoded {
    let topology = Topology::decode_record(code, value).map_err(|e| e.to_string())?;
    let dcs = |dcs: &[actors::Dc]| -> Value {
        dcs.iter()
            .map(|dc| (dc.name.clone(), json!(dc.cells)))
            .collect::<serde_json::Map<_, _>>()
            .into()
    };
    let value = json!({
        "version": topology.version,
        "dcs": dcs(&topology.dcs),
        "previous_dcs": dcs(&topology.previous_dcs),
    });
    Ok((None, value))
}

fn actor_ns(value: &[u8]) -> Decoded {
    let record = ActorNamespace::decode_record(value).map_err(|e| e.to_string())?;
    let value = json!({
        "kind": actors::kind_label(record.kind),
        "worker": record.worker,
        "class": record.class,
        "region": record.region,
    });
    Ok((Some(record.owner), value))
}

fn database(value: &[u8]) -> Decoded {
    let record = Database::decode_record(value).map_err(|e| e.to_string())?;
    let value = json!({ "name": record.name, "created_at_ms": record.created_at });
    Ok((Some(record.owner), value))
}

fn queue(value: &[u8]) -> Decoded {
    let record = Queue::decode_record(value).map_err(|e| e.to_string())?;
    let consumer = record.consumer.map(|c| {
        json!({
            "worker": c.worker,
            "max_batch_size": c.max_batch_size,
            "max_batch_timeout_s": c.max_batch_timeout_s,
            "max_retries": c.max_retries,
            "retry_delay_s": c.retry_delay_s,
            "dead_letter_queue": c.dead_letter_queue,
        })
    });
    let value = json!({
        "name": record.name,
        "delivery_delay_s": record.delivery_delay_s,
        "retention_s": record.retention_s,
        "consumer": consumer,
        "created_at_ms": record.created_at,
    });
    Ok((Some(record.owner), value))
}

fn kv_namespace(id: &str, value: &[u8]) -> Decoded {
    let record = kv::decode_record_checked(id, value)?;
    let value = json!({
        "title": record.title,
        "home_region": record.home_region,
        "storage_bytes": record.storage_bytes,
        "permissions": record.permissions,
        "created_at_ms": record.created_at,
    });
    Ok((Some(record.tenant), value))
}

fn gateways(value: &[u8]) -> Decoded {
    let record = pb::Gateways::decode(value).map_err(|e| e.to_string())?;
    let members: Vec<_> = record
        .members
        .iter()
        .map(|m| json!({ "node_id": m.node_id, "cell": m.cell, "address": m.address }))
        .collect();
    Ok((None, members.into()))
}

fn deployment(value: &[u8]) -> Decoded {
    let record = Deployment::decode(value).map_err(|e| e.to_string())?;
    let settings = match record.settings() {
        Ok(settings) => {
            let bindings: Vec<_> = settings.bindings.iter().map(binding).collect();
            json!({
                "bindings": bindings,
                "vars": settings.vars,
                "compatibility_date": settings.compatibility_date,
                "crons": settings.crons,
                "cron_region": settings.cron_region,
                "limits": settings.limits.map(|l| json!({
                    "wall_ms": l.wall_ms,
                    "cpu_stall_ms": l.cpu_stall_ms,
                    "memory_mb": l.memory_mb,
                })),
            })
        }
        Err(status) => json!({ "error": status.message() }),
    };
    let value = json!({
        "worker": record.worker_id,
        "state": name::<State>(record.state),
        "bundle": record.bundle().map(|hash| hash.to_string()),
        "cdn_revision": record.cdn_revision,
        "worker_first": record.worker_first,
        "missing": name::<Missing>(record.missing),
        "fallback": record.fallback,
        "preview_urls": record.preview_urls,
        "settings": settings,
    });
    // An empty owner is a site without bindings that nobody claimed.
    Ok((Some(record.owner).filter(|owner| !owner.is_empty()), value))
}

fn claim(value: &[u8]) -> Decoded {
    let claim = Claim::decode(value).map_err(|e| e.to_string())?;
    Ok((Some(claim.owner), json!({ "activation": claim.activation })))
}

fn binding(b: &bedrock_lib::deploy::Binding) -> Value {
    let targets = [
        ("durable_object", &b.durable_object),
        ("d1", &b.d1),
        ("kv", &b.kv),
        ("queue", &b.queue),
        ("workflow", &b.workflow),
    ];
    let mut value = json!({ "name": b.name });
    for (kind, target) in targets.into_iter().filter(|(_, target)| !target.is_empty()) {
        value[kind] = json!(target);
    }
    if b.assets {
        value["assets"] = true.into();
    }
    if !b.region.is_empty() {
        value["region"] = json!(b.region);
    }
    value
}

fn path(value: &[u8]) -> Decoded {
    let row = PathRow::decode(value).map_err(|e| e.0.to_owned())?;
    let value = json!({
        "sha256": row.sha256.to_string(),
        "content_type": row.content_type,
        "size": row.size,
    });
    Ok((None, value))
}

/// Whether the service has members and all of them are ready with nothing quarantined, by a relay that is up to date.
pub fn healthy(table: &Table) -> bool {
    table.current
        && !table.members.is_empty()
        && (table.members.values())
            .all(|m| m.status == pb::member::Status::Ready as i32 && m.unhealthy.is_empty())
}

/// [`table`] with ranges only counted.
pub fn summary(table: &Table) -> Value {
    let mut value = self::table(table);
    let ranges: serde_json::Map<_, _> = (table.directories.iter())
        .map(|(dataset, directory)| {
            let owners = directory.values().flatten();
            let moving = owners
                .filter(|o| o.state != placement::State::Ready)
                .count();
            let counts = json!({ "count": directory.len(), "owners_not_ready": moving });
            (dataset.clone(), counts)
        })
        .collect();
    value["ranges"] = ranges.into();
    value
}

pub fn table(table: &Table) -> Value {
    let members: Vec<_> = table.members.values().map(member).collect();
    let ranges: serde_json::Map<_, _> = (table.directories.iter())
        .map(|(dataset, directory)| {
            let ranges: Vec<_> = directory
                .iter()
                .map(|(start, owners)| {
                    let owners: Vec<_> = owners
                        .iter()
                        .map(|o| {
                            json!({
                                "node_id": o.node,
                                "state": format!("{:?}", o.state).to_lowercase(),
                            })
                        })
                        .collect();
                    json!({ "start": format!("{start:016x}"), "owners": owners })
                })
                .collect();
            (dataset.clone(), ranges.into())
        })
        .collect();
    json!({
        "revision": table.revision,
        "current": table.current,
        "members": members,
        "ranges": ranges,
    })
}

fn member(m: &pb::Member) -> Value {
    json!({
        "node_id": m.node_id,
        "cell": m.cell,
        "address": m.address,
        "status": name::<pb::member::Status>(m.status),
        "datasets": m.datasets,
        "unhealthy": m.unhealthy,
    })
}

/// One replica slot's answer: whether it refused, and its claim and log.
pub fn slot(answer: &volume::Answer) -> Value {
    let slot = answer.slot.clone().unwrap_or_default();
    let holder = slot
        .holder
        .map(|h| json!({ "cell": h.cell, "host": h.host }));
    json!({
        "refused": name::<volume::Refusal>(answer.refused),
        "voting": slot.voting,
        "epoch": slot.epoch,
        "reserved": slot.reserved,
        "holder": holder,
        "released": slot.released,
        "topology_version": slot.version,
        "end": slot.end.map_or(0, |end| end.seq),
        "committed": slot.committed,
        "flushed": slot.flushed,
        "deleted": slot.deleted.is_some(),
        "moved": slot.moved.is_some(),
    })
}

/// A 64-digit lowercase hex SHA-256.
pub fn hash(text: &str) -> Result<Hash, String> {
    Hash::parse(text).ok_or_else(|| format!("{text:?} is not a SHA-256 in lowercase hex"))
}
