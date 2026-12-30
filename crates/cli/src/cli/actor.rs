//! Actors, their namespaces, and what their volume slots hold.

use std::collections::BTreeSet;
use std::fs::Permissions;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::Duration;

use bedrock_lib::actors::{
    self, ActorId, ActorNamespace, Kind, Regions, SLOTS, SQLITE_PAGE, SQLITE_SIZE_KEY, Topology,
};
use bedrock_lib::cdn;
use bedrock_lib::datasets::capabilities::{QUICKSILVER, VOLUME};
use bedrock_lib::replication::pb::Member;
use bedrock_lib::storage::Entry;
use bedrock_lib::volume::{self, Refusal, volume_client::VolumeClient};
use bedrock_lib::{cron, d1, kv, placement, queue};
use clap::{Args, Subcommand};
use prost::Message;
use serde_json::{Value, json};
use tempfile::NamedTempFile;

use super::cluster::Cluster;
use super::worker::{self, pair};
use super::{Answer, Body, Result, api, bytes_of, decode};

/// The kinds of record that name actors.
const KINDS: [&str; 4] = ["actor_ns", "d1", "kv", "queue"];
/// Values longer than this are shown by size: an SQLite actor's are database pages.
const SHOWN: usize = 1024;
/// Tries, a second apart, while a slot's range database lacks what the slot just flushed.
const SCANS: u32 = 5;

#[derive(Subcommand)]
pub enum Actor {
    /// Every record that names actors: Durable Object and workflow namespaces, D1 databases, KV namespaces and queues.
    /// The objects inside a Durable Object namespace are not listed anywhere
    List,
    /// Creates the actor namespace of a Worker's class; `worker deploy` does it for the classes it binds
    Create {
        worker: String,
        class: String,
        #[arg(long, default_value = "do", value_parser = ["do", "workflow"])]
        kind: String,
    },
    /// Deletes a Durable Object namespace with every object in it, through the Gateway's API. D1 databases, queues and
    /// KV namespaces are deleted with `api DELETE`; Bedrock has no delete for a workflow's
    Delete {
        namespace: String,
        /// The tenant's API key [default: the config's `api_key`]
        #[arg(long)]
        key: Option<String>,
    },
    /// Where an actor is placed, who holds it, and the state of its three slots
    Get(Target),
    /// The keys and values stored for an actor, from its most advanced slot. A Durable Object, D1 database or workflow
    /// stores the pages of an SQLite database: read those with `actor export`
    Scan {
        #[command(flatten)]
        target: Target,
        /// Only keys from this one on
        #[arg(long, default_value = "")]
        start: String,
        #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..))]
        limit: u32,
    },
    /// Saves an actor's SQLite database to a file, without waking or changing the actor. What a Durable Object put in
    /// `ctx.storage` is in the table `_cf_KV`
    Export {
        #[command(flatten)]
        target: Target,
        /// Replaced if it exists, and then a regular file
        file: PathBuf,
    },
    /// Sends a Durable Object an HTTP request, as its stub's `fetch` does; its answer's body goes to stdout
    Invoke {
        #[command(flatten)]
        target: Target,
        #[arg(long, default_value = "GET")]
        method: String,
        #[arg(long, default_value = "http://actor/")]
        url: String,
        #[arg(long = "header", value_name = "NAME=VALUE", value_parser = pair)]
        headers: Vec<(String, String)>,
        /// The body, or @FILE
        #[arg(long)]
        data: Option<String>,
    },
}

#[derive(Args)]
pub struct Target {
    /// `d1`, `queue`, `cron`, or the ID of a Durable Object, workflow or KV namespace
    namespace: String,
    /// The actor's ID; for d1 and queue, the database's or queue's
    #[arg(long, conflicts_with = "name")]
    id: Option<String>,
    /// The name a Durable Object's ID was made from, or a workflow instance's ID
    #[arg(long)]
    name: Option<String>,
}

/// `tenant` is the `--tenant` given, and `acting` the one to act for without it.
pub async fn actors(
    cluster: &Cluster,
    command: Actor,
    tenant: Option<String>,
    acting: String,
) -> Result<Answer> {
    match command {
        Actor::List => {
            let (revision, mut rows) = cluster.rows(QUICKSILVER, actors::NAMESPACE, "").await?;
            rows.retain(|row| {
                KINDS.contains(&row.kind) && (tenant.is_none() || row.tenant == tenant)
            });
            let rows: Vec<_> = rows.into_iter().map(Value::from).collect();
            Ok(json!({ "revision": revision, "actors": rows }).into())
        }
        Actor::Create {
            worker,
            class,
            kind,
        } => {
            let kind = Kind::parse(&kind).expect("one of the values clap accepts");
            let (id, _) = namespace(cluster, &acting, &worker, &class, kind).await?;
            Ok(json!({ "namespace": id, "worker": worker, "class": class }).into())
        }
        Actor::Delete { namespace, key } => {
            let path = format!("workers/durable_objects/namespaces/{namespace}");
            api(cluster, reqwest::Method::DELETE, &path, &acting, None, key).await
        }
        Actor::Get(target) => {
            let (actor, regions, _) = resolve(cluster, target, tenant).await?;
            let slots = slots(cluster, &actor, &regions).await?;
            let shown: Vec<_> = slots.iter().map(Slot::show).collect();
            let body = json!({
                "namespace": actor.namespace,
                "id": actor.id,
                "kind": actors::kind_label(actor.kind),
                "slots": shown,
            });
            Ok(Answer {
                ok: slots.iter().all(|slot| slot.answer.is_ok()),
                ..body.into()
            })
        }
        Actor::Scan {
            target,
            start,
            limit,
        } => {
            let (actor, regions, _) = resolve(cluster, target, tenant).await?;
            let slots = voting(cluster, &actor, &regions).await?;
            // Any committed entry is on two slots.
            let best = slots.iter().max_by_key(|(_, state)| state.committed);
            let (member, state) = best.ok_or("no voting slot answered; see `actor get`")?;
            let mut values = Vec::new();
            let limit = usize::try_from(limit)?;
            let more = scan(cluster, &actor, member, start.into(), limit, |page| {
                values.extend(page);
                Ok(())
            })
            .await?;
            let values: Vec<_> = (values.iter())
                .filter_map(|v| Some((&v.key, v.value.as_ref()?)))
                .map(|(key, value)| {
                    let shown = (value.len() <= SHOWN).then(|| decode::text(value));
                    json!({ "key": decode::text(key), "size": value.len(), "value": shown })
                })
                .collect();
            let body = json!({
                "id": actor.id,
                "node_id": member.node_id,
                "committed": state.committed,
                "values": values,
                "more": more,
            });
            Ok(body.into())
        }
        Actor::Export { target, file } => export(cluster, target, &file, tenant).await,
        Actor::Invoke {
            target,
            method,
            url,
            headers,
            data,
        } => {
            let header = |(name, value)| volume::Header { name, value };
            let request = volume::HttpRequest {
                method,
                url,
                headers: headers.into_iter().map(header).collect(),
                body: data
                    .as_deref()
                    .map(bytes_of)
                    .transpose()?
                    .unwrap_or_default(),
                ..Default::default()
            };
            invoke(cluster, target, request, tenant).await
        }
    }
}

/// The actor namespace of `worker`'s `class`, created when there is none, and the region for its binding. A new one has
/// a random ID, as the volume refuses a deleted namespace's for good.
pub(super) async fn namespace(
    cluster: &Cluster,
    tenant: &str,
    worker: &str,
    class: &str,
    kind: Kind,
) -> Result<(String, String)> {
    const ATTEMPTS: usize = 5;
    let here = &cluster.config.location.region;
    let record = ActorNamespace {
        format_version: actors::FORMAT_VERSION,
        worker: worker.into(),
        class: class.into(),
        kind: kind as i32,
        owner: tenant.into(),
        region: match kind {
            Kind::Workflow => here.clone(),
            _ => String::new(),
        },
    };
    let bytes = record.encode_to_vec();
    ActorNamespace::decode_record(&bytes)?;
    let prefix = String::from_utf8(actors::actor_ns_key(""))?;
    let mut seen = 0;
    for _ in 0..ATTEMPTS {
        let (revision, rows) =
            (cluster.list(QUICKSILVER, actors::NAMESPACE, &prefix, seen)).await?;
        if let Some((key, region)) = existing(&rows, &record) {
            let region = if region.is_empty() { here } else { &region };
            return Ok((
                String::from_utf8(key[prefix.len()..].to_vec())?,
                region.clone(),
            ));
        }
        let id = bedrock_lib::uuid();
        let change = vec![(actors::actor_ns_key(&id), Some(bytes.clone()))];
        // At the revision read, so two deploys cannot both create one.
        match (cluster.commit(QUICKSILVER, actors::NAMESPACE, change, Some(revision))).await {
            Ok(_) => return Ok((id, here.clone())),
            Err(cdn::Error::Conflict(head)) => seen = head,
            Err(error) => return Err(error.into()),
        }
    }
    Err(format!("the records kept changing; no actor namespace for {worker}'s {class}").into())
}

/// The key and region of the namespace among `rows` that `record` would create again. A workflow's instances stay in the
/// region they were created in, wherever the deploy comes from.
pub(super) fn existing<'a>(
    rows: &'a [Entry],
    record: &ActorNamespace,
) -> Option<(&'a [u8], String)> {
    rows.iter().find_map(|(key, value)| {
        let found = ActorNamespace::decode_record(value).ok()?;
        let region = found.region.clone();
        let same = ActorNamespace {
            region: record.region.clone(),
            ..found
        } == *record;
        same.then_some((key.as_slice(), region))
    })
}

/// The actor `target` names, the topology, and its tenant, always known when `tenant`, the `--tenant` given, is to match
/// it.
async fn resolve(
    cluster: &Cluster,
    target: Target,
    tenant: Option<String>,
) -> Result<(volume::Actor, Regions, Option<String>)> {
    let (actor, regions, mut owner) = find(cluster, target).await?;
    if let Some(tenant) = tenant {
        if owner.is_none() {
            owner = owner_of(cluster, &actor).await?;
        }
        if owner.as_ref() != Some(&tenant) {
            let owner = owner.map_or("no tenant".into(), |owner| format!("tenant {owner}"));
            return Err(format!("the actor belongs to {owner}, not {tenant}").into());
        }
    }
    Ok((actor, regions, owner))
}

/// The tenant of a D1 database, queue or cron actor.
async fn owner_of(cluster: &Cluster, actor: &volume::Actor) -> Result<Option<String>> {
    if actor.namespace == cron::NAMESPACE_ID {
        let workers = worker::summaries(&worker::records(cluster).await?);
        let of = workers.values().find(|w| w["cron"] == actor.id.as_str());
        return Ok(of.and_then(|w| w["tenant"].as_str()).map(String::from));
    }
    let key = format!("{}/{}", actor.namespace, actor.id);
    let (_, rows) = cluster.rows(QUICKSILVER, actors::NAMESPACE, &key).await?;
    Ok(rows.into_iter().find_map(|row| row.tenant))
}

/// The actor `target` names, the topology, and the tenant of its namespace when that is a record of its own.
async fn find(
    cluster: &Cluster,
    target: Target,
) -> Result<(volume::Actor, Regions, Option<String>)> {
    let Target {
        namespace,
        id,
        name,
    } = target;
    let client = &cluster.client;
    let regions = Topology::list(client, 0).await?;
    let built_in: Option<fn(&str) -> volume::Actor> = match namespace.as_str() {
        d1::NAMESPACE_ID => Some(d1::actor),
        queue::NAMESPACE_ID => Some(queue::actor),
        cron::NAMESPACE_ID => Some(cron::actor),
        _ => None,
    };
    if let Some(actor) = built_in {
        let id = id.ok_or_else(|| format!("a {namespace} actor needs --id"))?;
        ActorId::parse(&regions, &id)?;
        return Ok((actor(&id), regions, None));
    }
    if let (Some(record), _) = ActorNamespace::read(client, &namespace, 0).await? {
        let id = match (id, name) {
            (Some(id), _) => ActorId::parse(&regions, &id)?,
            (None, Some(name)) => {
                // A Durable Object binding made by `worker deploy` has this region too.
                let region = match record.region.as_str() {
                    "" => &cluster.config.location.region,
                    region => region,
                };
                ActorId::from_name(&regions, region, &namespace, &name)?
            }
            (None, None) => return Err("pass --id or --name".into()),
        };
        let actor = volume::Actor {
            namespace,
            id: id.to_string(),
            kind: record.kind,
        };
        return Ok((actor, regions, Some(record.owner)));
    }
    let key = format!("{}{namespace}", kv::NAMESPACE_PREFIX);
    let (_, value) = cluster.get(QUICKSILVER, actors::NAMESPACE, &key).await?;
    let value = value.ok_or_else(|| format!("no actor namespace or KV namespace {namespace}"))?;
    let record = kv::decode_record_checked(&namespace, &value)?;
    let actor = kv::actor(&regions, &record.home_region, &namespace)?;
    Ok((actor, regions, Some(record.tenant)))
}

/// One of an actor's three replica slots, and its answer.
struct Slot {
    cell: String,
    member: Option<Member>,
    answer: std::result::Result<volume::Answer, String>,
}

impl Slot {
    fn show(&self) -> Value {
        let mut value = match &self.answer {
            Ok(answer) => decode::slot(answer),
            Err(error) => json!({ "error": error }),
        };
        value["cell"] = self.cell.as_str().into();
        value["node_id"] = json!(self.member.as_ref().map(|m| &m.node_id));
        value
    }
}

/// Asks the three slots, which the actor's holder finds the same way (`bedrock-compute` `slot_nodes`).
async fn slots(cluster: &Cluster, actor: &volume::Actor, regions: &Regions) -> Result<Vec<Slot>> {
    let id = ActorId::parse(regions, &actor.id)?;
    let hash = ActorId::hash_of(&actor.id)?;
    let cells = actors::slots(&id, &regions[id.region()])?;
    let client = &cluster.client;
    let mut slots = Vec::with_capacity(SLOTS);
    for (k, &cell) in cells.iter().enumerate() {
        let earlier = cells[..k].iter().filter(|c| **c == cell).count();
        let table = if cell == cluster.config.location.cell {
            client.routes(VOLUME, None).await
        } else {
            client.routes_in(cell, VOLUME, None).await
        };
        let member = table
            .map_err(|status| status.to_string())
            .and_then(|table| {
                (table.directories.get(VOLUME))
                    .and_then(|directory| placement::owners(directory, hash).get(earlier))
                    .and_then(|owner| table.members.get(&owner.node).cloned())
                    .ok_or_else(|| "no volume host owns this slot".into())
            });
        let answer = match &member {
            Ok(member) => ask(cluster, member, actor).await,
            Err(error) => Err(error.clone()),
        };
        slots.push(Slot {
            cell: cell.into(),
            member: member.ok(),
            answer,
        });
    }
    Ok(slots)
}

async fn ask(
    cluster: &Cluster,
    member: &Member,
    actor: &volume::Actor,
) -> std::result::Result<volume::Answer, String> {
    let request = volume::ReadRequest {
        actor: Some(actor.clone()),
        ..Default::default()
    };
    let reply = cluster.client.call_member(member, |channel| async move {
        VolumeClient::new(channel).read(request).await
    });
    let reply = reply.await.map_err(|status| status.to_string())?;
    reply.answer.ok_or_else(|| "an empty answer".into())
}

/// The slots that vote, with their state. A repaired one may not know what it lacks.
async fn voting(
    cluster: &Cluster,
    actor: &volume::Actor,
    regions: &Regions,
) -> Result<Vec<(Member, volume::Slot)>> {
    let slots = slots(cluster, actor, regions).await?.into_iter();
    let slots = slots.filter_map(|slot| Some((slot.member?, slot.answer.ok()?.slot?)));
    Ok(slots.filter(|(_, state)| state.voting).collect())
}

/// The epoch and sequence of the last entry in a slot's log.
fn end(slot: &volume::Slot) -> Option<(u64, u64)> {
    slot.end.as_ref().map(|end| (end.epoch, end.seq))
}

/// The last log end that two slots share, so that everything up to it has its quorum, and one of those slots.
pub(super) fn agreed(slots: &[(Member, volume::Slot)]) -> Option<(&Member, (u64, u64))> {
    (slots.iter())
        .filter_map(|(member, slot)| Some((member, end(slot)?)))
        .filter(|(_, at)| slots.iter().filter(|(_, s)| end(s) == Some(*at)).count() > 1)
        .max_by_key(|(_, at)| *at)
}

/// Gives `each` up to `limit` of the values `member` stores for the actor, a page at a time. Whether more follow.
async fn scan(
    cluster: &Cluster,
    actor: &volume::Actor,
    member: &Member,
    mut start: Vec<u8>,
    mut limit: usize,
    mut each: impl FnMut(Vec<volume::Value>) -> Result<()>,
) -> Result<bool> {
    let mut more = true;
    while more && limit > 0 {
        let request = volume::ScanRequest {
            actor: Some(actor.clone()),
            start: start.clone(),
            limit: u32::try_from(limit).unwrap_or(u32::MAX),
            min_seq: 0,
        };
        let mut tries = 1;
        let page = loop {
            let request = request.clone();
            let page = cluster.client.call_member(member, |channel| async move {
                VolumeClient::new(channel)
                    .max_decoding_message_size(kv::MAX_MESSAGE_BYTES)
                    .scan(request)
                    .await
            });
            match page.await {
                Err(status) if status.code() == tonic::Code::Unavailable && tries < SCANS => {
                    tries += 1;
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                page => break page?,
            }
        };
        let refused = page.answer.map_or(0, |answer| answer.refused);
        if refused != Refusal::None as i32 {
            let refused = Refusal::try_from(refused).map_or("UNKNOWN", |r| r.as_str_name());
            return Err(format!("slot {} refused the scan: {refused}", member.node_id).into());
        }
        more = page.more;
        match page.values.last() {
            // The next key in byte order.
            Some(last) => start = [last.key.as_slice(), &[0]].concat(),
            None => break,
        }
        limit = limit.saturating_sub(page.values.len());
        each(page.values)?;
    }
    Ok(more)
}

/// The file to write for `file`, which a link names too, and the permissions it has if it exists.
pub(super) fn destination(file: &Path) -> io::Result<(PathBuf, Option<Permissions>)> {
    match std::fs::metadata(file) {
        Ok(found) if found.is_file() => {
            Ok((std::fs::canonicalize(file)?, Some(found.permissions())))
        }
        Ok(_) => Err(io::Error::other("not a regular file")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok((file.into(), None)),
        Err(error) => Err(error),
    }
}

async fn export(
    cluster: &Cluster,
    target: Target,
    file: &Path,
    tenant: Option<String>,
) -> Result<Answer> {
    let failed = |e: io::Error| format!("{}: {e}", file.display());
    let (to, permissions) = destination(file).map_err(failed)?;
    let (actor, regions, _) = resolve(cluster, target, tenant).await?;
    let folder = to.parent().filter(|path| !path.as_os_str().is_empty());
    for _ in 0..SCANS {
        let slots = voting(cluster, &actor, &regions).await?;
        if let Some((member, at)) = agreed(&slots) {
            // Beside `to`, which it replaces once complete.
            let new = NamedTempFile::new_in(folder.unwrap_or(Path::new("."))).map_err(failed)?;
            let mut database = Database::new(new);
            scan(cluster, &actor, member, Vec::new(), usize::MAX, |page| {
                Ok(database.add(&page).map_err(failed)?)
            })
            .await?;
            // A slot also shows what it holds without a quorum, and a write since the first page may have changed only
            // some of those read. Neither happened when the slot is still at the same end and two still agree on it.
            let after = voting(cluster, &actor, &regions).await?;
            let same = |(m, slot): &(Member, volume::Slot)| m == member && end(slot) == Some(at);
            if after.iter().any(same) && agreed(&after).is_some_and(|(_, now)| now == at) {
                let (new, size) = database.finish()?;
                if let Some(permissions) = permissions {
                    (new.as_file().set_permissions(permissions)).map_err(failed)?;
                }
                new.persist(&to).map_err(|e| failed(e.error))?;
                let body = json!({
                    "id": actor.id,
                    "node_id": member.node_id,
                    "end": at.1,
                    "file": file.display().to_string(),
                    "size": size,
                });
                return Ok(body.into());
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    Err(
        "the actor never stored anything, or kept writing while it was read; see `actor get`"
            .into(),
    )
}

/// An SQLite database written to `file` from an actor's values, which come in key order: its pages, then its size.
pub(super) struct Database {
    file: NamedTempFile,
    /// The page after the last one written, from 0.
    next: u32,
    /// Pages before `next` that have no value.
    gaps: Vec<Range<u32>>,
    size: Option<u64>,
    encrypted: bool,
}

impl Database {
    pub fn new(file: NamedTempFile) -> Self {
        Self {
            file,
            next: 0,
            gaps: Vec::new(),
            size: None,
            encrypted: false,
        }
    }

    pub fn add(&mut self, values: &[volume::Value]) -> io::Result<()> {
        for value in values {
            let bytes = value.value.as_deref().unwrap_or_default();
            if value.key == SQLITE_SIZE_KEY {
                if bytes.starts_with(bedrock_lib::crypto::aead::MAGIC) {
                    self.encrypted = true;
                } else {
                    self.size = bytes.try_into().ok().map(u64::from_be_bytes);
                }
            } else if let Ok(page) = value.key.as_slice().try_into().map(u32::from_be_bytes)
                && page >= self.next
                && bytes.len() == SQLITE_PAGE
            {
                if page > self.next {
                    self.gaps.push(self.next..page);
                    self.file.seek(SeekFrom::Start(offset(page)))?;
                }
                self.file.write_all(bytes)?;
                self.next = page + 1;
            }
        }
        Ok(())
    }

    /// The file, cut to the database's size, and that size. A page without a value is zeros where SQLite never wrote
    /// one, and an error elsewhere.
    pub fn finish(mut self) -> Result<(NamedTempFile, u64)> {
        if self.encrypted {
            return Err(
                "the actor's SQLite database is encrypted; raw slot export cannot decrypt it"
                    .into(),
            );
        }
        let size = (self.size).ok_or("the actor stores no SQLite database; see `actor scan`")?;
        self.file.as_file().set_len(size)?;
        let pages = u32::try_from(size / SQLITE_PAGE as u64)?;
        self.gaps.push(self.next..pages);
        let mut missing = (self.gaps.iter().cloned())
            .flatten()
            .filter(|page| *page < pages)
            .peekable();
        if missing.peek().is_some() {
            let unwritten = unwritten(&mut self.file, pages)?;
            if let Some(page) = missing.find(|page| !unwritten.contains(page)) {
                return Err(format!("{size} bytes, but page {page} of {pages} is missing").into());
            }
        }
        Ok((self.file, size))
    }
}

fn offset(page: u32) -> u64 {
    u64::from(page) * SQLITE_PAGE as u64
}

/// The pages, from 0, that SQLite may leave unwritten in a database of `pages`: the free ones that its list of free
/// pages only names (<https://www.sqlite.org/fileformat2.html#the_freelist>), and the one it locks at 1 GiB.
fn unwritten(file: &mut NamedTempFile, pages: u32) -> io::Result<BTreeSet<u32>> {
    let mut found = BTreeSet::from([(1 << 30) / SQLITE_PAGE as u32]);
    let mut page = [0; SQLITE_PAGE];
    let mut read = |number: u32, page: &mut [u8]| {
        file.seek(SeekFrom::Start(offset(number)))?;
        file.read_exact(page)
    };
    let word = |page: &[u8], at: usize| {
        u32::from_be_bytes(page[at * 4..][..4].try_into().expect("4 bytes"))
    };
    read(0, &mut page)?;
    let mut trunk = word(&page, 8);
    // SQLite counts pages from 1. No list has more trunks than the database has pages, unless it is a circle.
    for _ in 0..pages {
        if !(1..=pages).contains(&trunk) {
            break;
        }
        read(trunk - 1, &mut page)?;
        let leaves = (word(&page, 1) as usize).min(SQLITE_PAGE / 4 - 2);
        found.extend((0..leaves).filter_map(|leaf| word(&page, 2 + leaf).checked_sub(1)));
        trunk = word(&page, 0);
    }
    Ok(found)
}

async fn invoke(
    cluster: &Cluster,
    target: Target,
    request: volume::HttpRequest,
    tenant: Option<String>,
) -> Result<Answer> {
    let (actor, _, owner) = resolve(cluster, target, tenant).await?;
    if actor.kind != Kind::Do as i32 {
        return Err("only Durable Objects take requests; use `api` for the other kinds".into());
    }
    let owner = owner.unwrap_or_default();
    let request = volume::InvokeRequest {
        actor: Some(actor),
        payload: request.encode_to_vec(),
        owner,
        ..Default::default()
    };
    let reply = cluster.client.invoke_actor(request).await?;
    if reply.code != 0 {
        let code = tonic::Code::from(reply.code);
        return Err(format!("the actor failed: {code:?}: {}", reply.message).into());
    }
    let response = volume::HttpResponse::decode(reply.payload.as_slice())?;
    let ok = (200..400).contains(&response.status);
    if !ok {
        eprintln!("HTTP {}", response.status);
    }
    Ok(Answer {
        body: Body::Bytes(response.body),
        ok,
    })
}
