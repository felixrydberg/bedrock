//! Built-in actors over the shared execution and volume seams: the customer-KV namespace (#126 / S-18) here, and D1
//! (#119 / S-11) in [`d1`].

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bedrock_lib::actors::Topology;
use bedrock_lib::kv::{self, Item, Lifecycle, Reply, Request, Stored, Write, request::Operation};
use bedrock_lib::volume as pb;
use prometheus_client::metrics::counter::Counter;
use prost::Message;
use tonic::Status;
use zeroize::{Zeroize, Zeroizing};

use crate::actors::crypto::crypto_error_to_volume;
use crate::actors::storage::Storage;
use crate::actors::volume;
use crate::runtime::{self, Instance};

pub(crate) mod d1;
pub use d1::d1_handler;

const META: &[u8] = b"m";
const DATA: &[u8] = b"d/";
const RETRY: &[u8] = b"r/";
const EVENT: &[u8] = b"e/";
const CLEAN_PAGE: u32 = 32;

/// Built-in handler for `Kind::Kv`, registered on [`runtime::RustExecutor`].
pub fn kv_handler(
    admin: &bedrock_lib::admin::Admin,
    directory: Arc<kv::DirectoryView>,
) -> runtime::Handler {
    let quota_rejections = Counter::default();
    admin.register(
        "kv_quota_rejections",
        "KV actor writes refused by the storage quota",
        quota_rejections.clone(),
    );
    Arc::new(move |actor, storage| {
        Box::new(Kv {
            directory: directory.clone(),
            actor,
            storage,
            quota_rejections: quota_rejections.clone(),
            cleanup: [DATA.to_vec(), EVENT.to_vec(), RETRY.to_vec()],
            verified_region: None,
        })
    })
}

struct Kv {
    directory: Arc<kv::DirectoryView>,
    actor: pb::Actor,
    storage: Storage,
    quota_rejections: Counter,
    cleanup: [Vec<u8>; 3],
    /// Home region for which `self.actor` was already verified canonical against topology.
    verified_region: Option<String>,
}

#[derive(Clone, PartialEq, Message)]
struct Meta {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    revision: u64,
    #[prost(uint64, tag = "3")]
    committed_at: u64,
    #[prost(uint64, tag = "4")]
    bytes: u64,
}

#[derive(Clone, PartialEq, Message)]
struct Row {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    revision: u64,
    #[prost(message, optional, tag = "3")]
    value: Option<Stored>,
}

#[derive(Clone, PartialEq, Message)]
struct Retained {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    revision: u64,
    #[prost(uint64, tag = "3")]
    committed_at: u64,
    #[prost(uint64, tag = "4")]
    expires_at: u64,
    #[prost(message, optional, tag = "5")]
    write: Option<Write>,
    #[prost(uint32, tag = "6")]
    written_keys: u32,
}

#[derive(Debug)]
enum Failure {
    Application(Status),
    Volume(volume::Error),
}

impl From<Status> for Failure {
    fn from(value: Status) -> Self {
        Self::Application(value)
    }
}

impl From<volume::Error> for Failure {
    fn from(value: volume::Error) -> Self {
        Self::Volume(value)
    }
}

type Result<T> = std::result::Result<T, Failure>;

#[async_trait]
impl Instance for Kv {
    async fn invoke(&mut self, payload: Vec<u8>) -> std::result::Result<Vec<u8>, runtime::Error> {
        let result = self.handle(&payload).await;
        let reply = match result {
            Ok(reply) => reply,
            Err(Failure::Application(status)) => Reply {
                code: status.code() as i32,
                message: status.message().to_owned(),
                ..Default::default()
            },
            Err(Failure::Volume(error)) => return Err(error.into()),
        };
        let reply = Reply {
            directory_revision: self.directory.minimum(),
            ..reply
        };
        Ok(reply.encode_to_vec())
    }
}

pub(crate) async fn verify_kv_actor(
    client: &bedrock_lib::client::Client,
    actor: &pb::Actor,
    record: &kv::Record,
) -> std::result::Result<(), Status> {
    let (topology, _) = Topology::read(client, &record.home_region, 0)
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
    let regions = BTreeMap::from([(record.home_region.clone(), topology)]);
    let canonical = kv::actor(&regions, &record.home_region, &record.id)
        .map_err(|e| Status::data_loss(e.to_string()))?;
    if *actor != canonical {
        return Err(Status::permission_denied("noncanonical KV actor identity"));
    }
    Ok(())
}

impl Kv {
    async fn handle(&mut self, payload: &[u8]) -> Result<Reply> {
        let request =
            Request::decode(payload).map_err(|e| Status::invalid_argument(e.to_string()))?;
        let record = self
            .directory
            .record(&self.actor.namespace, request.directory_min_revision)
            .await?;
        if request.tenant != record.tenant {
            return Err(Status::permission_denied("namespace belongs to another tenant").into());
        }
        if record.state != Lifecycle::Active as i32 {
            return Err(Status::failed_precondition("namespace is deleting").into());
        }
        if self.verified_region.as_deref() != Some(record.home_region.as_str()) {
            verify_kv_actor(&self.directory.client, &self.actor, &record).await?;
            self.verified_region = Some(record.home_region.clone());
        }
        let meta = self.meta().await?;
        let now = bedrock_lib::wall_ms();
        match request
            .operation
            .ok_or_else(|| Status::invalid_argument("missing KV operation"))?
        {
            Operation::Write(write) => self.write(write, meta, &record, now).await,
            Operation::Get(get) => {
                let storage = &self.storage;
                let namespace = &self.actor.namespace;
                get_items(get, &meta, now, |keys| async move {
                    let mut values = storage.get(keys).await?;
                    decrypt_data_values(storage, namespace, &mut values).await?;
                    Ok(values)
                })
                .await
            }
            Operation::List(list) => self.list(list, &meta, now).await,
            Operation::Compact(_) => {
                let mut meta = meta;
                let changes = self.cleanup(&mut meta, now, &BTreeMap::new()).await?;
                if !changes.is_empty() {
                    let mut changes = changes;
                    changes.push(change(META.to_vec(), Some(self.encode_meta(&meta).await?)));
                    self.storage.commit_at(changes, now).await?;
                }
                Ok(answer(&meta))
            }
            Operation::Purge(_) => {
                Err(Status::unimplemented("purge is handled by Compute admission").into())
            }
        }
    }

    async fn bytes(&self, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let values = self.storage.get(vec![key.clone()]).await?;
        if values.len() != 1 || values[0].key != key {
            return Err(Status::data_loss("volume GET did not return the requested key").into());
        }
        Ok(values.into_iter().next().and_then(|v| v.value))
    }

    async fn meta(&self) -> Result<Meta> {
        match self.bytes(META.to_vec()).await? {
            None => Ok(Meta {
                version: 1,
                ..Default::default()
            }),
            Some(bytes) => {
                let decrypted = self.decrypt_meta(META, &bytes).await?;
                let raw = decrypted.as_deref().map_or(bytes.as_slice(), Vec::as_slice);
                let meta = Meta::decode(raw).map_err(corrupt)?;
                if meta.version != 1 || meta.revision == 0 {
                    return Err(Status::data_loss("invalid KV namespace metadata").into());
                }
                Ok(meta)
            }
        }
    }

    async fn encode_meta(&self, meta: &Meta) -> Result<Vec<u8>> {
        let mut plain = meta.encode_to_vec();
        if let Some(keys) = self.storage.actor_keys() {
            let encrypted = keys
                .encrypt_meta(META, &plain)
                .await
                .map_err(|err| self.crypto_failure(err));
            plain.zeroize();
            return encrypted;
        }
        Ok(plain)
    }

    async fn encode_row(&self, key: &[u8], row: &Row) -> Result<Vec<u8>> {
        let mut plain = row.encode_to_vec();
        if let Some(keys) = self.storage.actor_keys() {
            let encrypted = keys
                .encrypt_kv_value(&self.actor.namespace, key, &plain)
                .await
                .map_err(|err| self.crypto_failure(err));
            plain.zeroize();
            return encrypted;
        }
        Ok(plain)
    }

    async fn encode_event(&self, revision: u64, retained: &Retained) -> Result<Vec<u8>> {
        let mut plain = retained.encode_to_vec();
        if let Some(keys) = self.storage.actor_keys() {
            let encrypted = keys
                .encrypt_kv_event(&self.actor.namespace, revision, &plain)
                .await
                .map_err(|err| self.crypto_failure(err));
            plain.zeroize();
            return encrypted;
        }
        Ok(plain)
    }

    async fn encode_retry(&self, retry_key: &[u8], retained: &Retained) -> Result<Vec<u8>> {
        let mut plain = retained.encode_to_vec();
        if let Some(keys) = self.storage.actor_keys() {
            let encrypted = keys
                .encrypt_meta(retry_key, &plain)
                .await
                .map_err(|err| self.crypto_failure(err));
            plain.zeroize();
            return encrypted;
        }
        Ok(plain)
    }

    async fn decrypt_meta(
        &self,
        meta_key: &[u8],
        bytes: &[u8],
    ) -> Result<Option<Zeroizing<Vec<u8>>>> {
        let Some(keys) = self.storage.actor_keys() else {
            return Ok(None);
        };
        keys.decrypt_meta(meta_key, bytes)
            .await
            .map(Some)
            .map_err(|err| self.crypto_failure(err))
    }

    async fn decrypt_row(&self, key: &[u8], bytes: &[u8]) -> Result<Option<Zeroizing<Vec<u8>>>> {
        let Some(keys) = self.storage.actor_keys() else {
            return Ok(None);
        };
        keys.decrypt_kv_value(&self.actor.namespace, key, bytes)
            .await
            .map(Some)
            .map_err(|err| self.crypto_failure(err))
    }

    async fn decrypt_event(
        &self,
        rev_bytes: &[u8],
        bytes: &[u8],
    ) -> Result<Option<Zeroizing<Vec<u8>>>> {
        let Some(keys) = self.storage.actor_keys() else {
            return Ok(None);
        };
        let rev: [u8; 8] = rev_bytes
            .try_into()
            .map_err(|_| Status::data_loss("invalid event key length"))?;
        keys.decrypt_kv_event(&self.actor.namespace, u64::from_be_bytes(rev), bytes)
            .await
            .map(Some)
            .map_err(|err| self.crypto_failure(err))
    }

    fn crypto_failure(&self, err: bedrock_lib::crypto::CryptoError) -> Failure {
        if matches!(
            err,
            bedrock_lib::crypto::CryptoError::Revoked { .. }
                | bedrock_lib::crypto::CryptoError::RegionDenied { .. }
        ) {
            self.storage.evict_crypto_state();
        }
        Failure::Volume(crypto_error_to_volume(err))
    }

    async fn write(
        &mut self,
        write: Write,
        mut meta: Meta,
        record: &kv::Record,
        now: u64,
    ) -> Result<Reply> {
        if let Some(id) = &write.retry {
            if id.is_empty() || id.len() > 512 {
                return Err(
                    Status::invalid_argument("retry identity must contain 1 to 512 bytes").into(),
                );
            }
            let retry_key = prefixed(RETRY, id.as_bytes());
            if let Some(bytes) = self.bytes(retry_key.clone()).await? {
                let decrypted = self.decrypt_meta(&retry_key, &bytes).await?;
                let raw = decrypted.as_deref().map_or(bytes.as_slice(), Vec::as_slice);
                let retained = decode_retained(raw, &meta, kv::RETRY_MS, false)?;
                if retained.expires_at > now {
                    return Ok(Reply {
                        revision: retained.revision,
                        committed_at: retained.committed_at,
                        written_keys: retained.written_keys,
                        ..Default::default()
                    });
                }
            }
        }
        let final_values = validate_write(&write, now)?;
        let written_keys = write.changes.len() as u32;
        if write
            .expected
            .is_some_and(|expected| expected != meta.revision)
        {
            return Err(Status::aborted("namespace revision changed").into());
        }
        let mut changes = self.cleanup(&mut meta, now, &final_values).await?;
        let after_cleanup = meta.bytes;
        // Old values can be much larger than their replacements; bound each collected batch too.
        let requested: Vec<_> = final_values.keys().collect();
        for batch in requested.chunks(8) {
            let keys: Vec<_> = batch.iter().map(|key| prefixed(DATA, key)).collect();
            let mut values = self.storage.get(keys.clone()).await?;
            decrypt_data_values(&self.storage, &self.actor.namespace, &mut values).await?;
            let old = previous_rows(&keys, values, &meta)?;
            for key in batch {
                let value = &final_values[*key];
                let previous = &old[&prefixed(DATA, key)];
                meta.bytes = replace_bytes(meta.bytes, key, previous.as_ref(), value.as_ref())?;
            }
        }
        if record
            .storage_bytes
            .is_some_and(|limit| meta.bytes > limit && meta.bytes > after_cleanup)
        {
            self.quota_rejections.inc();
            if !changes.is_empty() {
                meta.bytes = after_cleanup;
                changes.push(change(META.to_vec(), Some(self.encode_meta(&meta).await?)));
                self.storage.commit_at(changes, now).await?;
            }
            return Err(Status::resource_exhausted("namespace storage quota exceeded").into());
        }
        meta.revision = meta
            .revision
            .checked_add(1)
            .ok_or_else(|| Status::resource_exhausted("namespace revision exhausted"))?;
        meta.committed_at = now;
        for (key, value) in final_values {
            let encoded = match value {
                Some(value) => {
                    let row = Row {
                        version: 1,
                        revision: meta.revision,
                        value: Some(value),
                    };
                    Some(self.encode_row(&key, &row).await?)
                }
                None => None,
            };
            changes.push(change(prefixed(DATA, &key), encoded));
        }
        if let Some(id) = &write.retry {
            let retry_key = prefixed(RETRY, id.as_bytes());
            let retained = Retained {
                version: 1,
                revision: meta.revision,
                committed_at: now,
                expires_at: now
                    .checked_add(kv::RETRY_MS)
                    .ok_or_else(|| Status::out_of_range("retry expiry"))?,
                write: None,
                written_keys,
            };
            let encoded = self.encode_retry(&retry_key, &retained).await?;
            changes.push(change(retry_key, Some(encoded)));
        }
        let event = Retained {
            version: 1,
            revision: meta.revision,
            committed_at: now,
            expires_at: now
                .checked_add(kv::EVENT_MS)
                .ok_or_else(|| Status::out_of_range("event expiry"))?,
            write: Some(write),
            written_keys,
        };
        let encoded_event = self.encode_event(meta.revision, &event).await?;
        changes.push(change(
            prefixed(EVENT, &meta.revision.to_be_bytes()),
            Some(encoded_event),
        ));
        changes.push(change(META.to_vec(), Some(self.encode_meta(&meta).await?)));
        self.storage.commit_at(changes, now).await?;
        Ok(Reply {
            written_keys,
            ..answer(&meta)
        })
    }

    async fn list(&self, list: kv::List, meta: &Meta, now: u64) -> Result<Reply> {
        minimum(meta, list.min_revision)?;
        if list.limit == 0
            || list.limit > 1000
            || list.prefix.len() > kv::MAX_KEY
            || std::str::from_utf8(&list.prefix).is_err()
        {
            return Err(
                Status::invalid_argument("invalid LIST prefix or limit (1 to 1000)").into(),
            );
        }
        let mut start = prefixed(DATA, &list.prefix);
        if let Some(after) = list.after {
            valid_key(&after)?;
            start = start.max(exclusive(prefixed(DATA, &after)));
        }
        let mut reply = answer(meta);
        loop {
            let (page, more) = self.storage.scan(start.clone(), 128).await?;
            if more && page.is_empty() {
                return Err(Status::data_loss("volume scan made no progress").into());
            }
            for entry in &page {
                if entry.key < start {
                    return Err(Status::data_loss("volume scan regressed").into());
                }
                let Some(key) = entry.key.strip_prefix(DATA) else {
                    return Ok(reply);
                };
                if !key.starts_with(&list.prefix) {
                    return Ok(reply);
                }
                valid_key(key).map_err(|_| Status::data_loss("invalid stored customer key"))?;
                if let Some(bytes) = &entry.value {
                    let decrypted = self.decrypt_row(key, bytes).await?;
                    let raw = decrypted.as_deref().map_or(bytes.as_slice(), Vec::as_slice);
                    let mut value = decode_row(raw, meta)?;
                    if value.expired(now / 1000) {
                        continue;
                    }
                    if reply.items.len() == list.limit as usize {
                        reply.cursor = reply.items.last().map(|item| item.key.clone());
                        return Ok(reply);
                    }
                    value.value.clear();
                    reply.items.push(Item {
                        key: key.to_vec(),
                        value: Some(value),
                    });
                }
            }
            if !more {
                return Ok(reply);
            }
            start = exclusive(
                page.last()
                    .expect("nonempty page checked above")
                    .key
                    .clone(),
            );
        }
    }

    async fn cleanup(
        &mut self,
        meta: &mut Meta,
        now: u64,
        replacing: &BTreeMap<Vec<u8>, Option<Stored>>,
    ) -> Result<Vec<pb::Change>> {
        let mut changes = Vec::new();
        for (index, prefix) in [DATA, EVENT, RETRY].into_iter().enumerate() {
            let start = self.cleanup[index].clone();
            let (page, more) = match self.storage.scan(start.clone(), CLEAN_PAGE).await {
                Ok(page) => page,
                // Cleanup may lag (kv_actor.tla). A scan no slot can answer now, as when S3 is down and the actor's
                // rows are in the cold tier, leaves expired rows charged until a later event removes them, so the
                // event itself still commits (#61 / B-29). The changes already collected match `meta`.
                Err(volume::Error::Unavailable(_)) => return Ok(changes),
                Err(error) => return Err(error.into()),
            };
            if more && page.is_empty() {
                return Err(Status::data_loss("volume cleanup scan made no progress").into());
            }
            let mut within = true;
            for entry in &page {
                if entry.key < start {
                    return Err(Status::data_loss("volume cleanup scan regressed").into());
                }
                let Some(key) = entry.key.strip_prefix(prefix) else {
                    within = false;
                    break;
                };
                let Some(bytes) = &entry.value else { continue };
                let expired = if prefix == DATA {
                    valid_key(key).map_err(|_| Status::data_loss("invalid stored customer key"))?;
                    let decrypted = self.decrypt_row(key, bytes).await?;
                    let raw = decrypted.as_deref().map_or(bytes.as_slice(), Vec::as_slice);
                    let value = decode_row(raw, meta)?;
                    if replacing.contains_key(key) {
                        continue;
                    }
                    if value.expired(now / 1000) {
                        meta.bytes = replace_bytes(meta.bytes, key, Some(&value), None)?;
                        true
                    } else {
                        false
                    }
                } else {
                    let window = if prefix == EVENT {
                        kv::EVENT_MS
                    } else {
                        kv::RETRY_MS
                    };
                    let decrypted = if prefix == EVENT {
                        self.decrypt_event(key, bytes).await?
                    } else {
                        self.decrypt_meta(&entry.key, bytes).await?
                    };
                    let raw = decrypted.as_deref().map_or(bytes.as_slice(), Vec::as_slice);
                    let retained = decode_retained(raw, meta, window, prefix == EVENT)?;
                    if prefix == EVENT && key != retained.revision.to_be_bytes() {
                        return Err(Status::data_loss("event revision does not match key").into());
                    }
                    retained.expires_at <= now
                };
                if expired {
                    changes.push(change(entry.key.clone(), None));
                }
            }
            self.cleanup[index] = if more && within {
                exclusive(
                    page.last()
                        .expect("nonempty page checked above")
                        .key
                        .clone(),
                )
            } else {
                prefix.to_vec()
            };
        }
        Ok(changes)
    }
}

fn answer(meta: &Meta) -> Reply {
    Reply {
        revision: meta.revision,
        committed_at: meta.committed_at,
        ..Default::default()
    }
}

fn minimum(meta: &Meta, minimum: u64) -> std::result::Result<(), Status> {
    if meta.revision < minimum {
        Err(Status::unavailable("namespace is behind minimum revision"))
    } else {
        Ok(())
    }
}

fn prefixed(prefix: &[u8], key: &[u8]) -> Vec<u8> {
    [prefix, key].concat()
}
fn exclusive(mut key: Vec<u8>) -> Vec<u8> {
    key.push(0);
    key
}
fn change(key: Vec<u8>, value: Option<Vec<u8>>) -> pb::Change {
    pb::Change { key, value }
}
fn corrupt(error: prost::DecodeError) -> Status {
    Status::data_loss(error.to_string())
}

fn valid_key(key: &[u8]) -> std::result::Result<(), Status> {
    if key.is_empty()
        || key.len() > kv::MAX_KEY
        || matches!(key, b"." | b"..")
        || std::str::from_utf8(key).is_err()
    {
        Err(Status::invalid_argument(
            "key must be 1 to 512 UTF-8 bytes, excluding . and ..",
        ))
    } else {
        Ok(())
    }
}

fn validate_value(value: &Stored, now: Option<u64>) -> std::result::Result<(), Status> {
    if value.value.len() > kv::MAX_VALUE {
        return Err(Status::invalid_argument("value exceeds 25 MiB"));
    }
    if let Some(metadata) = &value.metadata
        && (metadata.len() > kv::MAX_METADATA
            || serde_json::from_str::<serde_json::Value>(metadata).is_err())
    {
        return Err(Status::invalid_argument(
            "metadata must be JSON of at most 1 KiB",
        ));
    }
    if let Some(now) = now
        && value.expiration != 0
        && value.expiration < now / 1000 + 60
    {
        return Err(Status::invalid_argument(
            "expiration must be at least 60 seconds ahead",
        ));
    }
    Ok(())
}

fn validate_write(
    write: &Write,
    now: u64,
) -> std::result::Result<BTreeMap<Vec<u8>, Option<Stored>>, Status> {
    if write.changes.is_empty() || write.changes.len() > kv::MAX_BULK {
        return Err(Status::invalid_argument(
            "write requires 1 to 10000 mutations",
        ));
    }
    let mut bytes = 0usize;
    let mut final_values = BTreeMap::new();
    for mutation in &write.changes {
        valid_key(&mutation.key)?;
        let mut resolved = mutation.value.clone();
        if let Some(ttl) = mutation.expiration_ttl {
            let value = resolved
                .as_mut()
                .ok_or_else(|| Status::invalid_argument("a delete has no expiration"))?;
            if ttl < 60 || value.expiration != 0 {
                return Err(Status::invalid_argument(
                    "relative expiration must be at least 60 seconds and exclude absolute expiration",
                ));
            }
            value.expiration = (now / 1000)
                .checked_add(ttl)
                .ok_or_else(|| Status::invalid_argument("expiration overflow"))?;
        }
        if let Some(value) = &resolved {
            validate_value(value, Some(now))?;
        }
        bytes = bytes
            .checked_add(mutation.key.len())
            .and_then(|n| {
                n.checked_add(mutation.value.as_ref().map_or(0, |v| {
                    v.value.len() + v.metadata.as_ref().map_or(0, String::len)
                }))
            })
            .ok_or_else(|| Status::invalid_argument("request size overflow"))?;
        if bytes > kv::MAX_REQUEST {
            return Err(Status::invalid_argument("request exceeds 100 MiB"));
        }
        final_values.insert(mutation.key.clone(), resolved);
    }
    Ok(final_values)
}

async fn decrypt_data_values(
    storage: &Storage,
    namespace: &str,
    values: &mut [pb::Value],
) -> std::result::Result<(), volume::Error> {
    let Some(keys) = storage.actor_keys() else {
        return Ok(());
    };
    for entry in values {
        if let Some(bytes) = entry.value.as_ref() {
            let customer_key = entry
                .key
                .strip_prefix(DATA)
                .ok_or_else(|| volume::Error::Rpc(Status::data_loss("unexpected KV data key")))?;
            let mut plain = keys
                .decrypt_kv_value(namespace, customer_key, bytes)
                .await
                .map_err(|err| {
                    if matches!(
                        err,
                        bedrock_lib::crypto::CryptoError::Revoked { .. }
                            | bedrock_lib::crypto::CryptoError::RegionDenied { .. }
                    ) {
                        storage.evict_crypto_state();
                    }
                    crypto_error_to_volume(err)
                })?;
            entry.value = Some(std::mem::take(&mut *plain));
        }
    }
    Ok(())
}

fn decode_row(bytes: &[u8], meta: &Meta) -> std::result::Result<Stored, Status> {
    let row = Row::decode(bytes).map_err(corrupt)?;
    if row.version != 1 || row.revision == 0 || row.revision > meta.revision {
        return Err(Status::data_loss("invalid KV value envelope"));
    }
    let value = row
        .value
        .ok_or_else(|| Status::data_loss("missing KV value"))?;
    validate_value(&value, None).map_err(|e| Status::data_loss(e.message().to_owned()))?;
    Ok(value)
}

fn previous_rows(
    requested: &[Vec<u8>],
    values: Vec<pb::Value>,
    meta: &Meta,
) -> std::result::Result<BTreeMap<Vec<u8>, Option<Stored>>, Status> {
    let mut rows = BTreeMap::new();
    for value in values {
        if !requested.contains(&value.key) || rows.contains_key(&value.key) {
            return Err(Status::data_loss(
                "volume GET returned an unexpected or duplicate key",
            ));
        }
        rows.insert(
            value.key,
            value
                .value
                .map(|bytes| decode_row(&bytes, meta))
                .transpose()?,
        );
    }
    if rows.len() != requested.len() {
        return Err(Status::data_loss("volume GET omitted a requested key"));
    }
    Ok(rows)
}

fn decode_retained(
    bytes: &[u8],
    meta: &Meta,
    window: u64,
    event: bool,
) -> std::result::Result<Retained, Status> {
    let row = Retained::decode(bytes).map_err(corrupt)?;
    if row.version != 1
        || row.revision == 0
        || row.revision > meta.revision
        || row.committed_at.checked_add(window) != Some(row.expires_at)
        || row.write.is_some() != event
        || row.written_keys == 0
        || row.written_keys as usize > kv::MAX_BULK
        || row
            .write
            .as_ref()
            .is_some_and(|write| write.changes.len() != row.written_keys as usize)
    {
        return Err(Status::data_loss("invalid KV retained record"));
    }
    Ok(row)
}

fn replace_bytes(
    current: u64,
    key: &[u8],
    old: Option<&Stored>,
    new: Option<&Stored>,
) -> std::result::Result<u64, Status> {
    let size = |value: &Stored| (key.len() + value.encoded_len()) as u64;
    current
        .checked_sub(old.map_or(0, size))
        .and_then(|n| n.checked_add(new.map_or(0, size)))
        .ok_or_else(|| Status::data_loss("KV quota accounting overflow or underflow"))
}

async fn get_items<F, Fut>(get: kv::Get, meta: &Meta, now_ms: u64, mut fetch: F) -> Result<Reply>
where
    F: FnMut(Vec<Vec<u8>>) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<Vec<pb::Value>, volume::Error>>,
{
    minimum(meta, get.min_revision)?;
    if get.keys.is_empty() || get.keys.len() > 100 {
        return Err(Status::invalid_argument("GET requires 1 to 100 keys").into());
    }
    let mut counts: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
    for key in &get.keys {
        valid_key(key)?;
        *counts.entry(prefixed(DATA, key)).or_default() += 1;
    }
    let unique: Vec<Vec<u8>> = counts.keys().cloned().collect();
    let mut rows: BTreeMap<Vec<u8>, Stored> = BTreeMap::new();
    let mut size = 0usize;
    for batch in unique.chunks(8) {
        let keys = batch.to_vec();
        let fetched = previous_rows(&keys, fetch(keys.clone()).await?, meta)?;
        for (key, value) in fetched {
            let Some(value) = value.filter(|v| !v.expired(now_ms / 1000)) else {
                continue;
            };
            let count = counts.get(&key).copied().unwrap_or(1);
            size = size.saturating_add(value.encoded_len().saturating_mul(count));
            if size > kv::MAX_REQUEST {
                return Err(Status::resource_exhausted("GET response exceeds 100 MiB").into());
            }
            rows.insert(key, value);
        }
    }
    let mut reply = answer(meta);
    for key in get.keys {
        let full = prefixed(DATA, &key);
        let remaining = counts.get_mut(&full).expect("key was counted");
        *remaining -= 1;
        let value = if *remaining == 0 {
            rows.remove(&full)
        } else {
            rows.get(&full).cloned()
        };
        reply.items.push(Item { key, value });
    }
    Ok(reply)
}

#[cfg(test)]
#[path = "../tests/unit/kv.rs"]
mod tests;
