//! Customer KV REST and per-cell value-cache front (#126 / S-18).

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, Path, Query, State};
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use base64::Engine;
use bedrock_lib::client::Client;
use bedrock_lib::health::protection::{self, Coalescer, Limiter};
use bedrock_lib::kv::{
    self, Get, Item, List, Mutation, Record, Reply, Stored, Write, request::Operation,
};
use bedrock_lib::membership;
use bedrock_lib::placement;
use bedrock_lib::relays::sources::Spread;
use bedrock_lib::replication::pb;
use bedrock_lib::transport::Caller;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::histogram::{Histogram, exponential_buckets};
use prost::Message;
use serde::Deserialize;
use serde_json::{Value, json};
use tonic::Status;

use crate::namespaces;
use crate::storage::ValueCache;

#[derive(Clone)]
struct LocalReply {
    revision: u64,
    value: Option<(Bytes, u64)>,
}

enum ReadValue {
    /// Already validated on `fetch` and expiry-checked via cached `expiration`.
    Encoded(Bytes),
    /// Decoded and validated once from a remote peer `pb::GetReply`.
    Decoded(Stored),
}

type Landed = (u64, Result<LocalReply, Status>);

#[derive(Clone)]
pub struct Values {
    client: Arc<Client>,
    directory: Arc<kv::DirectoryView>,
    members: Arc<membership::View>,
    node_id: String,
    cell: String,
    cache: Arc<ValueCache>,
    misses: Arc<Coalescer<(String, Vec<u8>), Landed>>,
    limiter: Arc<Limiter>,
    latency: Histogram,
    extra_fills: Counter,
}

impl Values {
    pub fn new(
        admin: &bedrock_lib::admin::Admin,
        directory: Arc<kv::DirectoryView>,
        members: Arc<membership::View>,
        node_id: String,
        cell: String,
        budget_bytes: u64,
    ) -> Self {
        let metrics = protection::Metrics::new(admin);
        let latency = Histogram::new(exponential_buckets(0.000_1, 2.0, 18));
        admin.register(
            "kv_read_seconds",
            "Customer-KV single-key read latency through the cell value cache",
            latency.clone(),
        );
        let extra_fills = Counter::default();
        admin.register(
            "kv_value_cache_extra_fills",
            "Values fetched from the namespace actor by a cache other than the key's first-ranked one",
            extra_fills.clone(),
        );
        Self {
            client: directory.client.clone(),
            directory,
            members,
            node_id,
            cell,
            cache: Arc::new(ValueCache::new(admin, budget_bytes)),
            misses: Arc::new(Coalescer::new("kv_holder", &metrics)),
            limiter: Arc::new(Limiter::new(
                "kv_holder",
                protection::RECENT_STATE,
                &metrics,
            )),
            latency,
            extra_fills,
        }
    }

    async fn record(&self, tenant: &str, id: &str, minimum: u64) -> Result<Record, Status> {
        let record = self.directory.record(id, minimum).await?;
        if record.tenant != tenant || namespaces::admit_open(&record).is_err() {
            return Err(Status::not_found("namespace not found"));
        }
        Ok(record)
    }

    async fn call(&self, record: &Record, operation: Operation) -> Result<Reply, Status> {
        let _permit =
            if matches!(operation, Operation::Get(_) | Operation::List(_)) {
                Some(self.limiter.acquire(&self.cell).await.map_err(|error| {
                    Status::unavailable(format!("holder read capacity: {error}"))
                })?)
            } else {
                None
            };
        kv::call(
            &self.directory,
            record,
            kv::Request {
                tenant: record.tenant.clone(),
                operation: Some(operation),
                ..Default::default()
            },
        )
        .await
    }

    /// The peer endpoint never forwards to another cache: a miss goes straight to the actor.
    async fn local(&self, record: &Record, key: &[u8], minimum: u64) -> Result<LocalReply, Status> {
        if let Some((bytes, revision, expiration)) =
            self.cache.get_with_expiration(&record.id, key, minimum)
            && !expired(expiration)
        {
            return Ok(LocalReply {
                revision,
                value: Some((bytes, expiration)),
            });
        }
        let accept = |(asked, answer): &Landed| match answer {
            Ok(reply) => reply.revision >= minimum,
            Err(_) => *asked <= minimum,
        };
        let mut reply = self
            .misses
            .run((record.id.clone(), key.to_vec()), accept, || async {
                (minimum, self.fetch(record, key, minimum).await)
            })
            .await
            .1?;
        if let Some((_, expiration)) = reply.value
            && expired(expiration)
        {
            reply.value = None;
        }
        Ok(reply)
    }

    async fn fetch(&self, record: &Record, key: &[u8], minimum: u64) -> Result<LocalReply, Status> {
        // A delayed fetch must not start a new 60-second freshness window on arrival.
        let started = bedrock_lib::monotonic_now();
        let reply = self
            .call(
                record,
                Operation::Get(Get {
                    keys: vec![key.to_vec()],
                    min_revision: minimum,
                }),
            )
            .await?;
        let item = reply
            .items
            .into_iter()
            .next()
            .ok_or_else(|| Status::data_loss("holder omitted requested key"))?;
        if item.key != key || reply.revision < minimum {
            return Err(Status::data_loss(
                "holder returned another key or an old revision",
            ));
        }
        let value = match item.value {
            Some(v) => {
                let v = stored(v.value, v.metadata, v.expiration)
                    .map_err(|_| Status::data_loss("invalid stored value"))?;
                (!v.expired(bedrock_lib::wall_ms() / 1000)).then_some(v)
            }
            None => None,
        };
        let value = value.map(|v| {
            let expiration = v.expiration;
            let bytes = Bytes::from(v.encode_to_vec());
            self.cache.fill_at_bytes(
                &record.id,
                key,
                bytes.clone(),
                expiration,
                reply.revision,
                started,
            );
            let hash = placement::hash_of("kv", &record.id, key);
            if let Ok(members) = self.members.members()
                && preferred_node(hash, members.values())
                    .is_some_and(|preferred| preferred != self.node_id)
            {
                self.extra_fills.inc();
            }
            (bytes, expiration)
        });
        Ok(LocalReply {
            revision: reply.revision,
            value,
        })
    }

    async fn read(
        &self,
        record: &Record,
        key: &[u8],
        minimum: u64,
    ) -> Result<(u64, Option<ReadValue>), Status> {
        let started = bedrock_lib::monotonic_now();
        let result = self.read_through(record, key, minimum).await;
        self.latency
            .observe((bedrock_lib::monotonic_now() - started).as_secs_f64());
        result
    }

    async fn read_through(
        &self,
        record: &Record,
        key: &[u8],
        minimum: u64,
    ) -> Result<(u64, Option<ReadValue>), Status> {
        let members = self.members.members()?;
        let candidates = self.client.kv_caches(members.values(), &record.id, key);
        let mut last = Status::unavailable("no healthy KV cache in this cell");
        for member in candidates {
            let _busy = self.client.spread().busy(&member.address);
            if member.node_id == self.node_id {
                match self.local(record, key, minimum).await {
                    Ok(reply) if reply.revision >= minimum => {
                        let value = reply.value.map(|(bytes, _)| ReadValue::Encoded(bytes));
                        if value.is_some() {
                            self.client.kv_found(&record.id, key);
                        }
                        return Ok((reply.revision, value));
                    }
                    Ok(_) => last = Status::data_loss("cache returned an old revision"),
                    Err(error) if kv::terminal_read_error(&error) => return Err(error),
                    Err(error) => last = error,
                }
                continue;
            }
            let mut request = tonic::Request::new(pb::GetRequest {
                dataset: "kv".into(),
                namespace: record.id.clone(),
                key: key.to_vec(),
                min_revision: minimum,
            });
            request
                .metadata_mut()
                .insert(kv::DIRECTORY_REVISION, self.directory.minimum().into());
            let result = self
                .client
                .call_member(member, |channel| async move {
                    let response = pb::reads_client::ReadsClient::new(channel)
                        .max_decoding_message_size(kv::MAX_MESSAGE_BYTES)
                        .max_encoding_message_size(kv::MAX_MESSAGE_BYTES)
                        .get(request)
                        .await?;
                    let observed = kv::directory_revision(response.metadata())?;
                    Ok(tonic::Response::new((response.into_inner(), observed)))
                })
                .await
                .map(|(reply, observed)| {
                    self.directory.observe(observed);
                    reply
                });
            match result {
                Ok(reply) if reply.revision >= minimum => {
                    let value = match reply.value {
                        Some(bytes) => {
                            let stored = decode(&bytes)?;
                            if stored.expired(bedrock_lib::wall_ms() / 1000) {
                                None
                            } else {
                                Some(ReadValue::Decoded(stored))
                            }
                        }
                        None => None,
                    };
                    if value.is_some() {
                        self.client.kv_found(&record.id, key);
                    }
                    // Do not cache a peer answer: it would reset the source cache's TTL.
                    return Ok((reply.revision, value));
                }
                Ok(_) => last = Status::data_loss("cache returned an old revision"),
                Err(error) if kv::terminal_read_error(&error) => return Err(error),
                Err(error) => last = error,
            }
        }
        Err(last)
    }
}

#[tonic::async_trait]
impl pb::reads_server::Reads for Values {
    async fn get(
        &self,
        request: tonic::Request<pb::GetRequest>,
    ) -> Result<tonic::Response<pb::GetReply>, Status> {
        if let Some(caller) = Caller::of(&request) {
            caller.require(&["kv", "compute", "gateway"], Some(&self.cell))?;
        }
        let minimum = kv::directory_revision(request.metadata())?;
        let request = request.into_inner();
        if request.dataset != "kv" {
            return Err(Status::failed_precondition(
                "only customer KV is hosted here",
            ));
        }
        kv::valid_key(&request.key)?;
        let record = self.directory.record(&request.namespace, minimum).await?;
        if namespaces::admit_open(&record).is_err() {
            return Err(Status::not_found("namespace not found"));
        }
        let local = self
            .local(&record, &request.key, request.min_revision)
            .await?;
        let mut response = tonic::Response::new(pb::GetReply {
            revision: local.revision,
            value: local.value.map(|(bytes, _)| bytes.to_vec()),
        });
        response
            .metadata_mut()
            .insert(kv::DIRECTORY_REVISION, self.directory.minimum().into());
        Ok(response)
    }

    async fn list(
        &self,
        _: tonic::Request<pb::ListRequest>,
    ) -> Result<tonic::Response<pb::ListReply>, Status> {
        Err(Status::unimplemented("KV LIST uses the namespace holder"))
    }
}

pub fn routes(values: Arc<Values>) -> Router {
    const NS: &str = "/client/v4/accounts/{tenant}/storage/kv/namespaces/{id}";
    Router::new()
        .route(
            &format!("{NS}/values/{{*key}}"),
            get(get_value).put(put_value).delete(delete_value),
        )
        .route(&format!("{NS}/metadata/{{*key}}"), get(get_metadata))
        .route(&format!("{NS}/keys"), get(list))
        .route(&format!("{NS}/bulk"), put(bulk_put))
        .route(&format!("{NS}/bulk/delete"), post(bulk_delete))
        .route(&format!("{NS}/bulk/get"), post(bulk_get))
        .layer(DefaultBodyLimit::max(kv::MAX_REQUEST))
        .with_state(values)
}

#[derive(Default, Deserialize)]
struct ReadQuery {
    #[serde(default)]
    min_revision: u64,
    #[serde(default)]
    directory_min_revision: u64,
}

async fn get_value(
    State(values): State<Arc<Values>>,
    Path((tenant, id, key)): Path<(String, String, String)>,
    Query(query): Query<ReadQuery>,
) -> Response {
    let result = async {
        kv::valid_key(key.as_bytes())?;
        let record = values
            .record(&tenant, &id, query.directory_min_revision)
            .await?;
        let (revision, value) = values
            .read(&record, key.as_bytes(), query.min_revision)
            .await?;
        let stored = match value {
            Some(ReadValue::Encoded(bytes)) => {
                Stored::decode(bytes).map_err(|e| Status::data_loss(e.to_string()))?
            }
            Some(ReadValue::Decoded(stored)) => stored,
            None => return Err(Status::not_found("key not found")),
        };
        Ok::<_, Status>((revision, stored.value))
    }
    .await;
    match result {
        Ok((revision, body)) => (
            [
                (header::CONTENT_TYPE, "application/octet-stream".to_owned()),
                (
                    header::HeaderName::from_static("x-bedrock-revision"),
                    revision.to_string(),
                ),
            ],
            body,
        )
            .into_response(),
        Err(error) => error_response(error),
    }
}

async fn get_metadata(
    State(values): State<Arc<Values>>,
    Path((tenant, id, key)): Path<(String, String, String)>,
    Query(query): Query<ReadQuery>,
) -> Response {
    let result = async {
        kv::valid_key(key.as_bytes())?;
        let record = values
            .record(&tenant, &id, query.directory_min_revision)
            .await?;
        let (_, value) = values
            .read(&record, key.as_bytes(), query.min_revision)
            .await?;
        let stored = match value {
            Some(ReadValue::Encoded(bytes)) => {
                Stored::decode(bytes).map_err(|e| Status::data_loss(e.to_string()))?
            }
            Some(ReadValue::Decoded(stored)) => stored,
            None => return Err(Status::not_found("key not found")),
        };
        metadata(&stored.metadata)
    }
    .await;
    response(result)
}

#[derive(Default, Deserialize)]
struct Expiry {
    expiration: Option<u64>,
    expiration_ttl: Option<u64>,
}

async fn put_value(
    State(values): State<Arc<Values>>,
    Path((tenant, id, key)): Path<(String, String, String)>,
    Query(expiry): Query<Expiry>,
    request: Request<Body>,
) -> Response {
    let result = async {
        let headers = request.headers().clone();
        let (value, metadata) = value_and_metadata(request).await?;
        let mut value = stored(
            value,
            metadata,
            expiration(expiry.expiration, expiry.expiration_ttl)?,
        )?;
        if expiry.expiration_ttl.is_some() {
            value.expiration = 0;
        }
        write(
            &values,
            &tenant,
            &id,
            &headers,
            vec![Mutation {
                key: valid_key(&key)?,
                value: Some(value),
                expiration_ttl: expiry.expiration_ttl,
            }],
            false,
        )
        .await
    }
    .await;
    response(result)
}

async fn delete_value(
    State(values): State<Arc<Values>>,
    Path((tenant, id, key)): Path<(String, String, String)>,
    headers: HeaderMap,
) -> Response {
    let result = async {
        write(
            &values,
            &tenant,
            &id,
            &headers,
            vec![Mutation {
                key: valid_key(&key)?,
                value: None,
                expiration_ttl: None,
            }],
            false,
        )
        .await
    }
    .await;
    response(result)
}

#[derive(Deserialize)]
struct BulkPair {
    key: String,
    value: String,
    #[serde(default)]
    base64: bool,
    expiration: Option<u64>,
    expiration_ttl: Option<u64>,
    metadata: Option<Value>,
}

async fn bulk_put(
    State(values): State<Arc<Values>>,
    Path((tenant, id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let result = async {
        let pairs: Vec<BulkPair> = json_body(&body)?;
        bulk_size(pairs.len(), kv::MAX_BULK)?;
        let changes = pairs
            .into_iter()
            .map(|pair| {
                let value = if pair.base64 {
                    base64::engine::general_purpose::STANDARD
                        .decode(pair.value)
                        .map_err(|_| Status::invalid_argument("value is not base64"))?
                } else {
                    pair.value.into_bytes()
                };
                let expires = expiration(pair.expiration, pair.expiration_ttl)?;
                Ok(Mutation {
                    key: valid_key(&pair.key)?,
                    value: Some(stored(
                        value,
                        pair.metadata.map(|m| m.to_string()),
                        if pair.expiration_ttl.is_some() {
                            0
                        } else {
                            expires
                        },
                    )?),
                    expiration_ttl: pair.expiration_ttl,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        write(&values, &tenant, &id, &headers, changes, true).await
    }
    .await;
    response(result)
}

async fn bulk_delete(
    State(values): State<Arc<Values>>,
    Path((tenant, id)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let result = async {
        let keys: Vec<String> = json_body(&body)?;
        bulk_size(keys.len(), kv::MAX_BULK)?;
        let changes = keys
            .iter()
            .map(|key| {
                Ok(Mutation {
                    key: valid_key(key)?,
                    value: None,
                    expiration_ttl: None,
                })
            })
            .collect::<Result<Vec<_>, Status>>()?;
        write(&values, &tenant, &id, &headers, changes, true).await
    }
    .await;
    response(result)
}

async fn write(
    values: &Values,
    tenant: &str,
    id: &str,
    headers: &HeaderMap,
    changes: Vec<Mutation>,
    bulk: bool,
) -> Result<Value, Status> {
    let retry = text_header(headers, "idempotency-key")?;
    let expected = text_header(headers, "if-match")?
        .map(|value| {
            value
                .parse::<u64>()
                .map_err(|_| Status::invalid_argument("If-Match must be a revision"))
        })
        .transpose()?;
    let minimum = text_header(headers, kv::DIRECTORY_REVISION)?
        .map(|v| {
            v.parse::<u64>()
                .map_err(|_| Status::invalid_argument("invalid directory minimum revision"))
        })
        .transpose()?
        .unwrap_or(0);
    let record = values.record(tenant, id, minimum).await?;
    let reply = values
        .call(
            &record,
            Operation::Write(Write {
                changes,
                retry,
                expected,
            }),
        )
        .await?;
    Ok(if bulk {
        json!({"successful_key_count": reply.written_keys, "unsuccessful_keys": [], "revision": reply.revision, "committed_at": reply.committed_at})
    } else {
        json!({"revision": reply.revision, "committed_at": reply.committed_at})
    })
}

#[derive(Deserialize)]
struct BulkGet {
    keys: Vec<String>,
    #[serde(default)]
    with_metadata: bool,
    #[serde(default)]
    min_revision: u64,
    #[serde(default)]
    directory_min_revision: u64,
    #[serde(default = "text_type")]
    r#type: String,
}
fn text_type() -> String {
    "text".into()
}

async fn bulk_get(
    State(values): State<Arc<Values>>,
    Path((tenant, id)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    let result = async {
        let query: BulkGet = json_body(&body)?;
        bulk_size(query.keys.len(), 100)?;
        if query.r#type != "text" && query.r#type != "json" {
            return Err(Status::invalid_argument("type must be text or json"));
        }
        let keys = query
            .keys
            .iter()
            .map(|key| valid_key(key))
            .collect::<Result<Vec<_>, _>>()?;
        let record = values
            .record(&tenant, &id, query.directory_min_revision)
            .await?;
        // One holder snapshot preserves bulk atomicity; independent cache hits need not share a revision.
        let reply = values
            .call(
                &record,
                Operation::Get(Get {
                    keys: keys.clone(),
                    min_revision: query.min_revision,
                }),
            )
            .await?;
        if reply.items.len() != keys.len()
            || reply
                .items
                .iter()
                .zip(&keys)
                .any(|(item, key)| item.key != *key)
        {
            return Err(Status::data_loss("holder omitted requested keys"));
        }
        let mut found = serde_json::Map::new();
        for item in reply.items {
            let key =
                String::from_utf8(item.key).map_err(|_| Status::data_loss("key is not UTF-8"))?;
            let value = item
                .value
                .filter(|v| !v.expired(bedrock_lib::wall_ms() / 1000));
            let entry = match value {
                None => Value::Null,
                Some(value) => {
                    let text = String::from_utf8(value.value)
                        .map_err(|_| Status::invalid_argument("value is not UTF-8"))?;
                    let data = if query.r#type == "json" {
                        serde_json::from_str(&text)
                            .map_err(|_| Status::invalid_argument("value is not JSON"))?
                    } else {
                        Value::String(text)
                    };
                    if query.with_metadata {
                        json!({"value":data, "metadata": metadata(&value.metadata)?})
                    } else {
                        data
                    }
                }
            };
            found.insert(key, entry);
        }
        Ok(json!({"values": found, "revision": reply.revision}))
    }
    .await;
    response(result)
}

#[derive(Default, Deserialize)]
struct ListQuery {
    #[serde(default)]
    prefix: String,
    cursor: Option<String>,
    limit: Option<u32>,
    #[serde(default)]
    min_revision: u64,
    #[serde(default)]
    directory_min_revision: u64,
}

async fn list(
    State(values): State<Arc<Values>>,
    Path((tenant, id)): Path<(String, String)>,
    Query(query): Query<ListQuery>,
) -> Response {
    let result = async {
        let limit = query.limit.unwrap_or(1000);
        if !(1..=1000).contains(&limit) || query.prefix.len() > kv::MAX_KEY { return Err(Status::invalid_argument("limit must be 1 to 1000 and prefix at most 512 bytes")); }
        let after = query.cursor.filter(|c| !c.is_empty()).map(|c| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(c).map_err(|_| Status::invalid_argument("invalid cursor"))).transpose()?;
        if let Some(after) = &after { kv::valid_key(after)?; }
        let record = values.record(&tenant, &id, query.directory_min_revision).await?;
        let reply = values.call(&record, Operation::List(List { prefix: query.prefix.into_bytes(), after, limit, min_revision: query.min_revision })).await?;
        let keys = reply.items.into_iter().map(listed).collect::<Result<Vec<_>, _>>()?;
        let cursor = reply.cursor.map(|c| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(c)).unwrap_or_default();
        let info = json!({"count": keys.len(), "cursor":cursor, "list_complete":cursor.is_empty(), "revision":reply.revision});
        Ok((Value::Array(keys), info))
    }.await;
    match result {
        Ok((keys, info)) => namespaces::ok_envelope(keys, Some(info)),
        Err(e) => error_response(e),
    }
}

fn listed(item: Item) -> Result<Value, Status> {
    let key = String::from_utf8(item.key).map_err(|_| Status::data_loss("key is not UTF-8"))?;
    let stored = item
        .value
        .ok_or_else(|| Status::data_loss("LIST returned an absent item"))?;
    let mut value = json!({"name":key, "metadata":metadata(&stored.metadata)?});
    if stored.expiration != 0 {
        value["expiration"] = json!(stored.expiration);
    }
    Ok(value)
}

fn metadata(value: &Option<String>) -> Result<Value, Status> {
    value
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map(|v| v.unwrap_or(Value::Null))
        .map_err(|_| Status::data_loss("stored metadata is not JSON"))
}
fn expired(expiration: u64) -> bool {
    expiration != 0 && expiration <= bedrock_lib::wall_ms() / 1000
}

/// The `admin_listen` `/hot-keys` body: the hottest keys this node has read, and their namespaces, hottest first. A
/// namespace's rate sums its listed keys only, so it is a lower bound. Keys are base64.
pub fn hot_keys(spread: &Spread) -> String {
    let hot = spread.hottest();
    let mut sums = BTreeMap::<&str, (u64, usize)>::new();
    for key in &hot {
        let sum = sums.entry(&key.namespace).or_default();
        sum.0 += u64::from(key.reads_per_second);
        sum.1 += 1;
    }
    let mut namespaces: Vec<_> = sums.into_iter().collect();
    namespaces.sort_by_key(|&(namespace, (rate, _))| (Reverse(rate), namespace));
    let keys: Vec<Value> = hot
        .iter()
        .map(|hot| {
            json!({
                "namespace": hot.namespace,
                "key": base64::engine::general_purpose::STANDARD.encode(&hot.key),
                "reads_per_second": hot.reads_per_second,
                "caches": hot.caches,
            })
        })
        .collect();
    let namespaces: Vec<Value> = namespaces
        .into_iter()
        .map(|(namespace, (rate, keys))| {
            json!({ "namespace": namespace, "reads_per_second": rate, "keys": keys })
        })
        .collect();
    json!({ "keys": keys, "namespaces": namespaces }).to_string()
}

fn node_score(hash: u64, node: &str) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325_u64;
    for byte in node.bytes() {
        h = (h ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3);
    }
    placement::mix64(h ^ hash)
}
fn preferred_node<'a>(
    hash: u64,
    members: impl IntoIterator<Item = &'a pb::Member>,
) -> Option<&'a str> {
    members
        .into_iter()
        .map(|m| (node_score(hash, &m.node_id), m.node_id.as_str()))
        .max_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(a.1)))
        .map(|(_, id)| id)
}
fn decode(bytes: &[u8]) -> Result<Stored, Status> {
    let value = Stored::decode(bytes).map_err(|e| Status::data_loss(e.to_string()))?;
    stored(value.value, value.metadata, value.expiration)
        .map_err(|_| Status::data_loss("invalid stored value"))
}
fn json_body<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Status> {
    serde_json::from_slice(bytes).map_err(|e| Status::invalid_argument(e.to_string()))
}
fn text_header(headers: &HeaderMap, name: &str) -> Result<Option<String>, Status> {
    headers
        .get(name)
        .map(|v| {
            v.to_str()
                .ok()
                .filter(|v| !v.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| Status::invalid_argument(format!("invalid {name}")))
        })
        .transpose()
}
fn bulk_size(count: usize, max: usize) -> Result<(), Status> {
    if count == 0 || count > max {
        Err(Status::invalid_argument(format!(
            "expected 1 to {max} keys"
        )))
    } else {
        Ok(())
    }
}
fn valid_key(key: &str) -> Result<Vec<u8>, Status> {
    kv::valid_key(key.as_bytes())?;
    Ok(key.as_bytes().to_vec())
}
fn expiration(at: Option<u64>, ttl: Option<u64>) -> Result<u64, Status> {
    let now = bedrock_lib::wall_ms() / 1000;
    let at = match (at, ttl) {
        (None, None) => return Ok(0),
        (Some(at), None) => at,
        (None, Some(ttl)) => now
            .checked_add(ttl)
            .ok_or_else(|| Status::invalid_argument("expiration overflow"))?,
        _ => {
            return Err(Status::invalid_argument(
                "give expiration or expiration_ttl, not both",
            ));
        }
    };
    if at < now.saturating_add(60) {
        return Err(Status::invalid_argument(
            "expiration must be at least 60 seconds in the future",
        ));
    }
    Ok(at)
}
fn stored(value: Vec<u8>, metadata: Option<String>, expiration: u64) -> Result<Stored, Status> {
    let limit = |_| Status::resource_exhausted("value or metadata exceeds KV limit");
    kv::valid_value(&value).map_err(limit)?;
    if let Some(metadata) = &metadata {
        kv::valid_metadata(metadata).map_err(|error| {
            if error.code() == tonic::Code::ResourceExhausted {
                limit(error)
            } else {
                error
            }
        })?;
    }
    Ok(Stored {
        value,
        metadata,
        expiration,
    })
}

async fn value_and_metadata(request: Request<Body>) -> Result<(Vec<u8>, Option<String>), Status> {
    let is_multipart = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|media| media.trim().eq_ignore_ascii_case("multipart/form-data"))
        });
    if !is_multipart {
        let body = Bytes::from_request(request, &())
            .await
            .map_err(|e| Status::invalid_argument(e.body_text()))?;
        return Ok((body.to_vec(), None));
    }
    let mut form = Multipart::from_request(request, &())
        .await
        .map_err(|e| Status::invalid_argument(e.body_text()))?;
    let (mut value, mut metadata) = (None, None);
    while let Some(field) = form
        .next_field()
        .await
        .map_err(|e| Status::invalid_argument(e.body_text()))?
    {
        let name = field.name().unwrap_or_default().to_owned();
        let bytes = field
            .bytes()
            .await
            .map_err(|e| Status::invalid_argument(e.body_text()))?;
        match name.as_str() {
            "value" if value.is_none() => value = Some(bytes.to_vec()),
            "metadata" if metadata.is_none() => {
                metadata = Some(
                    String::from_utf8(bytes.to_vec())
                        .map_err(|_| Status::invalid_argument("metadata must be UTF-8 JSON"))?,
                )
            }
            "value" | "metadata" => {
                return Err(Status::invalid_argument("duplicate multipart field"));
            }
            _ => {}
        }
    }
    Ok((
        value.ok_or_else(|| Status::invalid_argument("multipart body has no value field"))?,
        metadata,
    ))
}

fn response(result: Result<Value, Status>) -> Response {
    match result {
        Ok(value) => namespaces::ok_envelope(value, None),
        Err(error) => error_response(error),
    }
}
fn error_response(error: Status) -> Response {
    let status = match error.code() {
        tonic::Code::NotFound => StatusCode::NOT_FOUND,
        tonic::Code::InvalidArgument => StatusCode::BAD_REQUEST,
        tonic::Code::ResourceExhausted => StatusCode::PAYLOAD_TOO_LARGE,
        tonic::Code::Aborted | tonic::Code::FailedPrecondition | tonic::Code::AlreadyExists => {
            StatusCode::CONFLICT
        }
        tonic::Code::DataLoss | tonic::Code::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    namespaces::err_envelope(status, error.message())
}

#[cfg(test)]
#[path = "../tests/unit/operations.rs"]
mod tests;
