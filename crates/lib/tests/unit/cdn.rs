use super::*;

fn row() -> PathRow {
    PathRow {
        sha256: Hash::of(b"<html>"),
        content_type: "text/html; charset=utf-8".into(),
        size: 6,
    }
}

#[test]
fn a_path_row_round_trips_and_every_malformed_value_is_an_error() {
    let encoded = row().encode().unwrap();
    assert_eq!(PathRow::decode(&encoded), Ok(row()));
    let empty = PathRow {
        content_type: String::new(),
        ..row()
    };
    assert_eq!(PathRow::decode(&empty.encode().unwrap()), Ok(empty));

    let mut version = encoded.clone();
    version[0] = 2;
    let mut control = encoded.clone();
    control.push(b'\n');
    let mut utf8 = encoded.clone();
    utf8.push(0xff);
    for value in [&[][..], &encoded[..HEADER - 1], &version, &control, &utf8] {
        assert!(PathRow::decode(value).is_err(), "{value:?}");
    }
    let header = PathRow {
        content_type: "text/html\r\nx: y".into(),
        ..row()
    };
    assert!(header.encode().is_err());
}

#[test]
fn keys_have_one_parse_and_refuse_ambiguous_deployment_ids() {
    let hash = row().sha256;
    assert_eq!(
        path_key("d1", "/assets/a.css").unwrap(),
        b"path/d1//assets/a.css"
    );
    assert_eq!(
        ref_key(&hash, "d1").unwrap(),
        format!("ref/{hash}/d1").into_bytes()
    );
    assert!(
        ref_key(&hash, "d1")
            .unwrap()
            .starts_with(ref_prefix(&hash).as_bytes())
    );
    for id in ["", "a/b"] {
        assert!(path_key(id, "/").is_err());
        assert!(ref_key(&hash, id).is_err());
    }
}

// Publish client (#81 / B-33).

use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::replication::materialized::Retention;
use crate::replication::writer::{Persistence, PersistenceMetrics};
use crate::storage::sim::MemoryFactory;
use crate::storage::{ErrorContext, StorageError};

const NS: &str = "deployments";

fn down() -> StorageError {
    StorageError::Unavailable(ErrorContext {
        engine: "test",
        instance: "origin".into(),
        file: None,
        partition: None,
        detail: "injected".into(),
    })
}

/// Uploads and bulks count as steps from 1; `failing` steps fail from step `fail_at` on.
#[derive(Default)]
struct Faults {
    steps: AtomicUsize,
    fail_at: AtomicUsize,
    failing: AtomicUsize,
}

impl Faults {
    fn fail(&self) -> bool {
        let step = self.steps.fetch_add(1, Ordering::SeqCst) + 1;
        let failing = self.failing.load(Ordering::SeqCst);
        let fail = step >= self.fail_at.load(Ordering::SeqCst) && failing > 0;
        if fail {
            self.failing.store(failing - 1, Ordering::SeqCst);
        }
        fail
    }
}

#[derive(Default)]
struct Store {
    objects: Mutex<BTreeMap<Hash, Bytes>>,
    puts: AtomicUsize,
    /// How long each put takes.
    delay: Mutex<std::time::Duration>,
}

struct TestOrigin(Arc<Store>, Arc<Faults>);

#[async_trait]
impl Origin for TestOrigin {
    async fn put(&self, hash: &Hash, bytes: Bytes) -> StorageResult<()> {
        if self.1.fail() {
            return Err(down());
        }
        self.0.puts.fetch_add(1, Ordering::SeqCst);
        let delay = *self.0.delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        self.0.objects.lock().unwrap().insert(*hash, bytes);
        Ok(())
    }
    async fn get(&self, hash: &Hash) -> StorageResult<Option<Bytes>> {
        Ok(self.0.objects.lock().unwrap().get(hash).cloned())
    }
}

/// The real writer, checked after every commit: each path row's artifact is stored and has its deployment's ref key.
struct Checked(Arc<Writer>, Arc<Faults>, Arc<Store>);

#[async_trait]
impl Bulks for Checked {
    async fn commit(
        &self,
        dataset: &str,
        namespace: &str,
        changes: Changes,
        expected: Option<u64>,
    ) -> Result<u64, Error> {
        if self.1.fail() {
            return Err(Error::Unavailable("injected".into()));
        }
        let revision = Bulks::commit(&self.0, dataset, namespace, changes, expected).await?;
        let values = self.0.bootstrap(CDN, namespace).await.unwrap().values;
        for (key, value) in &values {
            let Some(rest) = key.strip_prefix(b"path/") else {
                continue;
            };
            let rest = std::str::from_utf8(rest).unwrap();
            let deployment = rest.split('/').next().unwrap();
            let sha256 = PathRow::decode(value).unwrap().sha256;
            assert!(values.contains_key(&ref_key(&sha256, deployment).unwrap()));
            assert!(self.2.objects.lock().unwrap().contains_key(&sha256));
        }
        Ok(revision)
    }
}

struct World {
    store: Arc<Store>,
    writer: Arc<Writer>,
    faults: Arc<Faults>,
}

impl World {
    async fn new() -> Self {
        let writer = Writer::open(
            || 1_700_000_000_000,
            Persistence {
                factory: Arc::new(MemoryFactory::default()),
                retention: Retention::default(),
                metrics: PersistenceMetrics::default(),
            },
        )
        .await
        .unwrap();
        World {
            store: Arc::default(),
            writer,
            faults: Arc::default(),
        }
    }

    fn publisher(&self) -> Publisher {
        Publisher {
            origin: Arc::new(TestOrigin(self.store.clone(), self.faults.clone())),
            bulks: Arc::new(Checked(
                self.writer.clone(),
                self.faults.clone(),
                self.store.clone(),
            )),
            bulk_max_bytes: CAP,
        }
    }

    /// Fails `count` steps, counted afresh, from step `at` on.
    fn fail(&self, at: usize, count: usize) {
        self.faults.steps.store(0, Ordering::SeqCst);
        self.faults.fail_at.store(at, Ordering::SeqCst);
        self.faults.failing.store(count, Ordering::SeqCst);
    }

    async fn state(&self) -> (BTreeMap<Vec<u8>, Vec<u8>>, BTreeSet<Hash>) {
        let values = self.writer.bootstrap(CDN, NS).await.unwrap().values;
        let objects = self.store.objects.lock().unwrap().keys().copied().collect();
        (values, objects)
    }
}

fn file(path: Option<&str>, body: &str) -> File {
    File {
        path: path.map(Into::into),
        content_type: "text/plain".into(),
        bytes: Bytes::from(body.to_owned()),
    }
}

/// Twelve assets over ten artifacts, and a Worker bundle that is also one of the assets.
fn site() -> Vec<File> {
    let mut files: Vec<File> = (0..12)
        .map(|i| file(Some(&format!("/f{i}.txt")), &format!("body {}", i % 10)))
        .collect();
    files.push(file(None, "body 3"));
    files
}

/// Small enough that the site needs several bulks.
const CAP: usize = 400;

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn publish_uploads_every_artifact_then_writes_refs_before_rows_in_bulks_under_the_cap() {
    let world = World::new().await;
    // Another tenant already stored one artifact: it is uploaded again anyway.
    let existing = Bytes::from_static(b"body 0");
    world
        .store
        .objects
        .lock()
        .unwrap()
        .insert(Hash::of(&existing), existing);
    let revision = world.publisher().publish(NS, "d1", &site()).await.unwrap();
    assert_eq!(world.store.puts.load(Ordering::SeqCst), 10);

    let view = world.writer.bootstrap(CDN, NS).await.unwrap();
    assert_eq!(view.sequence, revision);
    assert!(revision > 2, "the site took {revision} bulks");
    let count = |prefix: &[u8]| view.values.keys().filter(|k| k.starts_with(prefix)).count();
    assert_eq!((count(b"path/"), count(b"ref/")), (12, 10));
    let row = &view.values[&path_key("d1", "/f3.txt").unwrap()];
    assert_eq!(
        PathRow::decode(row),
        Ok(PathRow {
            sha256: Hash::of(b"body 3"),
            content_type: "text/plain".into(),
            size: 6,
        })
    );

    // Rerunning writes the same keys.
    world.publisher().publish(NS, "d1", &site()).await.unwrap();
    assert_eq!(world.state().await.0, view.values);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_publish_killed_after_any_step_returns_no_revision_and_a_rerun_reaches_the_same_state() {
    let clean = World::new().await;
    clean.publisher().publish(NS, "d1", &site()).await.unwrap();
    let expected = clean.state().await;
    let steps = clean.faults.steps.load(Ordering::SeqCst);
    assert!(steps > 12, "{steps} steps");

    for at in 1..=steps {
        let world = World::new().await;
        // Every attempt of step `at` fails, as if the client died there.
        world.fail(at, ATTEMPTS as usize);
        let killed = world.publisher().publish(NS, "d1", &site()).await;
        assert!(matches!(killed, Err(Error::Unavailable(_))), "step {at}");
        world.publisher().publish(NS, "d1", &site()).await.unwrap();
        assert_eq!(world.state().await, expected, "step {at}");
    }
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn release_deletes_rows_before_refs_retries_a_failed_bulk_and_keeps_shared_artifacts() {
    let world = World::new().await;
    let publisher = world.publisher();
    publisher.publish(NS, "d1", &site()).await.unwrap();
    let shared = [file(Some("/"), "body 0")];
    publisher.publish(NS, "d2", &shared).await.unwrap();

    let paths: Vec<String> = (0..12).map(|i| format!("/f{i}.txt")).collect();
    let artifacts: Vec<Hash> = (0..10)
        .map(|i| Hash::of(format!("body {i}").as_bytes()))
        .collect();
    // The second bulk fails once and is retried.
    world.fail(2, 1);
    let revision = publisher
        .release(NS, "d1", &paths, &artifacts)
        .await
        .unwrap();
    assert_eq!(world.faults.failing.load(Ordering::SeqCst), 0);
    assert!(
        publisher
            .release(NS, "d1", &paths, &artifacts)
            .await
            .unwrap()
            > revision
    );

    let keys: Vec<Vec<u8>> = world.state().await.0.into_keys().collect();
    let sha256 = Hash::of(b"body 0");
    assert_eq!(
        keys,
        [
            path_key("d2", "/").unwrap(),
            ref_key(&sha256, "d2").unwrap()
        ]
    );
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_publish_that_can_never_succeed_uploads_and_writes_nothing() {
    let world = World::new().await;
    let twice = [file(Some("/a"), "x"), file(Some("/a"), "y")];
    let big = [file(Some(&"p".repeat(CAP)), "x")];
    for files in [&twice[..], &big, &[]] {
        let result = world.publisher().publish(NS, "d1", files).await;
        assert!(matches!(result, Err(Error::Invalid(_))), "{result:?}");
    }
    let ambiguous = world.publisher().publish(NS, "a/b", &site()).await;
    assert!(matches!(ambiguous, Err(Error::Invalid(_))));
    for namespace in ["", "other", "a/b"] {
        let result = world.publisher().publish(namespace, "d1", &site()).await;
        assert!(matches!(result, Err(Error::Invalid(_))), "{result:?}");
    }
    assert_eq!(world.store.puts.load(Ordering::SeqCst), 0);
    assert_eq!(world.writer.bootstrap(CDN, NS).await.unwrap().sequence, 0);
}

#[cfg(not(madsim))]
#[tokio::test]
async fn the_write_api_client_posts_one_bulk_and_maps_rejections() {
    use axum::routing::post;
    // The first key picks the answer; every request goes to the one namespace the client accepts. An expectation
    // other than 7 conflicts at head 7.
    let answer = |headers: axum::http::HeaderMap, body: Bytes| async move {
        let bulk = crate::replication::pb::Bulk::decode(body).unwrap();
        if headers.get("if-match").is_some_and(|e| e != "7") {
            return (StatusCode::PRECONDITION_FAILED, "7".into());
        }
        match &bulk.changes[0].key[..] {
            b"big" => (StatusCode::PAYLOAD_TOO_LARGE, String::new()),
            b"busy" => (StatusCode::TOO_MANY_REQUESTS, String::new()),
            _ => (StatusCode::OK, bulk.changes.len().to_string()),
        }
    };
    let app = axum::Router::new().route("/v1/cdn/deployments", post(answer));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    tokio::spawn(crate::http::serve(listener, app, None, None));
    let api = WriteApi {
        addresses: vec![address],
        token: "t".into(),
        tls: None,
    };
    let changes: Changes = vec![(b"a".to_vec(), Some(Vec::new())), (b"b".to_vec(), None)];
    assert_eq!(api.commit(CDN, NS, changes.clone(), None).await, Ok(2));
    assert_eq!(api.commit(CDN, NS, changes.clone(), Some(7)).await, Ok(2));
    assert_eq!(
        api.commit(CDN, NS, changes.clone(), Some(6)).await,
        Err(Error::Conflict(7))
    );
    let first = |key: &[u8]| vec![(key.to_vec(), None)];
    let big = api.commit(CDN, NS, first(b"big"), None).await;
    assert!(matches!(big, Err(Error::Invalid(_))));
    let busy = api.commit(CDN, NS, first(b"busy"), None).await;
    assert!(matches!(busy, Err(Error::Unavailable(_))));
    // Refused before sending: a 404 from the stub would be Unavailable.
    for namespace in ["", "deployments/x", "x?y", ".."] {
        let result = api.commit(CDN, namespace, changes.clone(), None).await;
        assert!(matches!(result, Err(Error::Invalid(_))), "{result:?}");
    }
}

/// #96 / B-49: a manifest round-trips, checks each chunk, and names one artifact only; spans cut at the end.
#[test]
fn a_manifest_checks_chunks_and_spans_cut_at_the_end() {
    let bytes: Vec<u8> = (0..2 * CHUNK + 3).map(|i| i as u8).collect();
    let manifest = Manifest::of(&bytes);
    assert_eq!(manifest.chunks.len(), 3);
    let encoded = manifest.encode();
    assert_eq!(
        Manifest::decode(&manifest.sha256, &encoded),
        Ok(manifest.clone())
    );
    assert!(Manifest::decode(&Hash::of(b"other"), &encoded).is_err());
    assert!(Manifest::decode(&manifest.sha256, &encoded[..encoded.len() - 32]).is_err());
    assert_eq!(manifest.chunk(2), 2 * CHUNK..2 * CHUNK + 3);
    assert!(manifest.verify(2, &bytes[2 * CHUNK as usize..]));
    assert!(!manifest.verify(1, &bytes[2 * CHUNK as usize..]));
    assert_eq!(manifest.covering(&(CHUNK - 1..CHUNK + 1)), 0..2);
    let empty = Manifest::of(b"");
    assert_eq!(Manifest::decode(&empty.sha256, &empty.encode()), Ok(empty));

    assert_eq!(span(0, 0, 10).unwrap(), 0..10);
    assert_eq!(span(0, 0, 0).unwrap(), 0..0);
    assert_eq!(span(4, 0, 10).unwrap(), 4..10);
    assert_eq!(span(4, u64::MAX, 10).unwrap(), 4..10);
    assert_eq!(span(10, 1, 10).unwrap_err().code(), Code::OutOfRange);
}

/// #92 / B-44: garbage collection may have deleted an upload that took longer than [`RETAIN_WITHIN`] to retain, so it is
/// uploaded again, once its ref key protects it; the others are not.
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn a_slow_publish_uploads_what_it_retained_late_again() {
    let world = World::new().await;
    *world.store.delay.lock().unwrap() = RETAIN_WITHIN / 4;
    world.publisher().publish(NS, "d1", &site()).await.unwrap();
    // Ten artifacts, one upload after another: when the ref keys commit, the last three are under four uploads old.
    assert_eq!(world.store.puts.load(Ordering::SeqCst), 10 + 7);
}

/// An S3 client of a bucket that a test answers for itself.
#[cfg(not(madsim))] // the S3 adapter stays outside simulation
async fn stub() -> (tokio::net::TcpListener, S3) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let store = crate::s3::amazon_s3(&crate::s3::S3Config {
        endpoint: format!("http://{}", listener.local_addr().unwrap()),
        bucket: "bucket".into(),
        region: "us-east-1".into(),
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        max_attempts: 1,
        attempt_timeout_ms: 1000,
    })
    .unwrap();
    (listener, S3::new(store.clone(), Some(store)))
}

/// Answers one request with `reply` and returns its head.
#[cfg(not(madsim))]
async fn answer(listener: &tokio::net::TcpListener, reply: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (mut stream, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        request.push(stream.read_u8().await.unwrap());
    }
    let reply = format!("HTTP/1.1 {reply}\r\nConnection: close\r\n\r\n");
    stream.write_all(reply.as_bytes()).await.unwrap();
    String::from_utf8(request).unwrap()
}

/// #92 / B-44: the S3 adapter deletes the version it is given, of the object it is given: an artifact or its manifest.
#[cfg(not(madsim))]
#[tokio::test]
async fn s3_deletes_one_version_of_an_artifact_or_its_manifest() {
    let (listener, s3) = stub().await;
    let hash = Hash::of(b"artifact");
    for (object, path) in Object::of(hash).into_iter().zip([
        format!("/bucket/artifacts/{hash}"),
        format!("/bucket/artifacts/{hash}.chunks"),
    ]) {
        let (deleted, request) = tokio::join!(
            s3.delete_version(&object, "v1"),
            answer(&listener, "204 No Content")
        );
        deleted.unwrap();
        let target = request.strip_prefix("DELETE ").unwrap();
        let (requested, query) = target.split(' ').next().unwrap().split_once('?').unwrap();
        assert_eq!(requested, path);
        assert!(query.split('&').any(|part| part == "versionId=v1"));
    }
}

/// #92 / B-44: while versioning is suspended S3 names every upload's version `null` and replaces it with the next, so it
/// is no version a collector may delete.
#[cfg(not(madsim))]
#[tokio::test]
async fn an_upload_made_while_versioning_is_suspended_has_no_version() {
    let (listener, s3) = stub().await;
    let object = Object::Artifact(Hash::of(b"artifact"));
    for (id, want) in [("v1", Some("v1")), ("null", None)] {
        let reply = format!(
            "200 OK\r\nContent-Length: 8\r\nETag: \"tag\"\r\n\
             Last-Modified: Mon, 02 Nov 2026 10:00:00 GMT\r\nx-amz-version-id: {id}"
        );
        let (version, _) = tokio::join!(s3.head(&object), answer(&listener, &reply));
        assert_eq!(version.unwrap().unwrap().id.as_deref(), want);
    }
}

#[test]
fn hash_from_proto_and_hashes_of_reject_wrong_lengths() {
    let h1 = Hash::of(b"one");
    let h2 = Hash::of(b"two");
    assert_eq!(Hash::from_proto(&h1.0).unwrap(), h1);
    let err = Hash::from_proto(&[0u8; 31]).unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "hash must be 32 bytes");
    assert_eq!(
        hashes_of(&[h1.0.to_vec(), h2.0.to_vec()]).unwrap(),
        vec![h1, h2]
    );
    let err = hashes_of(&[h1.0.to_vec(), vec![1u8; 33]]).unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), "hash must be 32 bytes");
}
