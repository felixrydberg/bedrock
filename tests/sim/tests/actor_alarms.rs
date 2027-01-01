//! #117 / S-09: actual volume and Compute services, timers, storage commits and duplicate Wake transport.
//! Gateway routing is covered separately in actor_routing.rs. This contract runs in normal and madsim builds.
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bedrock_compute::actors::crypto::{ActorCrypto, ActorTenant, ActorTenantResolver};
use bedrock_compute::actors::host::{ActorHost, Placement};
use bedrock_compute::actors::serve::Actors;
use bedrock_compute::actors::storage::Storage;
use bedrock_compute::actors::volume::{Host, Slot};
use bedrock_compute::runtime::{Error, ExecutionSpec, Executor, Handler, Instance, RustExecutor};
use bedrock_lib::actors::Kind;
use bedrock_lib::admin::Admin;
use bedrock_lib::placement::{Directory, Owner, State};
#[cfg(not(madsim))]
use bedrock_lib::storage::memory::MemoryEngine;
use bedrock_lib::transport::{Peers, tls};
use bedrock_lib::volume as pb;
use bedrock_volume::alarms::{Scanner, Wake};
use bedrock_volume::serve::Service;
use bedrock_volume::store::Store;

struct StaticTenant;

#[async_trait]
impl ActorTenantResolver for StaticTenant {
    async fn resolve(
        &self,
        _actor: &pb::Actor,
    ) -> Result<ActorTenant, bedrock_lib::crypto::CryptoError> {
        Ok(ActorTenant {
            tenant_id: "t1".into(),
            region: "eu".into(),
        })
    }
}

async fn test_actor_crypto() -> Arc<ActorCrypto> {
    use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
    use bedrock_lib::crypto::directory::TenantKeyResolver;
    use bedrock_lib::crypto::records::{KeyVersionEntry, RecordState, TenantKeyRecord};
    use bedrock_lib::crypto::sim::SimKeyProvider;
    use bedrock_lib::crypto::{Dek, KekRef, KeyProvider, KeyVersion, RegionKeyProviders};

    let provider = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let providers = Arc::new(RegionKeyProviders::new().with_region("eu", provider.clone()));
    let kek_ref = KekRef::new("sim://eu/k1").unwrap();
    let wrapped = provider.wrap(&kek_ref, &Dek::generate()).await.unwrap();
    let record = TenantKeyRecord {
        tenant_id: "t1".into(),
        region: "eu".into(),
        active_version: KeyVersion::first().get(),
        state: RecordState::Active as i32,
        versions: vec![KeyVersionEntry {
            key_version: KeyVersion::first().get(),
            kek_ref: kek_ref.as_str().to_owned(),
            wrapped_dek: wrapped.into_bytes(),
            created_at_ms: bedrock_lib::wall_ms(),
        }],
        updated_at_ms: bedrock_lib::wall_ms(),
    };
    let records = Arc::new(Mutex::new(BTreeMap::from([(
        ("t1".to_owned(), "eu".to_owned()),
        record,
    )])));
    let cache = Arc::new(DekCache::new(DekCacheConfig::default()));
    let resolver = Arc::new(TenantKeyResolver::in_memory(cache, providers, records));
    Arc::new(ActorCrypto::new(resolver, Arc::new(StaticTenant)))
}

#[allow(clippy::disallowed_methods)]
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn actor(n: char) -> pb::Actor {
    pb::Actor {
        namespace: "ns".into(),
        id: format!("eu_{}a", n.to_string().repeat(25)),
        kind: Kind::Cron as i32,
    }
}

struct Fixed([Slot; 3]);
#[async_trait]
impl Placement for Fixed {
    async fn slots(&self, _: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
        Ok((self.0.clone(), 0))
    }
}

struct First;
#[async_trait]
impl bedrock_volume::cold::Placement for First {
    async fn first_here(&self, _: &pb::Actor) -> Result<bool, tonic::Status> {
        Ok(true)
    }
    async fn first_cell(&self, _: &pb::Actor) -> Result<String, tonic::Status> {
        Ok("cell".into())
    }
    async fn truncate_others(&self, _: &pb::Actor, _: u64) -> Result<bool, tonic::Status> {
        unreachable!()
    }
}

struct Direct(String);
#[async_trait]
impl Wake for Direct {
    async fn wake(&self, actor: pb::Actor, at_ms: u64) -> Result<(), tonic::Status> {
        let reply = pb::actors_client::ActorsClient::connect(format!("http://{}", self.0))
            .await
            .map_err(|e| tonic::Status::unavailable(e.to_string()))?
            .invoke(pb::InvokeRequest {
                actor: Some(actor),
                alarm_ms: Some(at_ms),
                ..Default::default()
            })
            .await?
            .into_inner();
        if reply.code == 0 {
            Ok(())
        } else {
            Err(tonic::Status::new(reply.code.into(), reply.message))
        }
    }
}

type Trace = Arc<Mutex<Vec<&'static str>>>;

struct Delayed {
    inner: Arc<dyn Executor>,
    started: tokio::sync::Notify,
    finish: tokio::sync::Notify,
    starts: AtomicUsize,
}

#[async_trait]
impl Executor for Delayed {
    async fn start(&self, spec: ExecutionSpec) -> Result<Box<dyn Instance>, Error> {
        self.starts.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        self.finish.notified().await;
        self.inner.start(spec).await
    }
}

struct Alarm {
    storage: Storage,
    trace: Trace,
    /// Every alarm time the holder dispatched, so a test can tell which Wake ran it.
    times: Arc<Mutex<Vec<u64>>>,
    panic: Arc<AtomicBool>,
    omit_clear_once: bool,
    retry_after: Option<tokio::time::Instant>,
}
#[async_trait]
impl Instance for Alarm {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        if request == b"omit-clear" {
            self.omit_clear_once = true;
            self.storage
                .commit_with_alarm(Vec::new(), Some(now_ms() + 100))
                .await?;
        } else if request == b"sql" {
            let at = now_ms() + 60_000;
            self.storage
                .sql_with_alarm(|_| Ok(()), Some(at))
                .await?
                .unwrap();
            assert_eq!(
                self.storage.alarm_ms(),
                Some(at),
                "alarm-only SQL commit was dropped"
            );
            assert!(
                self.storage
                    .sql_with_alarm(|tx| tx.execute_batch("not valid SQL"), None)
                    .await?
                    .is_err()
            );
            assert_eq!(
                self.storage.alarm_ms(),
                Some(at),
                "failed SQL cleared the alarm"
            );
            self.storage
                .sql_with_alarm(|_| Ok(()), None)
                .await?
                .unwrap();
            assert_eq!(self.storage.alarm_ms(), None);
        } else {
            let at = u64::from_be_bytes(request.try_into().unwrap());
            self.storage.commit_with_alarm(Vec::new(), Some(at)).await?;
        }
        Ok(Vec::new())
    }
    async fn alarm(&mut self, at: u64) -> Result<(), Error> {
        self.times.lock().unwrap().push(at);
        self.trace.lock().unwrap().push("attempt");
        if self.panic.swap(false, Ordering::SeqCst) {
            // madsim treats task panics as fatal seed failures; actor_routing kills a real Compute node instead.
            #[cfg(not(madsim))]
            panic!("crash before alarm commit");
            #[cfg(madsim)]
            return Err(Error::Handler("failure before alarm commit".into()));
        }
        if self.omit_clear_once {
            self.omit_clear_once = false;
            self.retry_after = Some(bedrock_lib::monotonic_now());
            return Ok(());
        }
        if let Some(previous) = self.retry_after.take() {
            assert!(
                previous.elapsed() >= Duration::from_millis(100),
                "uncommitted alarm hot-looped"
            );
        }
        self.storage
            .commit_with_alarm(
                vec![pb::Change {
                    key: b"fired".to_vec(),
                    value: Some(vec![1].into()),
                }],
                None,
            )
            .await?;
        self.trace.lock().unwrap().push("commit");
        Ok(())
    }
}

async fn volume(
    i: usize,
) -> (
    Slot,
    Arc<Store>,
    Directory,
    bedrock_volume::alarms::LeaseLive,
) {
    let name = format!("volume-{i}");
    #[cfg(not(madsim))]
    let engine = Arc::new(MemoryEngine::new("volume"));
    #[cfg(madsim)]
    let engine = Arc::new(bedrock_lib::storage::sim::SimEngine::new(
        &name,
        Arc::new(|_| None),
        None,
        false,
    ));
    let store = Arc::new(Store::new(engine));
    store.hold(0, 0, 0).unwrap();
    let service = Service::new(&Admin::new(), store.clone(), &name, "cell", "dc").unwrap();
    let directory = BTreeMap::from([(
        0,
        vec![Owner {
            node: name.clone(),
            state: State::Ready,
        }],
    )]);
    *service.directory.write().unwrap() = directory.clone();
    let leases = service.lease_live();
    #[cfg(not(madsim))]
    let address = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(pb::volume_server::VolumeServer::new(service))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        address
    };
    #[cfg(madsim)]
    let address = {
        let address = format!("10.9.0.1:{}", 7000 + i);
        let listen = address.parse().unwrap();
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(pb::volume_server::VolumeServer::new(service))
                .serve(listen)
                .await
                .unwrap();
        });
        address
    };
    let slot = Slot {
        cell: "cell".into(),
        address,
        identity: tls::Identity {
            service: "volume".into(),
            cell: "cell".into(),
            node_id: name,
            host: "127.0.0.1".into(),
        },
    };
    (slot, store, directory, leases)
}

/// Serves `service`; answers its address.
async fn serve(service: Actors) -> String {
    let service = pb::actors_server::ActorsServer::new(service);
    #[cfg(not(madsim))]
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        address
    }
    #[cfg(madsim)]
    {
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve("10.9.0.1:7100".parse().unwrap())
                .await
                .unwrap();
        });
        "10.9.0.1:7100".into()
    }
}

async fn scenario() -> Vec<&'static str> {
    let (a, store, directory, leases) = volume(0).await;
    let (b, _, _, _) = volume(1).await;
    let (c, _, _, _) = volume(2).await;
    let admin = Admin::new();
    let trace: Trace = Arc::default();
    let times: Arc<Mutex<Vec<u64>>> = Arc::default();
    let panic = Arc::new(AtomicBool::new(false));
    let handler: Handler = {
        let (trace, times, panic) = (trace.clone(), times.clone(), panic.clone());
        Arc::new(move |_, storage| {
            Box::new(Alarm {
                storage,
                trace: trace.clone(),
                times: times.clone(),
                panic: panic.clone(),
                omit_clear_once: false,
                retry_after: None,
            })
        })
    };
    let holder = pb::Holder {
        cell: "cell".into(),
        host: "compute".into(),
    };
    let volume = Host::start(Arc::new(Peers::new(&admin)), holder.clone());
    let placement = Arc::new(Fixed([a, b, c]));
    let executor = Arc::new(RustExecutor::new([(Kind::Cron, handler)]));
    let crypto = test_actor_crypto().await;
    let host = ActorHost::new(
        &admin,
        "cell",
        "dc",
        volume.clone(),
        placement.clone(),
        executor.clone(),
        Arc::new(RustExecutor::new([])),
        crypto.clone(),
    );
    let address = serve(Actors::new(host.clone(), holder)).await;
    let mut scanner = Scanner::new(
        store,
        Arc::new(First),
        Arc::new(Direct(address)),
        "volume-0",
        leases,
    );
    let sql = host.acquire(&actor('d')).await.unwrap();
    sql.invoke(b"sql".to_vec()).await.unwrap();

    let target = actor('c');
    let awake = host.acquire(&target).await.unwrap();
    let at = now_ms() + 12_500;
    awake.invoke(at.to_be_bytes().to_vec()).await.unwrap();
    awake.alarm(at).await.unwrap(); // Future Wake does not run early.
    awake.alarm(now_ms() - 1).await.unwrap(); // A due Wake that is not the committed alarm does not run.
    assert!(trace.lock().unwrap().is_empty());
    let sleep_deadline = bedrock_lib::monotonic_now() + Duration::from_secs(12);
    while host.awake().await != 0 && bedrock_lib::monotonic_now() < sleep_deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        host.awake().await,
        0,
        "pending future alarm kept actor in memory"
    );
    // #243: a call that names the sleeping actor as another kind is refused and leaves its alarm to fire.
    for kind in [Kind::Do, Kind::Workflow] {
        let wrong = pb::Actor {
            kind: kind as i32,
            ..target.clone()
        };
        match host.acquire(&wrong).await {
            Err(Error::Unsupported(detail)) => assert_eq!(detail, "no actor namespace ns"),
            Err(other) => panic!("{other}"),
            Ok(_) => panic!("a cron actor woke as another kind"),
        }
    }
    let until = bedrock_lib::monotonic_now()
        + Duration::from_millis(at.saturating_sub(now_ms()))
        + Duration::from_secs(3);
    while trace.lock().unwrap().len() < 2 && bedrock_lib::monotonic_now() < until {
        scanner.tick(&directory).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(*trace.lock().unwrap(), ["attempt", "commit"]);
    assert!(
        now_ms() <= at + 1_000,
        "sleeping alarm exceeded one second plus its local wake"
    );
    let awake = host.acquire(&target).await.unwrap();
    awake.alarm(at).await.unwrap();
    assert_eq!(
        trace.lock().unwrap().len(),
        2,
        "duplicate Wake reran cleared alarm"
    );
    let metrics = admin.render();
    let count = metrics
        .lines()
        .find(|line| line.starts_with("bedrock_compute_actor_alarm_lateness_seconds_count{"))
        .unwrap_or_else(|| panic!("missing alarm lateness metric: {metrics}"));
    assert!(
        count.contains("kind=\"cron\"") && count.ends_with(" 1"),
        "{count}"
    );
    assert!(
        !count.contains("namespace") && !count.contains(&target.id),
        "{count}"
    );

    // A second actor keeps host-level heartbeats alive across the first handler's failure.
    let keepalive = host.acquire(&actor('e')).await.unwrap();
    panic.store(true, Ordering::SeqCst);
    let at = now_ms() + 200;
    awake.invoke(at.to_be_bytes().to_vec()).await.unwrap();
    let until = bedrock_lib::monotonic_now() + Duration::from_secs(6);
    while trace.lock().unwrap().len() < 5 && bedrock_lib::monotonic_now() < until {
        scanner.tick(&directory).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        keepalive.serving(),
        "the host lease expired instead of releasing the failed actor"
    );
    assert_eq!(
        *trace.lock().unwrap(),
        ["attempt", "commit", "attempt", "attempt", "commit"]
    );
    // An Ok return without a commit is still pending, and the holder retries with backoff.
    host.acquire(&target)
        .await
        .unwrap()
        .invoke(b"omit-clear".to_vec())
        .await
        .unwrap();
    let until = bedrock_lib::monotonic_now() + Duration::from_secs(3);
    while trace.lock().unwrap().len() < 8 && bedrock_lib::monotonic_now() < until {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        &trace.lock().unwrap()[5..],
        ["attempt", "attempt", "commit"]
    );
    // Cancelling a routed Wake after its claim must still install the instance and its timer.
    let delayed = Arc::new(Delayed {
        inner: executor,
        started: tokio::sync::Notify::new(),
        finish: tokio::sync::Notify::new(),
        starts: AtomicUsize::new(0),
    });
    let waking_admin = Admin::new();
    let waking = ActorHost::new(
        &waking_admin,
        "cell",
        "dc",
        volume,
        placement,
        delayed.clone(),
        Arc::new(RustExecutor::new([])),
        crypto,
    );
    let cancelled = {
        let waking = waking.clone();
        tokio::spawn(async move { waking.acquire(&actor('f')).await })
    };
    delayed.started.notified().await;
    cancelled.abort();
    assert!(cancelled.await.is_err());
    delayed.finish.notify_one();
    let awake = waking.acquire(&actor('f')).await.unwrap();
    assert_eq!(
        delayed.starts.load(Ordering::SeqCst),
        1,
        "cancelled Wake abandoned the claimed instance"
    );
    awake
        .invoke((now_ms() + 100).to_be_bytes().to_vec())
        .await
        .unwrap();
    let until = bedrock_lib::monotonic_now() + Duration::from_secs(3);
    while trace.lock().unwrap().len() < 10 && bedrock_lib::monotonic_now() < until {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(&trace.lock().unwrap()[8..], ["attempt", "commit"]);

    // A committed alarm that is already due: a Wake naming another due time must not dispatch it. The holder timer may
    // dispatch the committed alarm meanwhile, so this checks the time that was dispatched, not the trace.
    let due = now_ms() - 1_000;
    let stale = host.acquire(&actor('g')).await.unwrap();
    stale.invoke(due.to_be_bytes().to_vec()).await.unwrap();
    stale.alarm(due + 1).await.unwrap();
    assert!(
        !times.lock().unwrap().contains(&(due + 1)),
        "a Wake with another due time dispatched the alarm"
    );
    trace.lock().unwrap().clone()
}

struct HungAlarm {
    storage: Storage,
    started: Arc<tokio::sync::Notify>,
    dropped: Arc<AtomicBool>,
    hang: bool,
}

impl Drop for HungAlarm {
    fn drop(&mut self) {
        if self.hang {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }
}

#[async_trait]
impl Instance for HungAlarm {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        if request == b"schedule" {
            self.storage
                .commit_with_alarm(Vec::new(), Some(now_ms()))
                .await?;
        } else if request.len() == 8 {
            self.storage
                .commit_with_alarm(
                    Vec::new(),
                    Some(u64::from_be_bytes(request.as_slice().try_into().unwrap())),
                )
                .await?;
        }
        Ok(request)
    }

    async fn alarm(&mut self, _: u64) -> Result<(), Error> {
        if self.hang {
            // Cancelling a real in-flight commit fences Storage while this handler keeps the input gate.
            tokio::select! {
                biased;
                _ = self.storage.commit(vec![pb::Change {
                    key: b"cancelled".to_vec(),
                    value: Some(vec![1].into()),
                }]) => panic!("a storage commit completed without yielding to its volume RPCs"),
                () = std::future::ready(()) => {}
            }
            self.started.notify_one();
            std::future::pending::<()>().await;
        }
        self.storage.commit_with_alarm(Vec::new(), None).await?;
        Ok(())
    }
}

async fn expired_acquire_scenario(external_wake: bool) {
    let (a, _, _, _) = volume(0).await;
    let (b, _, _, _) = volume(1).await;
    let (c, _, _, _) = volume(2).await;
    let admin = Admin::new();
    let started = Arc::new(tokio::sync::Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let starts = Arc::new(AtomicUsize::new(0));
    let handler: Handler = {
        let (started, dropped, starts) = (started.clone(), dropped.clone(), starts.clone());
        Arc::new(move |_, storage| {
            Box::new(HungAlarm {
                storage,
                started: started.clone(),
                dropped: dropped.clone(),
                hang: starts.fetch_add(1, Ordering::SeqCst) == 0,
            })
        })
    };
    let volume = Host::start(
        Arc::new(Peers::new(&admin)),
        pb::Holder {
            cell: "cell".into(),
            host: "compute".into(),
        },
    );
    let host = ActorHost::new(
        &admin,
        "cell",
        "dc",
        volume,
        Arc::new(Fixed([a, b, c])),
        Arc::new(RustExecutor::new([(Kind::Cron, handler)])),
        Arc::new(RustExecutor::new([])),
        test_actor_crypto().await,
    );
    let target = actor('h');
    let awake = host.acquire(&target).await.unwrap();
    let _watch = awake.pause_watcher().await;
    let mut external = None;
    if external_wake {
        let at = now_ms();
        let schedule = awake.invoke(at.to_be_bytes().to_vec());
        tokio::pin!(schedule);
        // Queue the Wake at the input gate during the commit, ahead of the holder timer.
        tokio::select! {
            biased;
            result = &mut schedule => panic!("schedule did not yield to its volume RPCs: {result:?}"),
            () = std::future::ready(()) => {}
        }
        let mut alarm = Box::pin(awake.alarm(at));
        tokio::select! {
            biased;
            result = &mut alarm => panic!("Wake bypassed the request input gate: {result:?}"),
            () = std::future::ready(()) => {}
        }
        schedule.await.unwrap();
        external = Some(alarm);
    } else {
        awake.invoke(b"schedule".to_vec()).await.unwrap();
    }
    let acquire = async {
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .expect("the alarm handler did not start");
        assert!(
            !awake.serving(),
            "the cancelled commit did not fence storage"
        );
        // The watcher remains blocked before the wake lock for this entire Acquire.
        let recovered = tokio::time::timeout(Duration::from_secs(3), host.acquire(&target))
            .await
            .expect("expired Acquire waited forever for the hung alarm's input gate")
            .unwrap();
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(starts.load(Ordering::SeqCst), 2);
        assert_eq!(
            recovered.invoke(b"recovered".to_vec()).await.unwrap(),
            b"recovered"
        );
    };
    if let Some(alarm) = external {
        let (result, ()) = tokio::join!(alarm, acquire);
        assert!(matches!(result, Err(Error::Volume(_))));
    } else {
        acquire.await;
    }
}

#[cfg(not(madsim))]
#[tokio::test]
async fn expired_acquire_cancels_a_hung_holder_alarm() {
    expired_acquire_scenario(false).await;
}

#[cfg(madsim)]
#[madsim::test]
async fn expired_acquire_cancels_a_hung_holder_alarm() {
    madsim::runtime::Handle::current()
        .create_node()
        .ip("10.9.0.1".parse().unwrap())
        .build()
        .spawn(expired_acquire_scenario(false))
        .await
        .unwrap();
}

#[cfg(not(madsim))]
#[tokio::test]
async fn expired_acquire_cancels_a_hung_wake_alarm() {
    expired_acquire_scenario(true).await;
}

#[cfg(madsim)]
#[madsim::test]
async fn expired_acquire_cancels_a_hung_wake_alarm() {
    madsim::runtime::Handle::current()
        .create_node()
        .ip("10.9.0.1".parse().unwrap())
        .build()
        .spawn(expired_acquire_scenario(true))
        .await
        .unwrap();
}

/// Its alarm runs longer than a Wake waits.
struct SlowAlarm {
    storage: Storage,
    started: Arc<tokio::sync::Notify>,
    /// Alarm runs started and committed.
    runs: Arc<(AtomicUsize, AtomicUsize)>,
}

#[async_trait]
impl Instance for SlowAlarm {
    async fn invoke(&mut self, request: Vec<u8>) -> Result<Vec<u8>, Error> {
        // Holds the input gate, so a Wake sent meanwhile is queued there before the holder's own timer.
        tokio::time::sleep(Duration::from_millis(500)).await;
        let at = u64::from_be_bytes(request.try_into().unwrap());
        self.storage.commit_with_alarm(Vec::new(), Some(at)).await?;
        Ok(Vec::new())
    }

    async fn alarm(&mut self, _: u64) -> Result<(), Error> {
        self.runs.0.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        tokio::time::sleep(Duration::from_secs(1)).await;
        self.storage.commit_with_alarm(Vec::new(), None).await?;
        self.runs.1.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// #121 / S-13: a Wake waits 5 s, less than a cron run may take. Giving up on it leaves its run going.
async fn abandoned_wake_scenario() {
    let (a, _, _, _) = volume(0).await;
    let (b, _, _, _) = volume(1).await;
    let (c, _, _, _) = volume(2).await;
    let admin = Admin::new();
    let started = Arc::new(tokio::sync::Notify::new());
    let runs = Arc::<(AtomicUsize, AtomicUsize)>::default();
    let handler: Handler = {
        let (started, runs) = (started.clone(), runs.clone());
        Arc::new(move |_, storage| {
            Box::new(SlowAlarm {
                storage,
                started: started.clone(),
                runs: runs.clone(),
            })
        })
    };
    let holder = pb::Holder {
        cell: "cell".into(),
        host: "compute".into(),
    };
    let host = ActorHost::new(
        &admin,
        "cell",
        "dc",
        Host::start(Arc::new(Peers::new(&admin)), holder.clone()),
        Arc::new(Fixed([a, b, c])),
        Arc::new(RustExecutor::new([(Kind::Cron, handler)])),
        Arc::new(RustExecutor::new([])),
        test_actor_crypto().await,
    );
    let gateway = Direct(serve(Actors::new(host.clone(), holder)).await);
    let target = actor('i');
    let awake = host.acquire(&target).await.unwrap();
    let at = now_ms();
    let wake = {
        let target = target.clone();
        tokio::spawn(async move { gateway.wake(target, at).await })
    };
    awake.invoke(at.to_be_bytes().to_vec()).await.unwrap();
    started.notified().await;
    wake.abort();
    tokio::time::sleep(Duration::from_secs(4)).await;
    let count = |n: &AtomicUsize| n.load(Ordering::SeqCst);
    assert_eq!((count(&runs.0), count(&runs.1)), (1, 1));
}

#[cfg(not(madsim))]
#[tokio::test]
async fn an_abandoned_wake_leaves_its_run_going() {
    abandoned_wake_scenario().await;
}

#[cfg(madsim)]
#[madsim::test]
async fn an_abandoned_wake_leaves_its_run_going() {
    madsim::runtime::Handle::current()
        .create_node()
        .ip("10.9.0.1".parse().unwrap())
        .build()
        .spawn(abandoned_wake_scenario())
        .await
        .unwrap();
}

#[cfg(not(madsim))]
#[tokio::test]
async fn alarms_sleep_wake_clear_and_retry_after_handler_failure() {
    scenario().await;
}

#[cfg(madsim)]
#[test]
#[allow(clippy::disallowed_methods)]
fn alarms_sleep_wake_clear_and_retry_after_handler_failure_and_replay() {
    let run = |seed| {
        std::thread::spawn(move || {
            let mut runtime =
                madsim::runtime::Runtime::with_seed_and_config(seed, madsim::Config::default());
            runtime.set_time_limit(Duration::from_secs(60));
            runtime.block_on(async {
                madsim::runtime::Handle::current()
                    .create_node()
                    .ip("10.9.0.1".parse().unwrap())
                    .build()
                    .spawn(scenario())
                    .await
                    .unwrap()
            })
        })
        .join()
        .unwrap_or_else(|failure| {
            eprintln!("Replay: BEDROCK_ACTOR_ALARMS_SEED={seed} RUSTFLAGS=\"--cfg madsim\" cargo test -p bedrock-sim --test actor_alarms -- --nocapture");
            std::panic::resume_unwind(failure)
        })
    };
    let seeds = std::env::var("BEDROCK_ACTOR_ALARMS_SEED")
        .map(|value| vec![value.parse::<u64>().unwrap()])
        .unwrap_or_else(|_| vec![1, 2, 3]);
    for seed in seeds {
        let trace = run(seed);
        assert_eq!(trace, run(seed), "seed {seed} changed alarm trace");
        println!("actor alarms seed {seed}: {trace:?}");
    }
}

/// #122 / S-14: a workflow under a real workerd, on real volume services.
#[cfg(all(unix, not(madsim)))]
mod workflow {
    use bedrock_compute::sandbox::workerd::Workerd;
    use bedrock_compute::sandbox::{SandboxExecutor, Services, WorkerdConfig};
    use bedrock_lib::actors::ActorNamespace;
    use bedrock_lib::cdn::Hash;
    use bedrock_lib::deploy::Deployment;
    use bedrock_lib::workflow::{RPC, Reply, Request};
    use prost::Message;
    use prost::bytes::Bytes;

    use super::*;

    const BUNDLE: &str = r#"
import { WorkflowEntrypoint } from "cloudflare:workers";
export class Sleeper extends WorkflowEntrypoint {
  async run(event, step) {
    const token = await step.do("token", async () => {
      await new Promise((done) => setTimeout(done, 3000));
      return crypto.randomUUID();
    });
    await step.sleep("nap", event.payload);
    return { token, woke: Date.now() };
  }
}
"#;

    struct Platform;

    #[async_trait]
    impl Services for Platform {
        async fn namespace(&self, _: &str) -> Result<ActorNamespace, Error> {
            Ok(ActorNamespace {
                format_version: 1,
                worker: "w".into(),
                class: "Sleeper".into(),
                kind: Kind::Workflow as i32,
                owner: "tenant".into(),
                region: "eu".into(),
            })
        }
        async fn active(&self, _: &str, _: u64) -> Result<(String, u64), Error> {
            Ok(("d".into(), 0))
        }
        async fn deployment(&self, _: &str, _: &str, _: u64) -> Result<(Deployment, u64), Error> {
            Ok((
                Deployment {
                    bundle: Hash::of(BUNDLE.as_bytes()).0.to_vec(),
                    owner: "tenant".into(),
                    ..Default::default()
                },
                0,
            ))
        }
        async fn bundle(&self, _: &Hash) -> Result<Bytes, Error> {
            Ok(Bytes::from_static(BUNDLE.as_bytes()))
        }
        async fn call(&self, _: pb::InvokeRequest) -> Result<Vec<u8>, Error> {
            unreachable!()
        }
    }

    fn compute(
        binary: std::path::PathBuf,
        name: &str,
        slots: [Slot; 3],
        crypto: Arc<ActorCrypto>,
    ) -> (ActorHost, pb::Holder, std::path::PathBuf) {
        let admin = Admin::new();
        let holder = pb::Holder {
            cell: "cell".into(),
            host: name.into(),
        };
        let dir = std::env::temp_dir().join(format!("{name}-{}", std::process::id()));
        let sandbox = Workerd::new(WorkerdConfig {
            binary,
            dir: dir.clone(),
            compatibility_date: "2025-09-01".into(),
        });
        let host = ActorHost::new(
            &admin,
            "cell",
            "dc",
            Host::start(Arc::new(Peers::new(&admin)), holder.clone()),
            Arc::new(Fixed(slots)),
            Arc::new(RustExecutor::new([])),
            Arc::new(SandboxExecutor::new(
                Arc::new(sandbox),
                Arc::new(Platform),
                {
                    let client = Arc::new(bedrock_lib::client::Client::new(
                        &admin,
                        Arc::new(Peers::new(&admin)),
                        Vec::new(),
                        String::new(),
                    ));
                    let provider = Arc::new(
                        bedrock_lib::crypto::sim::SimKeyProvider::new("sim").with_region("eu"),
                    );
                    let providers = Arc::new(
                        bedrock_lib::crypto::RegionKeyProviders::new().with_region("eu", provider),
                    );
                    let cache = Arc::new(bedrock_lib::crypto::cache::DekCache::new(
                        bedrock_lib::crypto::cache::DekCacheConfig::default(),
                    ));
                    Arc::new(bedrock_lib::crypto::secrets::WorkerSecretResolver::new(
                        client, cache, providers, "eu",
                    ))
                },
            )),
            crypto,
        );
        (host, holder, dir)
    }

    async fn call(host: &ActorHost, call: &Request) -> Reply {
        let actor = pb::Actor {
            kind: Kind::Workflow as i32,
            ..actor('w')
        };
        let awake = host.acquire(&actor).await.unwrap();
        let request = pb::InvokeRequest {
            actor: Some(actor),
            payload: serde_json::to_vec(call).unwrap(),
            owner: "tenant".into(),
            rpc: RPC.into(),
            ..Default::default()
        };
        let reply = awake.request(request).await.unwrap();
        let reply = pb::HttpResponse::decode(reply.as_slice()).unwrap();
        serde_json::from_slice(&reply.body).unwrap()
    }

    /// The status and output.
    async fn status(host: &ActorHost) -> (String, String) {
        match call(host, &Request::Status).await {
            Reply::Status { status, output, .. } => (status, output.unwrap_or_default()),
            other => panic!("{other:?}"),
        }
    }

    /// `name`'s value in an encoded status.
    fn field<'a>(status: &'a str, name: &str) -> &'a str {
        let from = status.split_once(&format!("[\"{name}\",")).unwrap().1;
        from.split_once(']').unwrap().0
    }

    // A real workerd needs the real file system.
    #[allow(clippy::disallowed_methods)]
    #[test]
    fn a_sleeping_workflow_wakes_on_time_after_its_host_died() {
        let named = std::env::var_os("BEDROCK_WORKERD").map(std::path::PathBuf::from);
        let Some(binary) = named.or_else(|| {
            std::env::split_paths(&std::env::var_os("PATH")?)
                .map(|dir| dir.join("workerd"))
                .find(|path| path.is_file())
        }) else {
            eprintln!("skipped: no workerd binary (set BEDROCK_WORKERD)");
            return;
        };
        let runtime = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
        };
        let (volumes, first) = (runtime(), runtime());
        let ((a, store, directory, leases), b, c) =
            volumes.block_on(async { (volume(0).await, volume(1).await.0, volume(2).await.0) });
        let crypto = volumes.block_on(test_actor_crypto());
        let slots = [a, b, c];
        let nap = 9_000;
        let (dead, slept) = first.block_on(async {
            let (host, _, dir) = compute(binary.clone(), "bwfa", slots.clone(), crypto.clone());
            let create = Request::Create {
                id: "one".into(),
                params: nap.to_string(),
                success_retention_ms: None,
                error_retention_ms: None,
            };
            assert_eq!(call(&host, &create).await, Reply::Done);
            let until = bedrock_lib::monotonic_now() + Duration::from_secs(8);
            let mut running = 0;
            loop {
                let asked = bedrock_lib::monotonic_now();
                match status(&host).await.0.as_str() {
                    "waiting" => {
                        assert!(running > 0, "no status met the running step");
                        return (dir, now_ms());
                    }
                    // Beside the running step, not behind it.
                    "running" => {
                        assert!(asked.elapsed() < Duration::from_secs(1));
                        running += 1;
                    }
                    _ => {}
                }
                assert!(bedrock_lib::monotonic_now() < until, "it never slept");
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        // Its heartbeats end with it, and it releases nothing.
        first.shutdown_background();
        volumes.block_on(async {
            let (host, holder, dir) = compute(binary, "bwfb", slots, crypto);
            // #243: the slots know the sleeping instance as a workflow.
            let wrong = pb::Actor {
                kind: Kind::Do as i32,
                ..actor('w')
            };
            match host.acquire(&wrong).await {
                Err(Error::Unsupported(detail)) => assert_eq!(detail, "no actor namespace ns"),
                Err(other) => panic!("{other}"),
                Ok(_) => panic!("a workflow woke as a Durable Object"),
            }
            let address = serve(Actors::new(host.clone(), holder)).await;
            let mut scanner = Scanner::new(
                store,
                Arc::new(First),
                Arc::new(Direct(address)),
                "volume-0",
                leases,
            );
            // Nothing but the alarm wakes it.
            while host.awake().await == 0 {
                assert!(now_ms() < slept + nap + 5_000, "it never woke");
                scanner.tick(&directory).await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let status = loop {
                let (status, output) = status(&host).await;
                if status == "complete" {
                    break output;
                }
                assert!(now_ms() < slept + nap + 5_000, "it never ended: {status}");
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            let woke: u64 = field(&status, "woke").parse().unwrap();
            // The sleep began at most a status poll and its wake before `slept`.
            assert!(
                (slept + nap - 2_000..slept + nap + 2_000).contains(&woke),
                "slept from {slept} for {nap} ms and woke at {woke}"
            );
            drop(host);
            for dir in [dead, dir] {
                let _ = std::fs::remove_dir_all(dir);
            }
        });
    }
}
