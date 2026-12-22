use super::*;

fn api(writer: Arc<Writer>, policies: &[ratelimit::Policy]) -> Arc<Api> {
    let metrics = ratelimit::Metrics::new(&bedrock_lib::admin::Admin::new());
    Arc::new(Api {
        writer,
        limits: Arc::new(Limiter::new(&metrics, SERVICE, policies)),
    })
}

async fn memory_writer() -> Arc<Writer> {
    Writer::open(
        || 0,
        Persistence {
            factory: Arc::new(bedrock_lib::storage::sim::MemoryFactory::default()),
            retention: Default::default(),
            metrics: Default::default(),
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn customer_kv_writes_never_create_a_dev_api_database() {
    use bedrock_lib::storage::namespace::NamespaceFactory;
    let factory = Arc::new(bedrock_lib::storage::sim::MemoryFactory::default());
    let writer = Writer::open(
        || 0,
        Persistence {
            factory: factory.clone(),
            retention: Default::default(),
            metrics: Default::default(),
        },
    )
    .await
    .unwrap();
    for method in [Method::PUT, Method::DELETE] {
        let (status, _, _) = write(
            State(api(writer.clone(), &[])),
            Path(("kv".into(), "customer".into(), "key".into())),
            method,
            HeaderMap::new(),
            Bytes::from_static(b"value"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    assert!(factory.namespaces().await.unwrap().is_empty());
}

/// An exact key no write can match fails at startup.
#[test]
fn exact_rate_limit_keys_name_a_writable_scope() {
    let check = |key: &str| {
        validate_scopes(&[ratelimit::Policy {
            service: SERVICE.into(),
            key: key.into(),
            rate: 1,
            burst: 1,
        }])
    };
    for key in ["*", "cdn/deployments", "quicksilver/infrastructure"] {
        assert_eq!(check(key), Ok(()), "{key}");
    }
    for key in [
        "deployments",
        "cdn/bogus",
        "cdn/a/b",
        "kv/customer",
        "/x",
        "cdn/",
    ] {
        assert!(check(key).is_err(), "{key}");
    }
}

#[tokio::test]
async fn rejects_unusable_write_tokens() {
    let writer = memory_writer().await;
    let limits = api(writer.clone(), &[]).limits.clone();
    for token in ["", " ", "with space", "with\nnewline", "non-ascii-å"] {
        assert!(app(writer.clone(), token.into(), 1, limits.clone()).is_err());
    }
}

/// #102 / B-56: writes are limited per `{dataset}/{namespace}`, with a `Retry-After` that overload never carries.
#[tokio::test(start_paused = true)]
async fn writes_meet_the_rate_limit_contract_per_namespace() {
    let api = api(
        memory_writer().await,
        &ratelimit::contract::policies(SERVICE),
    );
    // Each scope is one of the datasets' fixed namespaces.
    ratelimit::contract::check(|scope| {
        let api = api.clone();
        let (dataset, namespace) = if scope == "a" {
            ("cdn", "deployments")
        } else {
            ("quicksilver", "infrastructure")
        };
        async move {
            let (status, headers, body) = write(
                State(api),
                Path((dataset.into(), namespace.into(), "key".into())),
                Method::PUT,
                HeaderMap::new(),
                Bytes::from_static(b"value"),
            )
            .await;
            if status == StatusCode::OK {
                return None;
            }
            assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
            let seconds = headers[header::RETRY_AFTER]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            Some(std::time::Duration::from_secs(seconds))
        }
    })
    .await;
}

/// #102 / B-56: only the serving leader charges a write, and only one that is otherwise admissible.
#[tokio::test]
async fn bad_scopes_and_a_writer_not_serving_spend_no_tokens() {
    let writer = memory_writer().await;
    let api = api(
        writer.clone(),
        &[ratelimit::Policy {
            service: SERVICE.into(),
            key: ratelimit::ANY.into(),
            rate: 1,
            burst: 1,
        }],
    );
    let put = |dataset: &'static str, namespace: &'static str| {
        let api = api.clone();
        async move {
            write(
                State(api),
                Path((dataset.into(), namespace.into(), "key".into())),
                Method::PUT,
                HeaderMap::new(),
                Bytes::from_static(b"value"),
            )
            .await
            .0
        }
    };
    for _ in 0..2 {
        assert_eq!(put("cdn", "bogus").await, StatusCode::BAD_REQUEST);
    }
    for _ in 0..2 {
        let (status, _, _) = bulk(
            State(api.clone()),
            Path(("cdn".into(), "deployments".into())),
            HeaderMap::new(),
            Bytes::new(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "an empty bulk is checked first"
        );
    }
    let mut bad = HeaderMap::new();
    bad.insert(header::IF_MATCH, "x".parse().unwrap());
    for _ in 0..2 {
        let (status, _, _) = write(
            State(api.clone()),
            Path(("cdn".into(), "deployments".into(), "key".into())),
            Method::PUT,
            bad.clone(),
            Bytes::from_static(b"value"),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "a bad header is checked first"
        );
    }
    writer.close().await.unwrap();
    for _ in 0..2 {
        assert_eq!(
            put("cdn", "deployments").await,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
    assert!(
        api.limits.check("cdn/deployments").is_ok(),
        "no token was spent"
    );
}

async fn ready(address: std::net::SocketAddr) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"GET /ready HTTP/1.1\r\nhost: api\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    // Simulated TCP sends only on flush.
    stream.flush().await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer.starts_with("HTTP/1.1 200")
}

/// #205: `/ready` turns 503 once another writer takes the store, but not when the writer only reopens a lost handle.
#[tokio::test]
async fn ready_follows_a_takeover_but_not_the_writers_own_reopen() {
    use bedrock_lib::storage::sim::{SimFactory, StoreAccess, StoreFault};
    use std::sync::atomic::{AtomicBool, Ordering};
    let failing = Arc::new(AtomicBool::new(false));
    let factory = {
        let failing = failing.clone();
        Arc::new(SimFactory::new(Arc::new(move |access| {
            (access == StoreAccess::Flush && failing.swap(false, Ordering::SeqCst))
                .then_some(StoreFault::Unavailable)
        })))
    };
    let open = || {
        Writer::open(
            || 0,
            Persistence {
                factory: factory.clone(),
                retention: Default::default(),
                metrics: Default::default(),
            },
        )
    };
    let put = |retry: &str| Write {
        dataset: "cdn".into(),
        namespace: "deployments".into(),
        key: b"key".to_vec(),
        operation: Operation::Set(b"value".to_vec()),
        idempotency_key: Some(retry.into()),
        expected: None,
    };
    let old = open().await.unwrap();
    let admin = Admin::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(admin.clone().serve(listener));
    tokio::spawn({
        let (admin, old) = (admin.clone(), old.clone());
        async move { follow_fence(&admin, &old).await }
    });
    let becomes = async |want: bool| {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while ready(address).await != want {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("/ready never became {want}"));
    };
    assert_eq!(old.commit(put("first")).await, Ok(1));
    becomes(true).await;

    failing.store(true, Ordering::SeqCst);
    assert!(old.commit(put("second")).await.is_err());
    assert_eq!(old.commit(put("second")).await, Ok(2));
    assert!(ready(address).await, "its own reopen is no takeover");

    let new = open().await.unwrap();
    assert_eq!(old.commit(put("late")).await, Err(CommitError::Fenced));
    becomes(false).await;
    assert!(new.serving() && !new.fenced());
}
