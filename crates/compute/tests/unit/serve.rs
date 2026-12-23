use bedrock_lib::kv::{Get, List, Write};

use super::*;

/// #223: a namespace's LISTs and writes are limited apart from each other and from other namespaces', a place is freed
/// when its holder drops it, and other operations take none.
#[test]
fn each_namespace_admits_its_own_lists_and_writes() {
    let admission = Admission {
        limits: KvLimits {
            write_queue: 0,
            ..Default::default()
        },
        ..Default::default()
    };
    let list = Operation::List(List::default());
    let write = Operation::Write(Write::default());
    let get = Operation::Get(Get::default());
    let take = |namespace, operation| admission.place(namespace, Some(operation));

    let lists = [take("a", &list), take("a", &list)].map(Result::unwrap);
    assert_eq!(take("a", &list).err(), Some(kv::LISTS_BUSY));
    let writes = [take("a", &write), take("a", &write)].map(Result::unwrap);
    assert_eq!(take("a", &write).err(), Some(kv::WRITES_BUSY));
    assert!(take("b", &list).unwrap().is_some());
    assert!(take("b", &write).unwrap().is_some());
    assert!(take("a", &get).unwrap().is_none());

    drop(lists);
    assert!(take("a", &list).unwrap().is_some());
    drop(writes);
    assert!(admission.taken.lock().unwrap().is_empty());
}

/// #223: a write may not wait as long as its caller does.
#[test]
fn a_wait_as_long_as_the_callers_is_refused() {
    let limits = |write_wait_ms| KvLimits {
        write_wait_ms,
        ..Default::default()
    };
    let timeout = event_timeout(Kind::Kv as i32).as_millis() as u64;
    assert!(KvLimits::default().validate().is_ok());
    assert!(limits(timeout - 1).validate().is_ok());
    assert!(limits(timeout).validate().is_err());
}

/// #223: a call's place is freed when its caller gives up while it waits, and when it fails.
#[cfg(not(madsim))]
#[tokio::test]
async fn a_cancelled_or_failed_call_frees_its_place() {
    use crate::actors::host::Placement;
    use crate::actors::volume::{Host, Slot};
    use crate::runtime::RustExecutor;
    use bedrock_lib::transport::Peers;
    use pb::actors_server::Actors as _;

    /// Namespace "hangs" never wakes, and every other fails to.
    struct Nowhere;
    #[async_trait::async_trait]
    impl Placement for Nowhere {
        async fn slots(&self, actor: &pb::Actor) -> Result<([Slot; 3], u64), Error> {
            if actor.namespace == "hangs" {
                std::future::pending::<()>().await;
            }
            Err(Error::Unsupported("no slots".into()))
        }
    }

    let admin = Admin::new();
    let rust = Arc::new(RustExecutor::new([]));
    let host = ActorHost::new(
        &admin,
        "cell",
        "dc",
        Host::start(Arc::new(Peers::new(&admin)), pb::Holder::default()),
        Arc::new(Nowhere),
        rust.clone(),
        rust,
    );
    let limits = KvLimits {
        write_queue: 1,
        ..Default::default()
    };
    let actors = Actors::new(host, pb::Holder::default()).with_kv_limits(limits, &admin);
    let write = |namespace: &str| {
        actors.invoke(Request::new(pb::InvokeRequest {
            actor: Some(pb::Actor {
                namespace: namespace.into(),
                id: "id".into(),
                kind: Kind::Kv as i32,
            }),
            payload: kv::Request {
                operation: Some(Operation::Write(Write::default())),
                ..Default::default()
            }
            .encode_to_vec(),
            ..Default::default()
        }))
    };
    let taken = || actors.admission.taken.lock().unwrap().len();

    let failed = write("fails").await.unwrap().into_inner();
    assert_eq!(failed.code, tonic::Code::Unimplemented as i32);
    assert_eq!(taken(), 0);

    let calls = || {
        let taken = actors.admission.taken.lock().unwrap();
        taken.values().map(|gate| gate.calls).sum::<usize>()
    };
    let (mut first, mut second) = (write("hangs"), write("hangs"));
    assert!(futures_util::poll!(&mut first).is_pending());
    assert!(futures_util::poll!(&mut second).is_pending());
    // A caller that gives up while queued leaves the queue.
    let mut queued = write("hangs");
    assert!(futures_util::poll!(&mut queued).is_pending());
    assert_eq!(calls(), 3);
    drop(queued);
    assert_eq!(calls(), 2);
    let mut queued = write("hangs");
    assert!(futures_util::poll!(&mut queued).is_pending());
    let refused = write("hangs").await.unwrap().into_inner();
    assert_eq!(refused.message, kv::WRITES_BUSY);
    drop(first);
    let mut third = write("hangs");
    assert!(futures_util::poll!(&mut third).is_pending());
    drop((second, queued, third));
    assert_eq!(taken(), 0);
}

/// #223: waiting writes take places in the order they came, and one whose wait ends leaves the queue.
#[tokio::test]
async fn writes_wait_in_order_and_not_past_their_time() {
    let admission = Admission {
        limits: KvLimits {
            writes: NonZeroUsize::MIN,
            write_queue: 2,
            ..Default::default()
        },
        ..Default::default()
    };
    let write = Operation::Write(Write::default());
    let take = || admission.place("n", Some(&write)).unwrap().unwrap();
    let later = bedrock_lib::monotonic_now() + Duration::from_secs(60);
    let (mut a, mut b, mut c) = (take(), take(), take());
    assert!(a.turn(later).await);
    {
        let mut second = std::pin::pin!(b.turn(later));
        let mut third = std::pin::pin!(c.turn(later));
        assert!(futures_util::poll!(&mut second).is_pending());
        assert!(futures_util::poll!(&mut third).is_pending());
        drop(a);
        assert!(futures_util::poll!(&mut third).is_pending());
        assert!(second.await);
    }
    let mut late = take();
    assert!(
        !late
            .turn(bedrock_lib::monotonic_now() + Duration::from_millis(1))
            .await
    );
    drop(late);
    drop(b);
    assert!(c.turn(later).await);
    drop(c);
    assert!(admission.taken.lock().unwrap().is_empty());
}
