use super::*;
use tokio::time::sleep;
#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn cached_values_expire_and_never_answer_a_newer_minimum_revision() {
    let cache = ValueCache::new(&Admin::new(), 1 << 20);
    cache.fill_at("a", b"k", b"v", 0, 5, bedrock_lib::monotonic_now());
    assert_eq!(cache.get("a", b"k", 5), Some((Bytes::from_static(b"v"), 5)));
    assert_eq!(cache.get("a", b"k", 6), None);
    assert_eq!(cache.get("b", b"k", 0), None, "namespaces are separate");
    cache.fill_at("a", b"k", b"older", 0, 4, bedrock_lib::monotonic_now());
    assert_eq!(cache.get("a", b"k", 0), Some((Bytes::from_static(b"v"), 5)));

    sleep(Duration::from_secs(CACHE_TTL_SECONDS.into())).await;
    assert_eq!(cache.get("a", b"k", 0), None);
    assert_eq!(cache.inner.lock().unwrap().total, 0);
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn delayed_fills_keep_the_source_fetch_deadline_and_value_expiration() {
    let cache = ValueCache::new(&Admin::new(), 1 << 20);
    let started = bedrock_lib::monotonic_now();
    sleep(Duration::from_secs(59)).await;
    cache.fill_at("a", b"late", b"v", 0, 1, started);
    assert!(cache.get("a", b"late", 0).is_some());
    sleep(Duration::from_secs(1)).await;
    assert!(cache.get("a", b"late", 0).is_none());
    cache.fill_at("a", b"too-late", b"v", 0, 1, started);
    assert!(cache.get("a", b"too-late", 0).is_none());

    sleep(Duration::from_millis(250)).await;
    let expiration = bedrock_lib::wall_ms() / 1000 + 2;
    let remaining = expiration * 1000 - bedrock_lib::wall_ms();
    cache.fill_at(
        "a",
        b"expiring",
        b"expires sooner",
        expiration,
        2,
        bedrock_lib::monotonic_now(),
    );
    assert!(cache.get("a", b"expiring", 0).is_some());
    sleep(Duration::from_millis(remaining)).await;
    assert!(cache.get("a", b"expiring", 0).is_none());
}

#[cfg_attr(not(madsim), tokio::test(start_paused = true))]
#[cfg_attr(madsim, tokio::test)]
async fn expired_values_free_their_namespace_share() {
    let budget = 8 * 1024;
    let cache = ValueCache::new(&Admin::new(), budget);
    for n in 0..100u32 {
        cache.fill_at(
            "hot",
            &n.to_be_bytes(),
            &[0; 100],
            0,
            1,
            bedrock_lib::monotonic_now(),
        );
    }
    sleep(Duration::from_secs(CACHE_TTL_SECONDS.into())).await;
    cache.fill_at("hot", b"new", &[0; 100], 0, 2, bedrock_lib::monotonic_now());
    assert!(cache.get("hot", b"new", 0).is_some());
}

#[test]
fn one_namespace_cannot_take_over_the_value_cache() {
    let budget = 8 * 1024;
    let cache = ValueCache::new(&Admin::new(), budget);
    cache.fill_at("quiet", b"k", &[0; 100], 0, 1, bedrock_lib::monotonic_now());
    for n in 0..100u32 {
        cache.fill_at(
            "hot",
            &n.to_be_bytes(),
            &[0; 100],
            0,
            1,
            bedrock_lib::monotonic_now(),
        );
    }
    let state = cache.inner.lock().unwrap();
    assert!(state.by_namespace["hot"] <= budget / SHARE);
    assert!(state.total <= budget);
    drop(state);
    assert!(
        cache.get("quiet", b"k", 0).is_some(),
        "the hot namespace evicted nothing"
    );
}

fn read(cache: &ValueCache, namespace: &str, key: &[u8]) -> bool {
    if cache.get(namespace, key, 0).is_some() {
        return true;
    }
    cache.fill_at(
        namespace,
        key,
        &[0; 100],
        0,
        1,
        bedrock_lib::monotonic_now(),
    );
    false
}

#[test]
fn the_value_cache_stays_within_its_budget() {
    let budget = 64 * 1024;
    let cache = ValueCache::new(&Admin::new(), budget);
    for namespace in 0..64u32 {
        for key in 0..8u32 {
            read(&cache, &namespace.to_string(), &key.to_be_bytes());
        }
    }
    let state = cache.inner.lock().unwrap();
    assert!(state.total <= budget);
    assert_eq!(state.total, state.by_namespace.values().sum::<u64>());
}

#[test]
fn one_off_reads_cannot_displace_values_read_again() {
    let cache = ValueCache::new(&Admin::new(), 64 * 1024);
    let hot: Vec<_> = (0..40u32).map(|n| (n % 8, n.to_be_bytes())).collect();
    for (namespace, key) in &hot {
        read(&cache, &namespace.to_string(), key);
        read(&cache, &namespace.to_string(), key);
    }
    let rejected = |reason| cache.rejected.get_or_create(&Reason { reason }).get();
    for n in 0..10_000u32 {
        read(&cache, &(n % 8).to_string(), &(1_000 + n).to_be_bytes());
    }
    assert!(rejected("frequency") + rejected("share") > 0);
    for (namespace, key) in &hot {
        assert!(
            cache.get(&namespace.to_string(), key, 0).is_some(),
            "the scan evicted a hot value"
        );
    }

    // A value read more often than the coldest resident one displaces it: WARM → HOT.
    let admitted = cache.admitted.get();
    let key = 50_000u32.to_be_bytes();
    for _ in 0..3 {
        read(&cache, "0", &key);
    }
    assert_eq!(cache.admitted.get(), admitted + 1);
    assert!(cache.get("0", &key, 0).is_some());
}

#[test]
fn a_namespace_at_its_share_replaces_its_own_colder_values() {
    let budget = 8 * 1024;
    let cache = ValueCache::new(&Admin::new(), budget);
    for n in 0..100u32 {
        read(&cache, "hot", &n.to_be_bytes());
    }
    let key = 1_000u32.to_be_bytes();
    read(&cache, "hot", &key);
    read(&cache, "hot", &key);
    assert!(cache.get("hot", &key, 0).is_some());
    assert!(
        cache
            .evicted
            .get_or_create(&Reason { reason: "share" })
            .get()
            > 0
    );
    assert!(cache.inner.lock().unwrap().by_namespace["hot"] <= budget / SHARE);
}

#[test]
fn a_newer_revision_replaces_a_cached_key_only_when_it_fits_its_namespace_share() {
    let cache = ValueCache::new(&Admin::new(), 8 * 128);
    read(&cache, "a", b"k");
    cache.fill_at("a", b"k", &[0; 127], 0, 2, bedrock_lib::monotonic_now());
    assert_eq!(
        cache.get("a", b"k", 1),
        Some((Bytes::from(vec![0; 100]), 1))
    );
    assert_eq!(cache.get("a", b"k", 2), None);
    {
        let state = cache.inner.lock().unwrap();
        assert_eq!(state.total, 102);
        assert_eq!(state.by_namespace["a"], 102);
    }
    assert_eq!(cache.bytes.get(), 102);
    assert_eq!(cache.admitted.get(), 1);
    assert_eq!(
        cache
            .rejected
            .get_or_create(&Reason { reason: "share" })
            .get(),
        1
    );

    cache.fill_at("a", b"k", &[0; 126], 0, 2, bedrock_lib::monotonic_now());
    assert_eq!(
        cache.get("a", b"k", 2),
        Some((Bytes::from(vec![0; 126]), 2))
    );
    assert_eq!(cache.inner.lock().unwrap().total, 128);
}

/// The B-39 cache (#57): LRU under the budget, refusing fills once a namespace reaches its share.
struct Lru {
    entries: lru::LruCache<Id, u64>,
    total: u64,
    by_namespace: BTreeMap<String, u64>,
}

impl Lru {
    fn read(&mut self, budget: u64, id: Id) -> bool {
        if self.entries.get(&id).is_some() {
            return true;
        }
        let size = (id.0.len() + id.1.len() + 100) as u64;
        let used = self.by_namespace.entry(id.0.clone()).or_default();
        if *used + size > budget / SHARE {
            return false;
        }
        *used += size;
        self.total += size;
        self.entries.put(id, size);
        while self.total > budget {
            let (id, size) = self.entries.pop_lru().unwrap();
            self.total -= size;
            *self.by_namespace.get_mut(&id.0).unwrap() -= size;
        }
        false
    }
}

/// Acceptance benchmark: 12 namespaces, each with a skewed set of 1,000 popular keys (70% of reads) and one-off keys
/// (30%, a scan), against a budget smaller than the popular set. Seeded, so both caches see the same 200,000 reads.
#[test]
fn hit_rate_beats_the_b39_cache_on_a_skewed_workload_with_scans() {
    let budget = 256 * 1024;
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut next = move || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let reads: Vec<Id> = (0..200_000u32)
        .map(|n| {
            let namespace = (next() % 12).to_string();
            let key = if next() % 10 < 7 {
                let u = (next() % 1_000_000) as f64 / 1_000_000.0;
                (u * u * u * 1_000.0) as u32
            } else {
                1_000 + n
            };
            (namespace, key.to_be_bytes().to_vec())
        })
        .collect();

    let cache = ValueCache::new(&Admin::new(), budget);
    let mut old = Lru {
        entries: lru::LruCache::unbounded(),
        total: 0,
        by_namespace: BTreeMap::new(),
    };
    let (mut hits, mut old_hits) = (0, 0);
    for id in reads.iter().cloned() {
        hits += u32::from(read(&cache, &id.0, &id.1));
        old_hits += u32::from(old.read(budget, id));
    }
    let rate = |hits: u32| f64::from(hits) / reads.len() as f64;
    eprintln!(
        "hit rate: B-38 {:.3}, B-39 {:.3}",
        rate(hits),
        rate(old_hits)
    );
    assert!(rate(hits) > rate(old_hits) + 0.05);
    assert!(cache.inner.lock().unwrap().total <= budget);
}

#[test]
fn share_and_pressure_victims_commit_only_after_admission() {
    for (resident, rejection) in [
        (false, None),
        (false, Some("frequency")),
        (true, None),
        (true, Some("share")),
        (true, Some("frequency")),
    ] {
        let reject = rejection.is_some();
        let cache = ValueCache::new(&Admin::new(), 800);
        for key in [b"0", b"1"] {
            let value = vec![0; if resident { 28 } else { 38 }];
            cache.fill_at("a", key, &value, 0, 1, bedrock_lib::monotonic_now());
        }
        if resident {
            cache.fill_at("a", b"2", &[0; 18], 0, 1, bedrock_lib::monotonic_now());
        }
        for namespace in ["b", "c", "d", "e", "f", "g", "h", "i"] {
            cache.fill_at(
                namespace,
                b"0",
                &[0; 88],
                0,
                1,
                bedrock_lib::monotonic_now(),
            );
            if rejection == Some("frequency") && namespace == "b" {
                assert!(cache.get(namespace, b"0", 0).is_some());
            }
        }
        if rejection == Some("share") {
            assert!(cache.get("a", b"1", 0).is_some());
        }
        // The 100-byte fill needs both namespace victims and a 90-byte global victim, even when replacing a resident.
        assert_eq!(cache.inner.lock().unwrap().total, 800);
        let previous = resident.then(|| (Bytes::from(vec![0; 18]), 1));
        assert_eq!(cache.get("a", b"2", 0), previous);
        cache.fill_at("a", b"2", &[0; 98], 0, 2, bedrock_lib::monotonic_now());
        assert_eq!(
            cache.get("a", b"2", 0),
            if reject {
                previous
            } else {
                Some((Bytes::from(vec![0; 98]), 2))
            }
        );
        for key in [b"0", b"1"] {
            assert_eq!(cache.get("a", key, 0).is_some(), reject);
        }
        assert_eq!(cache.get("b", b"0", 0).is_some(), reject);
        assert_eq!(
            cache.inner.lock().unwrap().total,
            if reject { 800 } else { 730 }
        );
        assert_eq!(
            cache.inner.lock().unwrap().by_namespace["a"],
            if reject { 80 } else { 100 }
        );
        assert_eq!(cache.bytes.get(), if reject { 800 } else { 730 });
        for (reason, count) in [("share", 2), ("pressure", 1)] {
            assert_eq!(
                cache.evicted.get_or_create(&Reason { reason }).get(),
                if reject { 0 } else { count }
            );
        }
        if let Some(reason) = rejection {
            assert_eq!(cache.rejected.get_or_create(&Reason { reason }).get(), 1);
        }
    }
}

#[test]
fn a_rejected_fill_evicts_nothing() {
    let cache = ValueCache::new(&Admin::new(), 8 * 1024);
    let cold = 0u32.to_be_bytes();
    cache.fill_at("ns", &cold, &[0; 100], 0, 1, bedrock_lib::monotonic_now());
    for n in 1..9u32 {
        for _ in 0..3 {
            read(&cache, "ns", &n.to_be_bytes());
        }
    }
    // Needs three victims: the cold value would go, but the next is read more often than the fill.
    let key = 100u32.to_be_bytes();
    assert!(cache.get("ns", &key, 0).is_none());
    cache.fill_at("ns", &key, &[0; 300], 0, 1, bedrock_lib::monotonic_now());
    assert!(cache.get("ns", &key, 0).is_none());
    assert_eq!(
        cache
            .evicted
            .get_or_create(&Reason { reason: "share" })
            .get(),
        0
    );
    assert!(
        cache.get("ns", &cold, 0).is_some(),
        "the rejected fill evicted a value"
    );
}
