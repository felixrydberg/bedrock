use super::*;

const MINUTE: u64 = 60_000;
/// A whole hour.
const START: u64 = 1_767_225_600_000;

#[test]
fn a_kept_schedule_keeps_its_last_run() {
    let mut state = State::default();
    let crons = |c: &[&str]| c.iter().map(|c| c.to_string()).collect::<Vec<_>>();
    state.set(crons(&["* * * * *", "0 * * * *", "* * * * *"]), START);
    assert_eq!(state.schedules.len(), 2, "a repeated expression runs once");
    assert_eq!(state.next().unwrap(), Some((0, START + MINUTE)));

    // Resent five minutes later, `0 * * * *` is still due from when it was added; the new one is from now.
    state.set(crons(&["0 * * * *", "*/10 * * * *"]), START + 5 * MINUTE);
    assert_eq!(state.schedules[0].last_ms, START);
    assert_eq!(state.next().unwrap(), Some((1, START + 10 * MINUTE)));

    state.set(Vec::new(), START);
    assert_eq!(state.next().unwrap(), None);
}

#[tokio::test]
async fn cron_state_metadata_is_encrypted_and_tamper_checked() {
    use bedrock_lib::crypto::cache::{DekCache, DekCacheConfig};
    use bedrock_lib::crypto::directory::TenantKeyResolver;
    use bedrock_lib::crypto::records::{KeyVersionEntry, RecordState, TenantKeyRecord};
    use bedrock_lib::crypto::sim::SimKeyProvider;
    use bedrock_lib::crypto::{
        CryptoError, Dek, KekRef, KeyProvider, KeyVersion, RegionKeyProviders, aead,
    };
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    let provider = Arc::new(SimKeyProvider::new("sim").with_region("eu"));
    let kek = KekRef::new("sim://eu/k1").unwrap();
    let wrapped = provider.wrap(&kek, &Dek::generate()).await.unwrap();
    let record = TenantKeyRecord {
        tenant_id: "tenant".into(),
        region: "eu".into(),
        active_version: KeyVersion::first().get(),
        state: RecordState::Active as i32,
        versions: vec![KeyVersionEntry {
            key_version: KeyVersion::first().get(),
            kek_ref: kek.as_str().into(),
            wrapped_dek: wrapped.into_bytes(),
            created_at_ms: 0,
        }],
        updated_at_ms: 0,
    };
    let records = Arc::new(Mutex::new(BTreeMap::from([(
        ("tenant".to_owned(), "eu".to_owned()),
        record,
    )])));
    let providers = Arc::new(RegionKeyProviders::new().with_region("eu", provider));
    let resolver = Arc::new(TenantKeyResolver::in_memory(
        Arc::new(DekCache::new(DekCacheConfig::default())),
        providers,
        records,
    ));

    struct StaticTenant;
    #[async_trait]
    impl crate::actors::crypto::ActorTenantResolver for StaticTenant {
        async fn resolve(
            &self,
            _actor: &pb::Actor,
        ) -> Result<crate::actors::crypto::ActorTenant, CryptoError> {
            Ok(crate::actors::crypto::ActorTenant {
                tenant_id: "tenant".into(),
                region: "eu".into(),
            })
        }
    }

    let crypto = crate::actors::crypto::ActorCrypto::new(resolver, Arc::new(StaticTenant));
    let keys = crypto
        .unwrap_for_actor(&cron::actor("eu_cron1"))
        .await
        .unwrap();

    let mut state = State {
        worker: "w".into(),
        revision: 7,
        schedules: Vec::new(),
    };
    state.set(vec!["* * * * *".into()], START);
    let plain = state.encode_to_vec();
    let mut sealed = keys.encrypt_meta(STATE, &plain).await.unwrap();
    assert!(sealed.starts_with(aead::MAGIC));
    assert!(!sealed.windows(plain.len()).any(|w| w == plain.as_slice()));

    let opened = keys.decrypt_meta(STATE, &sealed).await.unwrap();
    assert_eq!(State::decode(opened.as_slice()).unwrap(), state);

    let last = sealed.len() - 1;
    sealed[last] ^= 0x01;
    assert!(matches!(
        keys.decrypt_meta(STATE, &sealed).await,
        Err(CryptoError::Corruption(_))
    ));
}
