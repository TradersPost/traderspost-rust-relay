//! What is in the store, and processes that share one.

use std::time::SystemTime;

use futures_util::future::join_all;

use super::*;
use crate::text::{hash, lock};
use crate::vault::Vault;
use crate::{Store, StoreError, async_trait};

async fn shared() -> (Arc<Fake>, Arc<MemoryStore>) {
    (Fake::start().await, Arc::new(MemoryStore::new()))
}

#[tokio::test]
async fn a_sign_in_is_still_there_after_a_restart() {
    let (fake, store) = shared().await;
    let first = start_at(&fake, &store).await;
    let token = first.sign_in().await;
    let address = first.relay.0.config.address.clone();
    let again = process(
        &fake,
        |with| {
            at(&store)(with);
            with.address.clone_from(&address);
        },
        Times::default(),
    )
    .await;
    assert_eq!(again.get("/v1/account", &token).await, OK);
    again.sign_in().await;
    assert_eq!(fake.count("/oauth/register"), 1);
    // With another secret nobody is signed in, and people can sign in again.
    let other = process(
        &fake,
        |with| {
            at(&store)(with);
            with.secret = "x".repeat(32);
        },
        Times::default(),
    )
    .await;
    assert_eq!(other.get("/v1/account", &token).await, 401);
    assert_eq!(other.get("/v1/account", &other.sign_in().await).await, OK);
}

#[tokio::test]
async fn a_sign_in_can_begin_in_one_process_and_end_in_another() {
    let (fake, store) = shared().await;
    let (one, two) = (start_at(&fake, &store).await, start_at(&fake, &store).await);
    let state = one.ask(CLIENT, "read:account").await.query("state");
    let code = two.come_back_to(&state, "code", "tp-code").await.query("code");
    assert_eq!(one.take(&code, &verifier()).await.status, OK);
    assert_eq!(two.take(&code, &verifier()).await.status, 400);
}

#[tokio::test]
async fn processes_share_one_renewal() {
    let (fake, store) = shared().await;
    fake.is(|mood| mood.lasts = 30);
    let (one, two) = (start_at(&fake, &store).await, start_at(&fake, &store).await);
    let token = one.sign_in().await;
    fake.is(|mood| mood.lasts = 3600);
    let together = (0..6)
        .map(|n| if n % 2 == 0 { &one } else { &two })
        .map(|app| app.get("/v1/account", &token));
    assert_eq!(join_all(together).await, [OK; 6]);
    assert_eq!(fake.count("/oauth/token"), 2);
}

#[tokio::test]
async fn signing_out_in_one_process_counts_in_the_other() {
    let (fake, store) = shared().await;
    let (one, two) = (start_at(&fake, &store).await, start_at(&fake, &store).await);
    let token = one.sign_in().await;
    assert_eq!(two.get("/v1/account", &token).await, OK);
    one.sign_out(&token).await;
    assert!(two.relay.0.find(&hash(&token), true).await.unwrap().is_none());
    assert_eq!(two.get("/v1/account", &token).await, 401);
}

/// A store that does not answer.
struct Broken;

#[async_trait]
impl Store for Broken {
    async fn get(&self, _: &str) -> Result<Option<Vec<u8>>, StoreError> {
        Err("gone".into())
    }

    async fn put(&self, _: &str, _: &[u8], _: SystemTime) -> Result<(), StoreError> {
        Err("gone".into())
    }

    async fn delete(&self, _: &str) -> Result<bool, StoreError> {
        Err("gone".into())
    }

    async fn keys(&self, _: &str) -> Result<Vec<String>, StoreError> {
        Err("gone".into())
    }

    async fn claim(&self, _: &str, _: &str, _: Duration) -> Result<bool, StoreError> {
        Err("gone".into())
    }
}

#[tokio::test]
async fn nobody_is_signed_out_when_the_store_fails() {
    let (fake, store) = shared().await;
    let token = start_at(&fake, &store).await.sign_in().await;
    let broken = process(
        &fake,
        |with| {
            at(&store)(with);
            with.store = Some(Arc::new(Broken));
        },
        Times::default(),
    );
    assert_eq!(broken.await.get("/v1/account", &token).await, 503);
    assert_eq!(start_at(&fake, &store).await.get("/v1/account", &token).await, OK);
}

#[tokio::test]
async fn the_store_never_gets_a_token_that_can_be_read() {
    let (fake, store) = shared().await;
    let app = start_at(&fake, &store).await;
    let token = app.sign_in().await;
    assert_eq!(app.get("/hello", &token).await, OK);
    let values = lock(&store.values);
    assert!(values.len() >= 3);
    for (key, (value, _)) in values.iter() {
        for secret in [&token, "access-", "refresh-", "Test account"] {
            let is_there = value.windows(secret.len()).any(|part| part == secret.as_bytes());
            assert!(!is_there && !key.contains(secret), "{secret} can be read in {key}");
        }
    }
}

#[tokio::test]
async fn a_value_only_opens_at_its_own_key_and_in_its_time() {
    let store = Arc::new(MemoryStore::new());
    let vault = Vault::new(Some(store.clone()), SECRET).unwrap();
    let hour = Duration::from_secs(3600);
    let now = SystemTime::now();
    let load = async |key| vault.load::<String>(key).await.unwrap();
    vault.save("session/one", &"mine", now + hour).await.unwrap();
    assert_eq!(load("session/one").await.as_deref(), Some("mine"));
    let sealed = store.get("session/one").await.unwrap().unwrap();
    store.put("session/two", &sealed, now + hour).await.unwrap();
    assert_eq!(load("session/two").await, None);
    // Also when the store gives it for too long.
    vault
        .save("session/old", &"mine", now - Duration::from_secs(1))
        .await
        .unwrap();
    let old = lock(&store.values)["session/old"].0.clone();
    store.put("session/old", &old, now + hour).await.unwrap();
    assert_eq!(load("session/old").await, None);
}

#[tokio::test]
async fn a_claim_is_for_one_holder_at_a_time() {
    let store = MemoryStore::new();
    let claim = async |holder, lasts| {
        store
            .claim("own/a", holder, Duration::from_millis(lasts))
            .await
            .unwrap()
    };
    assert!(claim("one", 10_000).await && claim("one", 10_000).await && !claim("two", 10_000).await);
    assert!(claim("one", 0).await && claim("two", 10).await);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(claim("one", 10_000).await);
}

#[tokio::test]
async fn a_store_needs_a_long_secret() {
    let config = Config {
        store: Some(Arc::new(MemoryStore::new())),
        secret: "short".to_owned(),
        ..Config::default()
    };
    assert!(
        Relay::new(config)
            .unwrap_err()
            .to_string()
            .contains("openssl rand -hex 32")
    );
}

#[tokio::test]
async fn a_client_can_use_any_process() {
    let (fake, store) = shared().await;
    let (one, two) = (start_at(&fake, &store).await, start_at(&fake, &store).await);
    let token = one.sign_in().await;
    // The connection goes to another process than the question.
    let (ticket, url) = (
        &one.open(&token).await["market"]["ticket"],
        &two.open(&token).await["market"]["url"],
    );
    let mut phone = Phone::dial(&json!({ "url": url, "ticket": ticket })).await.unwrap();
    assert_eq!(phone.next().await["type"], "hello");
    phone
        .subscribe(json!({ "channels": ["quotes"], "symbols": ["AAPL"] }))
        .await;
    assert_eq!(fake.connections("market"), 1);
}
