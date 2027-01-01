//! Encrypts what goes into the store, with AES-256-GCM. The key of a value is sealed with it, so nobody who can write to the store can put the
//! sign-in of one person in the place of another.

use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aes_gcm::aead::{Aead, OsRng, Payload};
use aes_gcm::{AeadCore, Aes256Gcm, KeyInit, Nonce};
use hkdf::Hkdf;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sha2::Sha256;

use crate::config::ConfigError;
use crate::store::{MemoryStore, Store, StoreError};
use crate::text::new_secret;

const SHORTEST_SECRET: usize = 32;
const NONCE: usize = 12;
/// How long the store may take.
pub(crate) const STORE: Duration = Duration::from_secs(10);

/// The store did not do it, or did not answer.
#[derive(Debug)]
pub(crate) struct StoreFailed(StoreError);

impl fmt::Display for StoreFailed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

pub(crate) struct Vault {
    store: Arc<dyn Store>,
    cipher: Aes256Gcm,
}

impl Vault {
    pub(crate) fn new(store: Option<Arc<dyn Store>>, secret: &str) -> Result<Self, ConfigError> {
        let (store, secret) = match store {
            Some(store) => (store, secret.to_owned()),
            None => (Arc::new(MemoryStore::new()) as Arc<dyn Store>, new_secret()),
        };
        if secret.len() < SHORTEST_SECRET {
            return Err(ConfigError(
                "a store needs a secret of 32 characters or more, such as what `openssl rand -hex 32` prints"
                    .to_owned(),
            ));
        }
        let mut key = aes_gcm::Key::<Aes256Gcm>::default();
        Hkdf::<Sha256>::new(None, secret.as_bytes())
            .expand(b"traderspost rust relay store", &mut key)
            .map_err(|error| ConfigError(error.to_string()))?;

        Ok(Vault {
            store,
            cipher: Aes256Gcm::new(&key),
        })
    }

    async fn ask<T>(&self, doing: impl Future<Output = Result<T, StoreError>>) -> Result<T, StoreFailed> {
        match tokio::time::timeout(STORE, doing).await {
            Ok(done) => done.map_err(StoreFailed),
            Err(late) => Err(StoreFailed(late.into())),
        }
    }

    pub(crate) async fn save<T: Serialize>(&self, key: &str, value: &T, ends: SystemTime) -> Result<(), StoreFailed> {
        // When it ends is sealed too, for a store that gives a value for too long.
        let mut plain = seconds(ends).to_be_bytes().to_vec();
        serde_json::to_writer(&mut plain, value).map_err(|error| StoreFailed(error.into()))?;
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let payload = Payload {
            msg: &plain,
            aad: key.as_bytes(),
        };
        let sealed = self.cipher.encrypt(&nonce, payload);
        let sealed = sealed.map_err(|error| StoreFailed(error.to_string().into()))?;

        self.ask(self.store.put(key, &[nonce.as_slice(), &sealed].concat(), ends))
            .await
    }

    /// A value, or `None` when there is none. One that was sealed with another secret counts as none, so that people sign in again.
    pub(crate) async fn load<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, StoreFailed> {
        let Some(sealed) = self.ask(self.store.get(key)).await? else {
            return Ok(None);
        };
        let Some(plain) = self.open(key, &sealed) else {
            tracing::warn!("Something in the store was saved with another secret, and is left out.");

            return Ok(None);
        };
        let Some((ends, value)) = plain.split_first_chunk() else {
            return Ok(None);
        };
        if seconds(SystemTime::now()) >= u64::from_be_bytes(*ends) {
            return Ok(None);
        }

        serde_json::from_slice(value)
            .map(Some)
            .map_err(|error| StoreFailed(error.into()))
    }

    fn open(&self, key: &str, sealed: &[u8]) -> Option<Vec<u8>> {
        let (nonce, sealed) = sealed.split_at_checked(NONCE)?;
        let payload = Payload {
            msg: sealed,
            aad: key.as_bytes(),
        };

        self.cipher.decrypt(Nonce::from_slice(nonce), payload).ok()
    }

    /// Loads a value that works once.
    pub(crate) async fn take<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>, StoreFailed> {
        let Some(value) = self.load(key).await? else {
            return Ok(None);
        };

        Ok(self.delete(key).await?.then_some(value))
    }

    pub(crate) async fn delete(&self, key: &str) -> Result<bool, StoreFailed> {
        self.ask(self.store.delete(key)).await
    }

    pub(crate) async fn keys(&self, prefix: &str) -> Result<Vec<String>, StoreFailed> {
        self.ask(self.store.keys(prefix)).await
    }

    pub(crate) async fn claim(&self, key: &str, holder: &str, lasts: Duration) -> Result<bool, StoreFailed> {
        self.ask(self.store.claim(key, holder, lasts)).await
    }

    pub(crate) async fn give_back(&self, key: &str, holder: &str) {
        if let Err(failed) = self.claim(key, holder, Duration::ZERO).await {
            tracing::warn!("A claim was not given back, and runs out by itself: {failed}");
        }
    }

    /// Does something while no other process does it. It waits for the others, for twice as long as one of them may take.
    pub(crate) async fn alone<T>(
        &self,
        key: &str,
        lasts: Duration,
        doing: impl Future<Output = T>,
    ) -> Result<T, StoreFailed> {
        let holder = new_secret();
        let mine = async {
            while !self.claim(key, &holder, lasts).await? {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }

            Ok(())
        };
        match tokio::time::timeout(2 * lasts, mine).await {
            Ok(mine) => mine?,
            Err(late) => return Err(StoreFailed(late.into())),
        }
        let done = doing.await;
        self.give_back(key, &holder).await;

        Ok(done)
    }
}

fn seconds(at: SystemTime) -> u64 {
    at.duration_since(UNIX_EPOCH).map_or(0, |since| since.as_secs())
}
