//! What must outlast this process goes in a store: the sign-ins, and who does what when there is more than one process.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use traderspost::streaming::async_trait;

use crate::text::lock;

/// Why a store did not do it. `?` makes one of any error.
pub type StoreError = Box<dyn std::error::Error + Send + Sync>;

/// Keeps what this server must still know after it slept or started again, and shares it with the other processes of the app. Make one for the
/// database that you have. The values are encrypted before they come here, so it only has to keep bytes.
#[async_trait]
pub trait Store: Send + Sync + 'static {
    /// The value of a key, or `None` when there is none or its time is over.
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError>;

    /// Keeps a value until `ends`, in place of the one before.
    async fn put(&self, key: &str, value: &[u8], ends: SystemTime) -> Result<(), StoreError>;

    /// Takes a value away, and says whether there was one. Of two calls at the same time only one may hear that there was.
    async fn delete(&self, key: &str) -> Result<bool, StoreError>;

    /// The keys that begin with `prefix`. Only a server that is always on asks.
    async fn keys(&self, prefix: &str) -> Result<Vec<String>, StoreError>;

    /// Gives a key to `holder` for as long as `lasts` says, and says whether it did. It does not when another holder has the key and their time is
    /// not over. The one who has it may claim it again, for longer, and gives it back with a `lasts` of zero. It must do this in one step, as an
    /// SQL `INSERT ... ON CONFLICT ... DO UPDATE ... WHERE` does. Claims and values are apart: a key can have both.
    async fn claim(&self, key: &str, holder: &str, lasts: Duration) -> Result<bool, StoreError>;
}

/// Keeps everything in this process, and forgets it when the process ends. It is what a server uses that is given no store.
#[derive(Default)]
pub struct MemoryStore {
    pub(crate) values: Mutex<HashMap<String, (Vec<u8>, SystemTime)>>,
    claims: Mutex<HashMap<String, (String, Instant)>>,
}

impl MemoryStore {
    /// An empty one.
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl Store for MemoryStore {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        let values = lock(&self.values);
        let one = values.get(key).filter(|(_, ends)| *ends > SystemTime::now());

        Ok(one.map(|(value, _)| value.clone()))
    }

    async fn put(&self, key: &str, value: &[u8], ends: SystemTime) -> Result<(), StoreError> {
        let mut values = lock(&self.values);
        let now = SystemTime::now();
        values.retain(|_, (_, ends)| *ends > now);
        values.insert(key.to_owned(), (value.to_vec(), ends));

        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<bool, StoreError> {
        let was = lock(&self.values).remove(key);

        Ok(was.is_some_and(|(_, ends)| ends > SystemTime::now()))
    }

    async fn keys(&self, prefix: &str) -> Result<Vec<String>, StoreError> {
        let now = SystemTime::now();
        let values = lock(&self.values);
        let there = values
            .iter()
            .filter(|(key, (_, ends))| key.starts_with(prefix) && *ends > now);

        Ok(there.map(|(key, _)| key.clone()).collect())
    }

    async fn claim(&self, key: &str, holder: &str, lasts: Duration) -> Result<bool, StoreError> {
        let mut claims = lock(&self.claims);
        let now = Instant::now();
        if claims
            .get(key)
            .is_some_and(|(other, ends)| other != holder && *ends > now)
        {
            return Ok(false);
        }
        claims.retain(|_, (_, ends)| *ends > now);
        if lasts.is_zero() {
            claims.remove(key);
        } else {
            claims.insert(key.to_owned(), (holder.to_owned(), now + lasts));
        }

        Ok(true)
    }
}
