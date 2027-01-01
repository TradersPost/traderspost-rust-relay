//! Who is signed in. The store has the truth, and what this process used is here too.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use axum::http::{HeaderMap, StatusCode, header};
use serde::{Deserialize, Serialize};
use traderspost::oauth::{self, OAuth, Scope, TokenSet};

use crate::calls::REQUEST;
use crate::people::Person;
use crate::refused::Refused;
use crate::relay::Hub;
use crate::sign_in::Registered;
use crate::text::{hash, lock};
use crate::vault::{STORE, StoreFailed};

/// A token that ends this soon is renewed first.
const RENEW_BEFORE: Duration = Duration::from_secs(60);
/// A renewal is one call, a look in the store and a few tries to save, and no other process renews meanwhile.
pub(crate) const RENEWAL: Duration = Duration::from_secs(REQUEST.as_secs() + 4 * STORE.as_secs());
/// How long a process goes on with a sign-in that ended in another one.
pub(crate) const CHECK_EVERY: Duration = Duration::from_secs(60);

/// The tokens of TradersPost. They leave this server only to TradersPost, and into the store only encrypted. So there is no `Debug`.
#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Tokens {
    access: String,
    refresh: Option<String>,
    pub(crate) scopes: Vec<Scope>,
    ends: Option<SystemTime>,
}

impl Tokens {
    fn expired(&self) -> bool {
        self.ends.is_some_and(|ends| ends <= SystemTime::now() + RENEW_BEFORE)
    }

    /// What ends the whole sign-in at TradersPost.
    pub(crate) fn last(&self) -> &str {
        self.refresh.as_ref().unwrap_or(&self.access)
    }
}

impl From<TokenSet> for Tokens {
    fn from(set: TokenSet) -> Self {
        Tokens {
            access: set.access_token,
            refresh: set.refresh_token,
            scopes: set.scopes,
            ends: set.expires_at,
        }
    }
}

/// A sign-in as the store has it.
#[derive(Serialize, Deserialize)]
pub(crate) struct Saved {
    pub(crate) app: Registered,
    pub(crate) tokens: Tokens,
    pub(crate) scopes: Vec<Scope>,
    pub(crate) ends: SystemTime,
}

/// A device that is signed in, as this process knows it.
pub(crate) struct Session {
    pub(crate) key: String,
    pub(crate) oauth: OAuth,
    pub(crate) scopes: Vec<Scope>,
    pub(crate) ends: SystemTime,
    /// Held while the tokens are renewed.
    tokens: Arc<tokio::sync::Mutex<Tokens>>,
    checked: Mutex<Instant>,
    /// Held while the person is looked up.
    pub(crate) joining: tokio::sync::Mutex<()>,
    pub(crate) joined: Mutex<Joined>,
}

/// Whose sign-in it is, once that is known. One that is over joins nobody.
pub(crate) enum Joined {
    Nobody,
    Person(Person),
    Over,
}

pub(crate) fn session_at(key: &str) -> String {
    format!("session/{key}")
}

pub(crate) fn person_at(key: &str) -> String {
    format!("person/{key}")
}

impl Session {
    fn over(&self) -> bool {
        self.ends <= SystemTime::now()
    }
}

pub(crate) type Sessions = Mutex<HashMap<String, Arc<Session>>>;

impl Hub {
    /// Who sent a request.
    pub(crate) async fn session(&self, headers: &HeaderMap) -> Result<Arc<Session>, Refused> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok()?.split_once(' '))
            .filter(|(scheme, token)| scheme.eq_ignore_ascii_case("bearer") && !token.is_empty());
        let (_, token) = token.ok_or(Refused::NOBODY)?;

        self.find(&hash(token), false).await?.ok_or(Refused::NOBODY)
    }

    /// A sign-in by its key. What this process knows is compared with the store once a minute, or `now`.
    pub(crate) async fn find(&self, key: &str, now: bool) -> Result<Option<Arc<Session>>, StoreFailed> {
        let known = lock(&self.sessions).get(key).cloned();
        if let Some(who) = &known {
            if who.over() {
                self.drop_session(who);

                return Ok(None);
            }
            if !now && lock(&who.checked).elapsed() < CHECK_EVERY {
                return Ok(known);
            }
        }
        match (self.vault.load::<Saved>(&session_at(key)).await, known) {
            (Err(failed), Some(who)) => {
                tracing::warn!("The store did not say whether a sign-in still counts, so it does: {failed}");

                Ok(Some(who))
            }
            (Err(failed), None) => Err(failed),
            (Ok(None), known) => {
                if let Some(who) = known {
                    self.drop_session(&who);
                }

                Ok(None)
            }
            (Ok(Some(_)), Some(who)) => {
                *lock(&who.checked) = Instant::now();

                Ok(Some(who))
            }
            (Ok(Some(is)), None) => Ok(self.remember(key, is)),
        }
    }

    /// Makes the one session of this process for a sign-in. Two would renew the same token.
    pub(crate) fn remember(&self, key: &str, is: Saved) -> Option<Arc<Session>> {
        let oauth = self.oauth_of(&is.app);
        let oauth = oauth
            .inspect_err(|error| tracing::error!("A sign-in cannot be used: {error}"))
            .ok()?;
        let mut sessions = lock(&self.sessions);
        let over: Vec<_> = sessions.values().filter(|one| one.over()).cloned().collect();
        let who = sessions.entry(key.to_owned()).or_insert_with(|| {
            Arc::new(Session {
                key: key.to_owned(),
                oauth,
                scopes: is.scopes,
                ends: is.ends,
                tokens: Arc::new(is.tokens.into()),
                checked: Instant::now().into(),
                joining: tokio::sync::Mutex::default(),
                joined: Joined::Nobody.into(),
            })
        });
        let who = who.clone();
        drop(sessions);
        over.iter().for_each(|one| self.drop_session(one));

        Some(who)
    }

    /// Ends a sign-in, here and in the store. The other processes find out within a minute.
    pub(crate) async fn forget(&self, who: &Arc<Session>) {
        for key in [session_at(&who.key), person_at(&who.key)] {
            if let Err(failed) = self.vault.delete(&key).await {
                tracing::error!("A sign-in that is over is still in the store: {failed}");
            }
        }
        self.drop_session(who);
    }

    /// Ends a sign-in in this process.
    pub(crate) fn drop_session(&self, who: &Arc<Session>) {
        let mut sessions = lock(&self.sessions);
        if sessions.get(&who.key).is_some_and(|one| Arc::ptr_eq(one, who)) {
            sessions.remove(&who.key);
        }
        drop(sessions);
        self.left(who);
    }

    /// The token for TradersPost, renewed when it is about to end. The renewal goes on when the caller gives up. After a renewal the access token
    /// from before works until its own end, so another process can go on with it.
    pub(crate) async fn access_token(self: &Arc<Self>, who: &Arc<Session>) -> Result<String, Refused> {
        let mut tokens = who.tokens.clone().lock_owned().await;
        if !tokens.expired() {
            return Ok(tokens.access.clone());
        }
        let (hub, who) = (self.clone(), who.clone());
        let renewal = tokio::spawn(async move {
            let renewing = hub.renew(&who, &mut tokens);

            hub.vault
                .alone(&format!("renew/{}", who.key), RENEWAL, renewing)
                .await?
        });

        renewal.await.unwrap_or(Err(Refused::NOT_READY))
    }

    async fn renew(&self, who: &Session, tokens: &mut Tokens) -> Result<String, Refused> {
        let at = session_at(&who.key);
        let mut now: Saved = self.vault.load(&at).await?.ok_or(Refused::ENDED)?;
        *tokens = now.tokens.clone();
        if !tokens.expired() {
            return Ok(tokens.access.clone()); // another process renewed it
        }
        let refresh = tokens.refresh.as_ref().ok_or(Refused::ENDED)?;
        match who.oauth.refresh(refresh, &[], None).await {
            Ok(given) => {
                *tokens = given.into();
                now.tokens = tokens.clone();
                self.save_tokens(&at, &now).await;

                Ok(tokens.access.clone())
            }
            Err(oauth::Error::OAuth(no)) if is_final(no.status) => {
                if let Err(failed) = self.vault.delete(&at).await {
                    tracing::error!("A sign-in that is over is still in the store: {failed}");
                }

                Err(Refused::ENDED)
            }
            // It is tried again at the next call. When TradersPost did renew it and only the answer was lost, that ends the sign-in, which nobody
            // could have used any more. When it did not, such as while it was down, nobody is signed out.
            Err(error) => {
                tracing::warn!("A token was not renewed, and is tried again: {error}");

                Err(Refused::NOT_READY)
            }
        }
    }

    /// Without the new tokens the sign-in ends with this process, so it tries more than once.
    async fn save_tokens(&self, at: &str, now: &Saved) {
        for left in (0..3).rev() {
            match self.vault.save(at, now, now.ends).await {
                Ok(()) => return,
                Err(_) if left > 0 => tokio::time::sleep(Duration::from_millis(500)).await,
                Err(failed) => {
                    tracing::error!("New tokens were not saved, so somebody has to sign in again later: {failed}");
                }
            }
        }
    }
}

/// Whether TradersPost said no, and not only that it is busy.
fn is_final(status: u16) -> bool {
    (400..500).contains(&status) && status != StatusCode::TOO_MANY_REQUESTS.as_u16()
}
