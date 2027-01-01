//! What you call.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::{DefaultBodyLimit, FromRef, FromRequestParts, Request};
use axum::http::request::Parts;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::{Router, routing};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tower_http::cors::{AllowHeaders, Any, CorsLayer};
use traderspost::{Client, reqwest};

use crate::calls::{self, LARGEST_CALL, pass_on};
use crate::config::{Config, ConfigError};
use crate::people::{People, Person};
use crate::refused::Refused;
use crate::sessions::Sessions;
use crate::sign_in::{self, without_port};
use crate::tickets;
use crate::vault::Vault;

/// Answers the client. It is a handle: a clone is the same relay.
#[derive(Clone)]
pub struct Relay(pub(crate) Arc<Hub>);

impl Relay {
    /// Makes a relay. It connects to nothing before it is needed. Call it inside a Tokio runtime, and [`stop`](Relay::stop) at the end.
    ///
    /// # Errors
    ///
    /// When something in the [`Config`] is wrong, such as a secret that is too short.
    pub fn new(config: Config) -> Result<Self, ConfigError> {
        Self::with(config, Times::default())
    }

    pub(crate) fn with(mut config: Config, times: Times) -> Result<Self, ConfigError> {
        config.check()?;
        for address in [&mut config.api, &mut config.address] {
            address.truncate(address.trim_end_matches('/').len());
        }
        config
            .client_addresses
            .iter_mut()
            .for_each(|address| *address = without_port(address));
        let wrong = |error: &dyn std::error::Error| ConfigError(error.to_string());
        let http = calls::http().map_err(|error| wrong(&error))?;
        let vault = Vault::new(config.store.take(), &std::mem::take(&mut config.secret))?;
        let hub = Arc::new(Hub {
            config,
            http,
            vault,
            times,
            sessions: Sessions::default(),
            people: People::default(),
            registering: tokio::sync::Mutex::default(),
            count: AtomicU64::new(0),
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
        });
        // Nothing is sent. It says now what is wrong with the address of TradersPost.
        hub.client_of(|| async { Err::<String, _>(Refused::NOBODY) })
            .map_err(|error| wrong(&error))?;
        if hub.config.always_on {
            let watching = hub.clone();
            hub.tasks.spawn(async move { watching.watch().await });
        }

        Ok(Relay(hub))
    }

    /// What answers the client, for `axum::serve`. `yours` has calls of your own, in which [`Person`] as an argument is who is signed in:
    ///
    /// ```
    /// # use axum::{Router, routing::get};
    /// # use traderspost_relay::{Person, Relay};
    /// async fn hello(who: Person) -> String {
    ///     format!("Hello, {}", who.name())
    /// }
    ///
    /// fn web(relay: &Relay) -> Router {
    ///     relay.router(Router::new().route("/hello", get(hello)))
    /// }
    /// ```
    pub fn router(&self, yours: Router<Relay>) -> Router {
        // Any page may ask, as only the client has a token. There are no cookies.
        let any_page = CorsLayer::new()
            .allow_origin(Any)
            .allow_methods(Any)
            .allow_headers(AllowHeaders::mirror_request()) // `*` does not include Authorization
            .expose_headers(Any)
            .max_age(Duration::from_secs(600));
        let ours = Router::new()
            .route("/v1/{*path}", routing::any(pass_on))
            .route("/stream/{endpoint}", routing::get(tickets::connect))
            .merge(sign_in::routes())
            .layer(DefaultBodyLimit::max(LARGEST_CALL));

        yours
            .merge(ours)
            .with_state(self.clone())
            .layer(middleware::from_fn(finish))
            .layer(any_page)
    }

    /// Stops your own code for everybody and disconnects the devices, and returns when that is done. Another process can then go on with your own
    /// code at once. It waits for as long as your own code takes, so put a `tokio::time::timeout` around it. Calls are still answered.
    pub async fn stop(&self) {
        self.0.stop.cancel();
        self.0.tasks.close();
        self.0.tasks.wait().await;
    }
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay")
            .field("config", &self.0.config)
            .finish_non_exhaustive()
    }
}

/// Finishes what was started when the caller gives up: axum would stop in the middle of a sign-in or of an order.
async fn finish(request: Request, next: Next) -> Response {
    let failed = Refused::known(
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        "failed",
        "This did not work.",
    );

    tokio::spawn(next.run(request))
        .await
        .unwrap_or_else(|_| failed.into_response())
}

/// Who is signed in, for calls of your own. It is a 401 when nobody is, or the sign-in has ended.
impl<S: Send + Sync> FromRequestParts<S> for Person
where
    Relay: FromRef<S>,
{
    type Rejection = Refused;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Refused> {
        let Relay(hub) = Relay::from_ref(state);
        let who = hub.session(&parts.headers).await?;
        // Renewed here if needed, so that a sign-in that has ended is a 401 and not a failed call.
        hub.access_token(&who).await?;

        hub.joined(&who).await
    }
}

/// What the parts of a relay share.
pub(crate) struct Hub {
    /// Without the store and the secret, which only the vault has.
    pub(crate) config: Config,
    pub(crate) http: reqwest::Client,
    pub(crate) vault: Vault,
    pub(crate) times: Times,
    pub(crate) sessions: Sessions,
    pub(crate) people: People,
    /// Held while this server registers, so that it does so once.
    pub(crate) registering: tokio::sync::Mutex<()>,
    count: AtomicU64,
    pub(crate) stop: CancellationToken,
    /// What must end before the process does.
    pub(crate) tasks: TaskTracker,
}

impl Hub {
    /// A number that nothing else here has.
    pub(crate) fn number(&self) -> u64 {
        self.count.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub(crate) fn client_of<F, Fut>(&self, token: F) -> traderspost::Result<Client>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String, Refused>> + Send + 'static,
    {
        Client::builder()
            .token_provider(token)
            .base_url(&self.config.api)
            .http_client(self.http.clone())
            .build()
    }
}

/// Shorter in the tests.
#[derive(Clone, Copy)]
pub(crate) struct Times {
    /// How long a connection to TradersPost stays when the last device left. A page that is loaded again, or a short loss, then costs nothing.
    pub(crate) linger: Duration,
    /// A process that dies without a word keeps its people this long. Then another process goes on.
    pub(crate) claim_lasts: Duration,
    pub(crate) claim_every: Duration,
}

impl Default for Times {
    fn default() -> Self {
        Times {
            linger: Duration::from_secs(30),
            claim_lasts: Duration::from_secs(60),
            claim_every: Duration::from_secs(15),
        }
    }
}
