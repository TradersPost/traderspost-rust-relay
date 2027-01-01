//! What an app decides.

use std::fmt;
use std::sync::Arc;

use axum::body::Bytes;
use axum::http::{Method, StatusCode};
use tokio_util::sync::CancellationToken;
use traderspost::oauth::Scope;
use traderspost::streaming::{Message, async_trait};

use crate::people::Person;
use crate::refused::Refused;
use crate::store::Store;

/// What an app decides. Take `..Config::default()` for what you leave out.
#[derive(Clone, Default)]
pub struct Config {
    /// What people see when they allow the app.
    pub name: String,
    /// The address of TradersPost.
    pub api: String,
    /// The public address of this server.
    pub address: String,
    /// Where a sign-in may go back to: a scheme of the app, or a page.
    pub client_addresses: Vec<String>,
    /// The calls the client may make. Anything else is refused.
    pub allowed: Vec<Allow>,
    /// What the client may ask for.
    pub scopes: Vec<Scope>,
    /// Keeps the sign-ins, so that they are still there after this server slept or started again, and shares them between processes. Without one
    /// they are in memory, which is for your own computer.
    pub store: Option<Arc<dyn Store>>,
    /// Encrypts what goes into the store: 32 characters or more, and the same in every process. With another one people sign in again.
    pub secret: String,
    /// Keeps your own code running for everybody who is signed in, with no client connected. It needs a host that does not sleep. Without it your
    /// own code runs while a client of the person is connected, and then this server holds nothing open and can sleep.
    pub always_on: bool,
    /// Your own code.
    pub own_code: Option<Arc<dyn OwnCode>>,
    /// Your own code around the calls that change something.
    pub changes: Option<Arc<dyn Changes>>,
}

impl fmt::Debug for Config {
    /// Without the secret.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("name", &self.name)
            .field("api", &self.api)
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

/// Your own code, which hears what happens. For one person it runs in one process at a time, and is never called twice at a time.
#[async_trait]
pub trait OwnCode: Send + Sync + 'static {
    /// Called when your own code begins for a person, before anything is heard: each time a client connects after there was none, and with
    /// `always_on` at the sign-in and when a process starts. Call [`Person::subscribe`] in it.
    async fn start(&self, who: &Person);

    /// Called with what [`Person::subscribe`] asked for, one message after the other. `stop` comes when your own code must stop for the person,
    /// as another process may go on with it. This process waits until you return.
    async fn happened(&self, who: &Person, message: Message, stop: &CancellationToken);
}

/// Your own code around the calls of the client that change something, such as an order.
#[async_trait]
pub trait Changes: Send + Sync + 'static {
    /// Called before the call is sent. It can change the body, or refuse the call with a [`Refused`].
    async fn before(&self, change: &mut Change) -> Result<(), Refused> {
        let _ = change;

        Ok(())
    }

    /// Called when TradersPost answered.
    async fn after(&self, change: &Change, status: StatusCode, answer: &[u8]) {
        let _ = (change, status, answer);
    }
}

/// A call of the client that changes something.
#[derive(Debug)]
#[non_exhaustive]
pub struct Change {
    /// Who makes it.
    pub who: Person,
    /// Its method, such as `POST`.
    pub method: Method,
    /// Its path as it came, without the query.
    pub path: String,
    /// Its body.
    pub body: Bytes,
}

/// A call that the client may make.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Allow {
    method: String,
    path: String,
}

impl Allow {
    /// `*` in the path is one part of it, such as in `/v1/connection-accounts/*/orders`, and `**` at the end is one part or more.
    pub fn new(method: impl Into<String>, path: impl Into<String>) -> Self {
        Allow {
            method: method.into(),
            path: path.into(),
        }
    }

    /// A `**` in the middle would allow more than it says.
    fn check(&self) -> Result<(), ConfigError> {
        let fine = self.path.starts_with("/v1/") && !self.path.trim_end_matches("/**").contains("**");

        fine.then_some(()).ok_or_else(|| {
            ConfigError(format!(
                "{} must begin with /v1/, and can have ** only at its end",
                self.path
            ))
        })
    }

    pub(crate) fn matches(&self, method: &Method, path: &str) -> bool {
        self.method == method.as_str() && is_plain(path) && !leads_elsewhere(path) && fits(path, &self.path)
    }
}

/// Whether a path has no empty part and nothing unusual.
fn is_plain(path: &str) -> bool {
    let usual = |byte: u8| byte.is_ascii_alphanumeric() || b"%._~:=!-".contains(&byte);

    path.split('/').skip(1).all(|part| {
        part.starts_with(|first: char| first.is_ascii_alphanumeric() || first == '%') && part.bytes().all(usual)
    })
}

/// Whether a server could read another path in it: a `.` or `..` between slashes, also when it is written as `%2e` or a slash as `%2f`.
pub(crate) fn leads_elsewhere(path: &str) -> bool {
    let path = path.to_ascii_lowercase().replace("%2f", "/").replace("%5c", "/");

    path.contains("%2e") || path.split(['/', '\\']).any(|part| matches!(part, "." | ".."))
}

fn fits(path: &str, pattern: &str) -> bool {
    let mut parts = path.split('/');
    for wanted in pattern.split('/') {
        match parts.next() {
            Some(_) if wanted == "**" => return true,
            Some(part) if wanted == "*" || wanted == part => {}
            _ => return false,
        }
    }

    parts.next().is_none()
}

/// Something in the [`Config`] is wrong.
#[derive(Debug)]
pub struct ConfigError(pub(crate) String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

impl Config {
    pub(crate) fn check(&self) -> Result<(), ConfigError> {
        self.allowed.iter().try_for_each(Allow::check)
    }
}
