//! What stands between the client of an app and TradersPost, in the server of that app.
//!
//! To the client it looks like TradersPost, so the client uses the TradersPost SDK as always, with another address. The sign-in, the calls and the
//! live data all go through it, and code of yours can stand in the way of a call, hear what happens and act on it, also when no client is there.
//!
//! Begin with [`Relay::new`] and [`Config`]. `examples/server.rs` is a whole server.

mod calls;
mod config;
mod device;
mod line;
mod own_code;
mod people;
mod refused;
mod relay;
mod sessions;
mod sign_in;
mod store;
mod tap;
mod text;
mod tickets;
mod vault;

#[cfg(test)]
mod tests;

pub use config::{Allow, Change, Changes, Config, ConfigError, OwnCode};
pub use people::Person;
pub use refused::Refused;
pub use relay::Relay;
pub use store::{MemoryStore, Store, StoreError};
/// Says that your own code must stop.
pub use tokio_util::sync::CancellationToken;
/// What you write above your `impl` of [`OwnCode`], [`Changes`] and [`Store`].
pub use traderspost::streaming::async_trait;
