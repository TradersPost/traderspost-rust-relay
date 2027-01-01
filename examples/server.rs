//! The server of an app: the app signs in and trades through it, and it hears what happens to their orders.
//!
//! `cargo run --example server`

use std::error::Error;
use std::sync::Arc;

use axum::Router;
use axum::routing::get;
use traderspost::oauth::Scope;
use traderspost::streaming::{Endpoint, Message, Subscription};
use traderspost_relay::{Allow, CancellationToken, Config, OwnCode, Person, Relay, async_trait};

/// Your own code. It runs while the app is open, or with `always_on` for as long as somebody is signed in.
struct App;

#[async_trait]
impl OwnCode for App {
    async fn start(&self, who: &Person) {
        who.subscribe(Endpoint::Trading, Subscription::orders());
    }

    async fn happened(&self, _: &Person, message: Message, _: &CancellationToken) {
        if let Message::Order(order) = message {
            println!("An order: {}", order.event);
        }
    }
}

/// A call of your own.
async fn hello(who: Person) -> String {
    format!("Hello, {}", who.name())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let relay = Relay::new(Config {
        name: "Example app".to_owned(),
        api: "https://api.traderspost.io".to_owned(),
        address: "http://localhost:8010".to_owned(),
        client_addresses: vec!["http://localhost/".to_owned()],
        scopes: vec![Scope::ReadAccount, Scope::ReadTrading, Scope::StreamTrading],
        allowed: vec![
            Allow::new("GET", "/v1/account"),
            Allow::new("GET", "/v1/connections"),
            Allow::new("GET", "/v1/connection-accounts"),
            Allow::new("POST", "/v1/streaming/sessions"),
        ],
        own_code: Some(Arc::new(App)),
        ..Config::default()
    })?;
    let web = relay.router(Router::new().route("/hello", get(hello)));
    let listener = tokio::net::TcpListener::bind("localhost:8010").await?;
    tokio::select! {
        ended = axum::serve(listener, web) => ended?,
        pressed = tokio::signal::ctrl_c() => pressed?,
    }
    relay.stop().await; // another process can go on with your own code at once

    Ok(())
}
