//! The tests go through the whole server, with a pretend TradersPost behind it.

mod calls;
mod fake;
mod live;
mod own_code;
mod store;

use std::ops::Deref;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tower::ServiceExt;
use traderspost::oauth::{Scope, code_challenge};

use crate::relay::Times;
use crate::text::Fields;
use crate::{Allow, Config, MemoryStore, Person, Refused, Relay};
use fake::{Fake, FakeSocket};

const CLIENT: &str = "com.example.app://signed-in";
const SECRET: &str = "0123456789abcdef0123456789abcdef";
const ACCOUNT: &str = r#"{"id":"00000000-0000-4000-b000-000000000001","name":"Test account","status":"paid","timezone":"America/New_York","is_active":true}"#;
const SESSIONS: &str = "/v1/streaming/sessions";

fn verifier() -> String {
    "v".repeat(43)
}

fn form(fields: &[(&str, &str)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(fields)
        .finish()
}

struct Answered {
    status: u16,
    headers: HeaderMap,
    body: Bytes,
}

impl Answered {
    fn text(&self) -> &str {
        std::str::from_utf8(&self.body).unwrap()
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }

    /// Where it sends the person, and a field of it.
    fn to(&self) -> &str {
        assert_eq!(self.status, 302, "{}", self.text());
        self.headers["location"].to_str().unwrap()
    }

    fn query(&self, name: &str) -> String {
        let (_, query) = self.to().split_once('?').unwrap();

        Fields::read(query.as_bytes()).get(name).to_owned()
    }
}

/// One process of the app, and the client that calls it.
struct Process {
    relay: Relay,
    web: Router,
    fake: Arc<Fake>,
}

impl Deref for Process {
    type Target = Fake;

    fn deref(&self) -> &Fake {
        &self.fake
    }
}

async fn hello(who: Person) -> Result<Json<Value>, Refused> {
    Ok(Json(json!({ "hello": who.client().account().get().await?.name })))
}

async fn start() -> Process {
    start_with(|_| {}).await
}

async fn start_with(change: impl FnOnce(&mut Config)) -> Process {
    process(&Fake::start().await, change, Times::default()).await
}

/// Those with the same store share the sign-ins.
async fn start_at(fake: &Arc<Fake>, store: &Arc<MemoryStore>) -> Process {
    process(fake, at(store), Times::default()).await
}

fn at(store: &Arc<MemoryStore>) -> impl FnOnce(&mut Config) {
    let store = store.clone();

    |with| {
        with.store = Some(store);
        with.secret = SECRET.to_owned();
    }
}

async fn process(fake: &Arc<Fake>, change: impl FnOnce(&mut Config), times: Times) -> Process {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut with = Config {
        name: "test".to_owned(),
        api: fake.address.clone(),
        address: format!("http://{}", listener.local_addr().unwrap()),
        client_addresses: vec![CLIENT.to_owned(), "http://localhost/".to_owned()],
        allowed: vec![Allow::new("GET", "/v1/**"), Allow::new("POST", SESSIONS)],
        scopes: vec![
            Scope::ReadAccount,
            Scope::ReadTrading,
            Scope::WriteTradingPaper,
            Scope::StreamMarket,
        ],
        ..Config::default()
    };
    change(&mut with);
    let relay = Relay::with(with, times).unwrap();
    let web = relay.router(Router::new().route("/hello", get(hello)));
    let served = web.clone();
    tokio::spawn(async move { axum::serve(listener, served).await });

    Process {
        relay,
        web,
        fake: fake.clone(),
    }
}

impl Process {
    async fn call(&self, method: &str, path: &str, token: &str, body: impl Into<Body>) -> Answered {
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("Authorization", format!("Bearer {token}"))
            .header("Content-Type", "application/json")
            .header("Idempotency-Key", "one")
            .body(body.into())
            .unwrap();
        let (head, body) = self.web.clone().oneshot(request).await.unwrap().into_parts();

        Answered {
            status: head.status.as_u16(),
            headers: head.headers,
            body: axum::body::to_bytes(body, usize::MAX).await.unwrap(),
        }
    }

    async fn get(&self, path: &str, token: &str) -> u16 {
        self.call("GET", path, token, "").await.status
    }

    async fn ask(&self, address: &str, scope: &str) -> Answered {
        let asked = form(&[
            ("redirect_uri", address),
            ("state", "mine"),
            ("scope", scope),
            ("code_challenge", &code_challenge(&verifier())),
            ("code_challenge_method", "S256"),
        ]);

        self.call("GET", &format!("/oauth/authorize?{asked}"), "", "").await
    }

    async fn come_back(&self, name: &str, value: &str) -> Answered {
        let state = self.ask(CLIENT, "read:account").await.query("state");

        self.come_back_to(&state, name, value).await
    }

    async fn come_back_to(&self, state: &str, name: &str, value: &str) -> Answered {
        let back = form(&[("state", state), ("iss", &self.fake.address), (name, value)]);

        self.call("GET", &format!("/oauth/back?{back}"), "", "").await
    }

    async fn take(&self, code: &str, verifier: &str) -> Answered {
        let asked = form(&[("code", code), ("redirect_uri", CLIENT), ("code_verifier", verifier)]);

        self.call("POST", "/oauth/token", "", asked).await
    }

    async fn sign_in(&self) -> String {
        let code = self.come_back("code", "tp-code").await.query("code");

        self.take(&code, &verifier()).await.json()["access_token"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    async fn sign_out(&self, token: &str) -> u16 {
        self.call("POST", "/oauth/revoke", "", form(&[("token", token)]))
            .await
            .status
    }

    /// Opens live data: the addresses and tickets by endpoint.
    async fn open(&self, token: &str) -> Value {
        let opened = self.call("POST", SESSIONS, token, "{}").await;
        assert_eq!(opened.status, 201, "{}", opened.text());

        opened.json()["endpoints"].clone()
    }

    async fn phone(&self, token: &str, endpoint: &str) -> Phone {
        let mut phone = Phone::dial(&self.open(token).await[endpoint]).await.unwrap();
        assert_eq!(phone.next().await["type"], "hello");

        phone
    }
}

/// A device with the client of the app.
struct Phone(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Phone {
    async fn dial(endpoint: &Value) -> Result<Self, tungstenite::Error> {
        let mut request = endpoint["url"].as_str().unwrap().into_client_request()?;
        let protocols = format!("traderspost.v1, ticket.{}", endpoint["ticket"].as_str().unwrap());
        request
            .headers_mut()
            .insert("Sec-WebSocket-Protocol", protocols.parse().unwrap());

        Ok(Phone(tokio_tungstenite::connect_async(request).await?.0))
    }

    async fn next(&mut self) -> Value {
        let message = soon("a message for the device", self.0.next()).await.unwrap().unwrap();

        serde_json::from_str(message.to_text().unwrap()).unwrap()
    }

    async fn ask(&mut self, command: Value) {
        self.0.send(Message::text(command.to_string())).await.unwrap();
    }

    async fn subscribe(&mut self, mut command: Value) -> Value {
        command["op"] = "subscribe".into();
        command["id"] = "mine".into();
        self.ask(command).await;
        let got = self.next().await;
        assert_eq!((&got["type"], &got["id"]), (&json!("subscribed"), &json!("mine")));

        got["subscription_id"].clone()
    }

    /// Reads until the end, and says with which code.
    async fn closed(&mut self) -> u16 {
        loop {
            match soon("the end", self.0.next()).await {
                Some(Ok(Message::Close(Some(close)))) => return close.code.into(),
                Some(Ok(_)) => {}
                _ => return 0,
            }
        }
    }
}

async fn soon<T>(what: &str, doing: impl Future<Output = T>) -> T {
    let done = tokio::time::timeout(Duration::from_secs(5), doing).await;

    done.unwrap_or_else(|_| panic!("there was no {what}"))
}

/// Something that happens in the background.
async fn until(what: &str, is: impl Fn() -> bool) {
    soon(what, async {
        while !is() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

const OK: u16 = StatusCode::OK.as_u16();
