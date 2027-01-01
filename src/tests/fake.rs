//! A pretend TradersPost. Each sign-in and each renewal gives new tokens, and a refresh token works once.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::{HeaderMap, Method, Uri};
use axum::response::Response;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use super::{ACCOUNT, until};
use crate::text::{Fields, lock};

pub(super) struct Call {
    pub(super) method: Method,
    pub(super) path: String,
    pub(super) headers: HeaderMap,
    pub(super) body: String,
}

/// What a test can make it do.
#[derive(Default)]
pub(super) struct Mood {
    /// How many seconds a token lasts.
    pub(super) lasts: u64,
    /// Gives no answer.
    pub(super) silent: bool,
    /// Has no time for a renewal.
    pub(super) busy: bool,
    /// Takes a renewal, and loses the answer.
    pub(super) lost: bool,
    /// Takes its time for a renewal.
    pub(super) slow: bool,
    /// Lets nobody in.
    pub(super) closed: bool,
    /// Gives no addresses for live data.
    pub(super) odd: bool,
    /// Tokens that it takes no more.
    pub(super) refused: HashSet<String>,
    pub(super) refresh_tokens: HashSet<String>,
    count: usize,
}

pub(super) struct Fake {
    pub(super) address: String,
    pub(super) mood: Mutex<Mood>,
    pub(super) calls: Mutex<Vec<Call>>,
    sockets: Mutex<Vec<Arc<FakeSocket>>>,
}

/// A live connection of a server.
pub(super) struct FakeSocket {
    endpoint: String,
    pub(super) token: String,
    say: mpsc::UnboundedSender<Message>,
    asked: tokio::sync::Mutex<mpsc::UnboundedReceiver<Value>>,
}

impl Fake {
    pub(super) async fn start() -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fake = Arc::new(Fake {
            address: format!("http://{}", listener.local_addr().unwrap()),
            mood: Mood {
                lasts: 3600,
                ..Mood::default()
            }
            .into(),
            calls: Mutex::default(),
            sockets: Mutex::default(),
        });
        let web = Router::new()
            .route("/live/{endpoint}", axum::routing::get(live))
            .fallback(answer)
            .with_state(fake.clone());
        tokio::spawn(async move { axum::serve(listener, web).await });

        fake
    }

    pub(super) fn is(&self, change: impl FnOnce(&mut Mood)) {
        change(&mut lock(&self.mood));
    }

    /// A field of each call to a path.
    pub(super) fn to<T>(&self, path: &str, field: impl Fn(&Call) -> T) -> Vec<T> {
        lock(&self.calls)
            .iter()
            .filter(|call| call.path == path)
            .map(field)
            .collect()
    }

    pub(super) fn count(&self, path: &str) -> usize {
        self.to(path, |_| ()).len()
    }

    pub(super) fn tokens_at(&self, path: &str) -> Vec<String> {
        self.to(path, |call| call.headers["authorization"].to_str().unwrap().to_owned())
    }

    pub(super) fn connections(&self, endpoint: &str) -> usize {
        lock(&self.sockets)
            .iter()
            .filter(|one| one.endpoint == endpoint)
            .count()
    }

    /// The connection of an endpoint that came as number `n`, from 1.
    pub(super) async fn socket(&self, endpoint: &str, n: usize) -> Arc<FakeSocket> {
        until("connection to TradersPost", || self.connections(endpoint) >= n).await;

        lock(&self.sockets)
            .iter()
            .filter(|one| one.endpoint == endpoint)
            .nth(n - 1)
            .unwrap()
            .clone()
    }
}

impl FakeSocket {
    pub(super) fn say(&self, message: &Value) {
        let _ = self.say.send(Message::text(message.to_string()));
    }

    pub(super) fn close(&self, code: u16) {
        let reason = "".into();
        let _ = self.say.send(Message::Close(Some(CloseFrame { code, reason })));
    }

    pub(super) async fn over(&self) {
        super::soon("end of the connection to TradersPost", self.say.closed()).await;
    }

    /// The next command of a kind, with the id that it was `given`.
    pub(super) async fn next(&self, op: &str) -> Value {
        let mut asked = self.asked.lock().await;
        loop {
            let one = super::soon("command for TradersPost", asked.recv()).await.unwrap();
            if one["op"] == op {
                return one;
            }
        }
    }

    /// Whether nothing more was asked.
    pub(super) async fn is_quiet(&self) -> bool {
        self.asked.lock().await.try_recv().is_err()
    }
}

fn say(status: u16, body: impl Into<Body>) -> Response {
    let kind = if status < 400 {
        "application/json"
    } else {
        "application/problem+json"
    };

    Response::builder()
        .status(status)
        .header("Content-Type", kind)
        .body(body.into())
        .unwrap()
}

/// Ends the connection without an answer, and without the words of a panic.
fn no_answer() -> Response {
    std::panic::resume_unwind(Box::new(()))
}

async fn answer(State(fake): State<Arc<Fake>>, method: Method, uri: Uri, headers: HeaderMap, body: Bytes) -> Response {
    let form = Fields::read(&body);
    let renewal = form.get("grant_type") == "refresh_token";
    lock(&fake.calls).push(Call {
        method,
        path: uri.path().to_owned(),
        headers: headers.clone(),
        body: String::from_utf8(body.to_vec()).unwrap(),
    });
    let is_slow = renewal && lock(&fake.mood).slow;
    if is_slow {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut mood = lock(&fake.mood);
    let at = &fake.address;
    match uri.path() {
        "/.well-known/oauth-authorization-server" => say(
            200,
            json!({
                "issuer": at,
                "authorization_endpoint": format!("{at}/oauth/authorize"),
                "token_endpoint": format!("{at}/oauth/token"),
                "registration_endpoint": format!("{at}/oauth/register"),
                "revocation_endpoint": format!("{at}/oauth/revoke"),
            })
            .to_string(),
        ),
        "/oauth/register" => say(201, r#"{"client_id": "tp-app"}"#),
        "/oauth/revoke" => say(200, ""),
        path if mood.silent && (renewal || path != "/oauth/token") => no_answer(),
        "/oauth/token" => {
            if renewal && mood.busy {
                return say(429, r#"{"error": "temporarily_unavailable"}"#);
            }
            if renewal && !mood.refresh_tokens.remove(form.get("refresh_token")) {
                return say(400, r#"{"error": "invalid_grant"}"#);
            }
            mood.count += 1;
            let refresh = format!("refresh-{}", mood.count);
            mood.refresh_tokens.insert(refresh.clone());
            if mood.lost {
                return no_answer();
            }
            let access = format!("access-{}", mood.count);
            let set = json!({ "access_token": access, "refresh_token": refresh, "expires_in": mood.lasts, "scope": "read:account" });

            say(200, set.to_string())
        }
        _ if mood.closed || mood.refused.contains(bearer(&headers)) => {
            let code = if mood.closed { "unauthorized" } else { "invalid_token" };

            say(
                401,
                json!({ "type": "about:blank", "title": "Over", "status": 401, "code": code }).to_string(),
            )
        }
        "/v1/account" => say(200, ACCOUNT),
        super::SESSIONS if mood.odd => say(201, r#"{"ticket": "theirs"}"#),
        super::SESSIONS => {
            let to = |name: &str| json!({ "url": format!("{}/live/{name}", at.replace("http", "ws")), "ticket": bearer(&headers), "expires_at": "2099-01-01T00:00:00Z" });
            let limits = json!({ "max_connections": 2, "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 });
            let endpoints = json!({ "market": to("market"), "trading": to("trading"), "later": to("later") });
            let session = json!({ "subprotocol": "traderspost.v1", "endpoints": endpoints, "accounts": [], "extra": 1, "limits": limits });

            say(201, session.to_string())
        }
        path if path.ends_with("/orders") => say(201, r#"{"order": {"id": "o1"}}"#),
        _ => say(200, json!({ "asked": uri.to_string() }).to_string()),
    }
}

fn bearer(headers: &HeaderMap) -> &str {
    let value = headers.get("authorization").map(|value| value.to_str().unwrap());

    value.unwrap_or_default().trim_start_matches("Bearer ")
}

async fn live(
    State(fake): State<Arc<Fake>>,
    Path(endpoint): Path<String>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response {
    let token = bearer(&headers).to_owned();

    upgrade
        .protocols(["traderspost.v1"])
        .on_upgrade(|socket| serve(fake, endpoint, token, socket))
}

/// Answers each `subscribe`, unless its first symbol is `NOPE`.
async fn serve(fake: Arc<Fake>, endpoint: String, token: String, socket: WebSocket) {
    let (mut sink, mut stream) = socket.split();
    let (say, mut said) = mpsc::unbounded_channel();
    let (ask, asked) = mpsc::unbounded_channel();
    let one = Arc::new(FakeSocket {
        endpoint,
        token,
        say,
        asked: asked.into(),
    });
    one.say(&json!({
        "type": "hello", "protocol": "traderspost.stream.v1", "ts": "2026-01-01T00:00:00Z", "session_id": "theirs",
        "expires_at": "2099-01-01T00:00:00Z", "accounts": [], "sources": [], "news": "x",
        "limits": { "max_subscriptions": 25, "max_symbols": 100, "max_message_bytes": 16384 },
    }));
    lock(&fake.sockets).push(one.clone());
    let mut count = 0;
    loop {
        tokio::select! {
            Some(message) = said.recv() => {
                let over = matches!(message, Message::Close(_));
                if sink.send(message).await.is_err() || over {
                    return;
                }
            }
            message = stream.next() => {
                let Some(Ok(message)) = message else { return };
                let Ok(mut command) = serde_json::from_slice::<Value>(&message.into_data()) else { continue };
                let (op, id) = (command["op"].clone(), command["id"].clone());
                if op == "subscribe" && command["symbols"][0] == "NOPE" {
                    one.say(&json!({ "type": "error", "ts": "2026-01-01T00:00:00Z", "id": id, "code": "invalid_symbol", "message": "No such symbol." }));
                } else if op == "subscribe" {
                    count += 1;
                    let given = format!("theirs-{count}");
                    one.say(&json!({
                        "type": "subscribed", "ts": "2026-01-01T00:00:00Z", "id": id, "subscription_id": given, "channels": command["channels"],
                        "accounts": [], "sources": [],
                    }));
                    command["given"] = given.into();
                } else if op == "unsubscribe" {
                    one.say(&json!({ "type": "unsubscribed", "ts": "2026-01-01T00:00:00Z", "id": id, "subscription_id": command["subscription_id"] }));
                }
                let _ = ask.send(command);
            }
        }
    }
}
