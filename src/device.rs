//! The connection of a device.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};

use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocket};
use futures_util::stream::{SplitSink, SplitStream};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep_until, timeout};
use tokio_util::sync::CancellationToken;
use traderspost::streaming::Endpoint;

use crate::line::{Line, Resync};
use crate::people::Person;
use crate::relay::Hub;
use crate::sessions::{CHECK_EVERY, Session};
use crate::text::time;

/// A device shows this often that it may still see the account: TradersPost is asked with the token of that device.
pub(crate) const LASTS: Duration = Duration::from_secs(15 * 60);
/// A device pings every 20 seconds or so.
const SILENT: Duration = Duration::from_secs(75);
/// How long a device waits for the connection to TradersPost.
const HELLO: Duration = Duration::from_secs(10);
/// What a device may be behind before it is cut off. It then connects again and gets a snapshot.
const BEHIND: usize = 1024;
const SLOWEST_WRITE: Duration = Duration::from_secs(10);
/// How long a device has to hear that it is over.
const PARTING: Duration = Duration::from_secs(1);

/// Why a device is disconnected: a close code of the stream of TradersPost, and its reason.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Why {
    pub(crate) code: u16,
    reason: &'static str,
}

const fn why(code: u16, reason: &'static str) -> Why {
    Why { code, reason }
}

const CLOSED: Why = why(1000, "");
const PROTOCOL: Why = why(4400, "protocol_error");
const SESSION_ENDED: Why = why(4401, "session_expired");
pub(crate) const ENDED_ACCESS: Why = why(4403, "access_removed");
pub(crate) const IDLE: Why = why(4410, "idle");
pub(crate) const RESTART: Why = why(4503, "going_away");
const SLOW: Why = why(4509, "slow_consumer");

pub(crate) struct Device {
    pub(crate) id: u64,
    pub(crate) who: Arc<Session>,
    unsent: mpsc::Sender<Utf8Bytes>,
    ended: CancellationToken,
    why: OnceLock<Why>,
}

pub(crate) async fn serve(hub: Arc<Hub>, who: Arc<Session>, person: Person, endpoint: Endpoint, socket: WebSocket) {
    let (sink, mut stream) = socket.split();
    let (unsent, queue) = mpsc::channel(BEHIND);
    let device = Arc::new(Device {
        id: hub.number(),
        who,
        unsent,
        ended: CancellationToken::new(),
        why: OnceLock::new(),
    });
    let serving = async {
        let Some(line) = person.0.arrived(&device, endpoint) else {
            device.end(ENDED_ACCESS); // it ended since the device asked

            return;
        };
        tokio::select! {
            () = device.ended.cancelled() => {}
            () = hub.stop.cancelled() => device.end(RESTART),
            () = device.check(&hub) => {}
            () = device.listen(&hub, &line, &mut stream) => {}
        }
        device.end(CLOSED);
        person.0.device_left(&line, &device);
    };
    tokio::join!(serving, device.write_all(sink, queue));
    // Until the device closes too. Otherwise what was said last can be lost on its way.
    let _ = timeout(PARTING, async { while let Some(Ok(_)) = stream.next().await {} }).await;
}

impl Device {
    pub(crate) fn end(&self, why: Why) {
        if self.why.set(why).is_ok() {
            self.ended.cancel();
        }
    }

    /// Ends the device when its person signed out in another process.
    async fn check(&self, hub: &Hub) {
        loop {
            tokio::time::sleep(CHECK_EVERY).await;
            let _ = hub.find(&self.who.key, false).await; // which ends its live data when it is over
        }
    }

    // --- What the device asks ---------------------------------------------------------------------------------------------------------

    async fn listen(self: &Arc<Self>, hub: &Hub, line: &Line, stream: &mut SplitStream<WebSocket>) {
        if timeout(HELLO, line.greet(self)).await.is_err() {
            return self.end(RESTART);
        }
        let mut lasts = Instant::now() + LASTS;
        loop {
            let message = tokio::select! {
                () = sleep_until(lasts) => return self.end(SESSION_ENDED),
                message = timeout(SILENT, stream.next()) => message,
            };
            let text = match message {
                Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
                Ok(Some(Ok(message @ (Message::Text(_) | Message::Binary(_))))) => message.into_data(),
                _ => return, // it closed, is gone or has been silent for too long
            };
            let Ok(asked) = serde_json::from_slice::<Map<String, Value>>(&text) else {
                return self.end(PROTOCOL);
            };
            if asked.get("op").is_some_and(|op| op == "reauthorize") {
                if self.reauthorize(hub, line, &asked).await {
                    lasts = Instant::now() + LASTS;
                }
            } else {
                self.obey(line, asked);
            }
        }
    }

    fn obey(self: &Arc<Self>, line: &Line, asked: Map<String, Value>) {
        let text = |name: &str| asked.get(name).and_then(Value::as_str).unwrap_or_default();
        let (op, of) = (text("op"), text("subscription_id"));
        match op {
            "visibility" => {}
            "ping" => self.say("pong", &asked, json!({})),
            "subscribe" => line.ask(self, asked),
            "unsubscribe" if line.unsubscribe(self, of) => {
                self.say("unsubscribed", &asked, json!({ "subscription_id": of }));
            }
            "unsubscribe" => self.refuse(&asked, "not_found", "There is no such subscription."),
            "resync" => match line.resync(self, of) {
                Resync::Asked => {}
                Resync::Unknown => self.refuse(&asked, "not_found", "There is no such subscription."),
                Resync::TooSoon => self.refuse(&asked, "rate_limited", "Wait 5 seconds between two of these."),
            },
            _ => self.refuse(&asked, "invalid_command", "This server does not know this command."),
        }
    }

    /// Says whether the device showed that it is still signed in.
    async fn reauthorize(&self, hub: &Hub, line: &Line, asked: &Map<String, Value>) -> bool {
        let ticket = asked.get("ticket").and_then(Value::as_str).unwrap_or_default();
        let who = hub.take_ticket(ticket, line.endpoint).await.unwrap_or_else(|failed| {
            tracing::warn!("A device could not show that it is still signed in: {failed}");

            None
        });
        let is_mine = who.is_some_and(|who| Arc::ptr_eq(&who, &self.who));
        if is_mine {
            let ends = time(SystemTime::now() + LASTS);
            self.say("reauthorized", asked, json!({ "expires_at": ends }));
        } else {
            self.refuse(asked, "invalid_ticket", "Open a new streaming session.");
        }

        is_mine
    }

    // --- What the device gets ---------------------------------------------------------------------------------------------------------

    fn say(&self, kind: &str, to: &Map<String, Value>, mut frame: Value) {
        frame["type"] = kind.into();
        frame["ts"] = time(SystemTime::now()).into();
        if let Some(id) = to.get("id") {
            frame["id"] = id.clone();
        }
        self.write(&frame);
    }

    fn refuse(&self, to: &Map<String, Value>, code: &str, message: &str) {
        self.say("error", to, json!({ "code": code, "message": message }));
    }

    /// It never waits: one slow device must not hold up the others.
    pub(crate) fn write(&self, frame: &impl Serialize) {
        let text = serde_json::to_string(frame).expect("what is given here can always be written");
        if self.unsent.try_send(text.into()).is_err() {
            self.end(SLOW);
        }
    }

    async fn write_all(&self, mut sink: SplitSink<WebSocket, Message>, mut queue: mpsc::Receiver<Utf8Bytes>) {
        let writing = async {
            while let Some(text) = queue.recv().await {
                match timeout(SLOWEST_WRITE, sink.send(Message::Text(text))).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => return self.end(CLOSED), // the device is gone
                    Err(_) => return self.end(SLOW),
                }
            }
        };
        self.ended.run_until_cancelled(writing).await;
        let why = self.why.get().copied().unwrap_or(CLOSED);
        let _ = timeout(PARTING, part(&mut sink, why)).await; // it may not listen any more
    }
}

/// Says why before it closes, as TradersPost does.
async fn part(sink: &mut SplitSink<WebSocket, Message>, why: Why) -> Result<(), axum::Error> {
    if why != CLOSED {
        let mut goodbye = json!({ "type": "goodbye", "ts": time(SystemTime::now()), "reason": why.reason });
        if why == RESTART {
            goodbye["reconnect_after_ms"] = 1000.into();
        }
        sink.send(Message::Text(goodbye.to_string().into())).await?;
    }
    let close = CloseFrame {
        code: why.code,
        reason: why.reason.into(),
    };

    sink.send(Message::Close(Some(close))).await
}
