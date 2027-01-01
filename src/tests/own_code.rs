//! Your own code, which runs in one process at a time.

use std::sync::Mutex;

use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use traderspost::streaming::{self, Endpoint, Subscription};

use super::*;
use crate::text::lock;
use crate::{OwnCode, async_trait};

/// Hears orders and prices.
struct Ears {
    heard: mpsc::UnboundedSender<String>,
    who: Mutex<Option<Person>>,
}

#[async_trait]
impl OwnCode for Ears {
    async fn start(&self, who: &Person) {
        who.subscribe(Endpoint::Trading, Subscription::orders());
        who.subscribe(Endpoint::Market, Subscription::quotes(["AAPL"]));
        *lock(&self.who) = Some(who.clone());
    }

    async fn happened(&self, _: &Person, message: streaming::Message, _: &CancellationToken) {
        if self.heard.send(message.kind().to_owned()).is_err() {
            std::panic::resume_unwind(Box::new("your code is wrong"));
        }
    }
}

fn ears() -> (Arc<Ears>, mpsc::UnboundedReceiver<String>) {
    let (heard, hears) = mpsc::unbounded_channel();

    (
        Arc::new(Ears {
            heard,
            who: Mutex::default(),
        }),
        hears,
    )
}

fn always(code: Arc<impl OwnCode>) -> impl FnOnce(&mut Config) {
    |with| {
        with.own_code = Some(code);
        with.always_on = true;
    }
}

fn order(subscription: &Value) -> Value {
    json!({
        "type": "order", "ts": "2026-01-01T00:00:00Z", "subscriptions": [subscription], "channel": "orders", "event": "filled",
        "seq": 1, "context": { "connection_account_id": "a", "mode": "paper" }, "data": {},
    })
}

async fn say_order(up: &FakeSocket) {
    up.say(&order(&up.next("subscribe").await["given"]));
}

#[tokio::test]
async fn it_hears_orders_and_prices_with_no_device() {
    let (code, mut hears) = ears();
    let app = start_with(always(code)).await;
    app.sign_in().await;
    say_order(&*app.socket("trading", 1).await).await;
    assert_eq!(soon("order", hears.recv()).await.unwrap(), "order");
    let up = app.socket("market", 1).await;
    let id = up.next("subscribe").await["given"].clone();
    up.say(
        &json!({ "type": "quote", "ts": "2026-01-01T00:00:00Z", "subscriptions": [id], "symbol": "AAPL", "data": {} }),
    );
    assert_eq!(soon("price", hears.recv()).await.unwrap(), "quote");
}

#[tokio::test]
async fn it_does_not_stop_the_server_and_hears_nothing_of_the_devices() {
    let (code, hears) = ears();
    drop(hears);
    let app = start_with(always(code)).await;
    let mut one = app.phone(&app.sign_in().await, "trading").await;
    let up = app.socket("trading", 1).await;
    say_order(&up).await;
    one.subscribe(json!({ "channels": ["orders"] })).await;
    say_order(&up).await;
    assert_eq!(one.next().await["type"], "order");
}

#[tokio::test]
async fn it_goes_on_after_the_connection_was_lost() {
    let (code, mut hears) = ears();
    let app = start_with(always(code)).await;
    app.sign_in().await;
    app.socket("trading", 1).await.close(1011);
    say_order(&*app.socket("trading", 2).await).await;
    assert_eq!(soon("order", hears.recv()).await.unwrap(), "order");
}

#[tokio::test]
async fn it_sleeps_when_no_client_is_connected() {
    let (code, mut hears) = ears();
    let times = Times {
        linger: Duration::from_millis(20),
        ..Times::default()
    };
    let app = process(&Fake::start().await, |with| with.own_code = Some(code.clone()), times).await;
    let token = app.sign_in().await;
    assert_eq!(app.get("/hello", &token).await, OK);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(app.connections("market") + app.connections("trading"), 0);
    for round in 1..=2 {
        // A client wakes it, and nobody signs in again.
        let one = app.phone(&token, "market").await;
        say_order(&*app.socket("trading", round).await).await;
        assert_eq!(soon("order", hears.recv()).await.unwrap(), "order");
        drop(one);
        for endpoint in ["market", "trading"] {
            app.socket(endpoint, round).await.over().await;
        }
        until("end of your own code", || app.relay.0.tasks.is_empty()).await;
    }
    assert_eq!(app.count("/oauth/token"), 1);
    // Nothing would hear what is subscribed to now.
    let who = lock(&code.who).clone().unwrap();
    who.subscribe(Endpoint::Trading, Subscription::orders());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(app.connections("trading"), 2);
}

#[tokio::test]
async fn it_goes_on_after_a_restart() {
    let (code, mut hears) = ears();
    let (fake, store) = (Fake::start().await, Arc::new(MemoryStore::new()));
    let times = Times {
        claim_every: Duration::from_millis(20),
        ..Times::default()
    };
    let shared = || {
        let (one, two) = (always(code.clone()), at(&store));
        |with: &mut Config| {
            one(with);
            two(with);
        }
    };
    let one = process(&fake, shared(), times).await;
    one.sign_in().await;
    fake.socket("trading", 1).await;
    // The second process waits while the first one runs the code, and takes over when that one ends.
    let _two = process(&fake, shared(), times).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fake.connections("trading"), 1);
    one.relay.stop().await;
    say_order(&*fake.socket("trading", 2).await).await;
    assert_eq!(soon("order", hears.recv()).await.unwrap(), "order");
    let _three = process(&fake, shared(), times).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(fake.connections("trading"), 2);
    assert_eq!(fake.count("/v1/account"), 1);
}

/// Takes its time to start, and so to stop.
struct Slow {
    name: &'static str,
    started: mpsc::UnboundedSender<&'static str>,
    go_on: Arc<Notify>,
}

#[async_trait]
impl OwnCode for Slow {
    async fn start(&self, _: &Person) {
        self.started.send(self.name).unwrap();
        if self.name == "one" {
            self.go_on.notified().await;
        }
    }

    async fn happened(&self, _: &Person, _: streaming::Message, _: &CancellationToken) {}
}

#[tokio::test]
async fn another_process_waits_for_code_that_is_slow_to_stop() {
    let (fake, store) = (Fake::start().await, Arc::new(MemoryStore::new()));
    let (started, mut starts) = mpsc::unbounded_channel();
    let go_on = Arc::new(Notify::new());
    let times = Times {
        claim_lasts: Duration::from_millis(100),
        claim_every: Duration::from_millis(20),
        ..Times::default()
    };
    let shared = |name| {
        let code = Arc::new(Slow {
            name,
            started: started.clone(),
            go_on: go_on.clone(),
        });
        let (one, two) = (always(code), at(&store));
        |with: &mut Config| {
            one(with);
            two(with);
        }
    };
    let one = process(&fake, shared("one"), times).await;
    one.sign_in().await;
    assert_eq!(soon("start", starts.recv()).await, Some("one"));
    let _two = process(&fake, shared("two"), times).await; // which finds the person in the store
    let relay = one.relay.clone();
    let stopping = tokio::spawn(async move { relay.stop().await });
    let both = tokio::time::timeout(Duration::from_millis(400), starts.recv()).await;
    assert!(both.is_err(), "both run at the same time");
    go_on.notify_one();
    assert_eq!(soon("start", starts.recv()).await, Some("two"));
    soon("end", stopping).await.unwrap();
}
