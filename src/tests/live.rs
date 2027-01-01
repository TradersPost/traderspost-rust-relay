//! The live data of the devices.

use super::*;
use crate::text::lock;

fn order(subscription: &Value) -> Value {
    json!({
        "type": "order", "ts": "2026-01-01T00:00:00Z", "subscriptions": [subscription], "channel": "orders", "event": "filled",
        "seq": 70, "context": { "connection_account_id": "a", "mode": "paper" }, "data": {}, "later": { "b": 1.10, "a": 2 },
    })
}

fn quotes(symbol: &str) -> Value {
    json!({ "channels": ["quotes"], "symbols": [symbol], "later": true })
}

fn orders() -> Value {
    json!({ "channels": ["orders"] })
}

async fn two_phones(app: &Process, endpoint: &str) -> (Phone, Phone) {
    (
        app.phone(&app.sign_in().await, endpoint).await,
        app.phone(&app.sign_in().await, endpoint).await,
    )
}

/// How many devices are connected.
fn devices(app: &Process) -> usize {
    lock(&app.relay.0.people)
        .values()
        .map(|member| lock(&member.state).devices)
        .sum()
}

#[tokio::test]
async fn devices_share_one_connection_and_get_only_their_own() {
    let app = start().await;
    let (mut one, mut two) = two_phones(&app, "market").await;
    let first = one.subscribe(quotes("AAPL")).await;
    let second = two.subscribe(quotes("MSFT")).await;
    let up = app.socket("market", 1).await;
    let aapl = up.next("subscribe").await;
    let msft = up.next("subscribe").await["given"].clone();
    assert_eq!((&aapl["symbols"], &aapl["later"]), (&json!(["AAPL"]), &json!(true)));
    let aapl = &aapl["given"];
    up.say(&json!({ "type": "quote", "subscriptions": [msft], "data": "msft" }));
    up.say(&json!({ "type": "quote", "subscriptions": [aapl], "data": "aapl" }));
    up.say(&json!({ "type": "quote", "subscriptions": [aapl, msft], "data": "both" }));
    for (phone, id, wanted) in [
        (&mut one, first, ["aapl", "both"]),
        (&mut two, second, ["msft", "both"]),
    ] {
        for data in wanted {
            assert_eq!(
                phone.next().await,
                json!({ "type": "quote", "subscriptions": [id], "data": data })
            );
        }
    }
    assert_eq!(app.connections("market"), 1);
}

#[tokio::test]
async fn a_device_gets_numbers_without_the_gaps_of_others() {
    let app = start().await;
    let (mut one, mut two) = two_phones(&app, "trading").await;
    one.subscribe(orders()).await;
    two.subscribe(orders()).await;
    let up = app.socket("trading", 1).await;
    let (first, second) = (
        up.next("subscribe").await["given"].clone(),
        up.next("subscribe").await["given"].clone(),
    );
    for id in [&first, &second, &first] {
        up.say(&order(id));
    }
    let got = one.next().await;
    assert_eq!((&got["seq"], &got["later"]), (&json!(1), &json!({ "b": 1.10, "a": 2 })));
    assert_eq!(one.next().await["seq"], 2);
    assert_eq!(two.next().await["seq"], 1);
}

#[tokio::test]
async fn a_resync_brings_a_snapshot_to_that_device_alone() {
    let app = start().await;
    let mut one = app.phone(&app.sign_in().await, "trading").await;
    let id = one.subscribe(orders()).await;
    let up = app.socket("trading", 1).await;
    let before = up.next("subscribe").await["given"].clone();
    one.ask(json!({ "op": "resync", "id": "r", "subscription_id": id }))
        .await;
    assert_eq!(up.next("unsubscribe").await["subscription_id"], before);
    let again = up.next("subscribe").await["given"].clone();
    up.say(&json!({
        "type": "snapshot", "subscriptions": [again], "context": { "connection_account_id": "a" }, "channel": "orders",
        "reason": "subscribe", "seq": 9, "part": 1, "parts": 1, "data": { "orders": [] },
    }));
    let got = one.next().await;
    assert_eq!(
        (&got["reason"], &got["subscriptions"]),
        (&json!("client_requested"), &json!([id]))
    );
    one.ask(json!({ "op": "resync", "id": "r2", "subscription_id": id }))
        .await;
    assert_eq!(one.next().await["code"], "rate_limited");
    one.ask(json!({ "op": "resync", "id": "r3", "subscription_id": "sub-9" }))
        .await;
    assert_eq!(one.next().await["code"], "not_found");
}

#[tokio::test]
async fn a_device_can_end_a_subscription() {
    let app = start().await;
    let mut one = app.phone(&app.sign_in().await, "market").await;
    let id = one.subscribe(quotes("AAPL")).await;
    one.ask(json!({ "op": "unsubscribe", "id": "u", "subscription_id": id }))
        .await;
    let got = one.next().await;
    assert_eq!(
        (&got["type"], &got["id"], &got["subscription_id"]),
        (&json!("unsubscribed"), &json!("u"), &id)
    );
    let up = app.socket("market", 1).await;
    assert_eq!(up.next("unsubscribe").await["subscription_id"], "theirs-1");
    one.ask(json!({ "op": "unsubscribe", "id": "u", "subscription_id": id }))
        .await;
    assert_eq!(one.next().await["code"], "not_found");
    one.ask(json!({ "op": "ping", "id": 7 })).await;
    let got = one.next().await;
    assert_eq!((&got["type"], &got["id"]), (&json!("pong"), &json!(7)));
}

#[tokio::test]
async fn a_refused_subscription_is_told_and_the_connection_stays() {
    let app = start().await;
    let mut one = app.phone(&app.sign_in().await, "market").await;
    one.ask(json!({ "op": "subscribe", "id": "mine", "channels": ["quotes"], "symbols": ["NOPE"] }))
        .await;
    let got = one.next().await;
    assert_eq!(
        (&got["type"], &got["id"], &got["code"]),
        (&json!("error"), &json!("mine"), &json!("invalid_symbol"))
    );
    one.subscribe(quotes("AAPL")).await;
    assert_eq!(app.connections("market"), 1);
}

#[tokio::test]
async fn a_lost_connection_to_traderspost_disconnects_the_devices() {
    let app = start().await;
    let token = app.sign_in().await;
    let mut one = app.phone(&token, "trading").await;
    one.subscribe(orders()).await;
    app.socket("trading", 1).await.close(1011);
    let goodbye = one.next().await;
    assert_eq!(
        (&goodbye["type"], &goodbye["reconnect_after_ms"]),
        (&json!("goodbye"), &json!(1000))
    );
    assert_eq!(one.closed().await, 4503);
    let mut again = app.phone(&token, "trading").await;
    again.subscribe(orders()).await;
    let up = app.socket("trading", 2).await;
    up.say(&order(&up.next("subscribe").await["given"]));
    assert_eq!(again.next().await["type"], "order");
    assert!(
        up.is_quiet().await,
        "what the device from before asked for was asked again"
    );
}

#[tokio::test]
async fn signing_out_ends_the_live_data_of_that_device_alone() {
    let app = start().await;
    let (leaves, stays) = (app.sign_in().await, app.sign_in().await);
    let (mut one, mut two) = (app.phone(&leaves, "market").await, app.phone(&stays, "market").await);
    two.subscribe(quotes("AAPL")).await;
    let waiting = app.open(&leaves).await;
    app.sign_out(&leaves).await;
    assert_eq!(one.closed().await, 4403);
    assert!(Phone::dial(&waiting["market"]).await.is_err());
    let up = app.socket("market", 1).await;
    up.say(&json!({ "type": "quote", "subscriptions": [up.next("subscribe").await["given"]] }));
    assert_eq!(two.next().await["type"], "quote");
}

#[tokio::test]
async fn the_others_go_on_with_a_token_that_still_works() {
    let app = start().await;
    let (goes, stays) = (app.sign_in().await, app.sign_in().await);
    let _gone = app.phone(&goes, "market").await;
    let mut two = app.phone(&stays, "market").await;
    let up = app.socket("market", 1).await;
    app.is(|mood| mood.refused = [up.token.clone()].into());
    up.close(4403);
    assert_eq!(two.closed().await, 4503);
    app.phone(&stays, "market").await.subscribe(quotes("AAPL")).await;
    assert_ne!(app.socket("market", 2).await.token, up.token);
}

#[tokio::test]
async fn a_ticket_works_once_and_only_for_its_endpoint() {
    let app = start().await;
    let endpoints = app.open(&app.sign_in().await).await;
    let wrong = json!({ "url": endpoints["trading"]["url"], "ticket": endpoints["market"]["ticket"] });
    assert!(Phone::dial(&wrong).await.is_err());
    let _open = Phone::dial(&endpoints["trading"]).await.unwrap();
    assert!(Phone::dial(&endpoints["trading"]).await.is_err());
}

#[tokio::test]
async fn a_device_renews_with_its_own_ticket_only() {
    let app = start().await;
    let (mine, other) = (app.sign_in().await, app.sign_in().await);
    let mut one = app.phone(&mine, "market").await;
    for (token, answer) in [(&other, "error"), (&mine, "reauthorized")] {
        let ticket = app.open(token).await["market"]["ticket"].clone();
        one.ask(json!({ "op": "reauthorize", "id": "r", "ticket": ticket }))
            .await;
        assert_eq!(one.next().await["type"], answer);
    }
}

#[tokio::test]
async fn the_client_never_gets_a_ticket_or_an_address_of_traderspost() {
    let app = start().await;
    let token = app.sign_in().await;
    let got = app.call("POST", SESSIONS, &token, "{}").await;
    assert!(
        !got.text().contains("access-") && !got.text().contains(&app.address[7..]),
        "{}",
        got.text()
    );
    assert_eq!(got.json()["extra"], 1); // what this server does not know goes on
    app.is(|mood| mood.odd = true);
    let got = app.call("POST", SESSIONS, &token, "{}").await;
    assert!(got.status == 502 && !got.text().contains("theirs"));
}

#[tokio::test]
async fn a_device_that_does_not_read_is_dropped_and_holds_up_nobody() {
    let app = start().await;
    let (mut slow, mut quick) = two_phones(&app, "market").await;
    let up = app.socket("market", 1).await;
    slow.subscribe(quotes("AAPL")).await;
    let loud = up.next("subscribe").await["given"].clone();
    quick.subscribe(quotes("MSFT")).await;
    let quiet = up.next("subscribe").await["given"].clone();
    let much = json!({ "type": "quote", "subscriptions": [loud], "data": "x".repeat(10_000) });
    (0..3000).for_each(|_| up.say(&much));
    up.say(&json!({ "type": "quote", "subscriptions": [quiet], "data": 1 }));
    assert_eq!(quick.next().await["data"], 1);
    until("end of the slow device", || devices(&app) == 1).await;
}

#[tokio::test]
async fn a_client_that_comes_back_soon_finds_the_same_connection() {
    let app = start().await;
    let token = app.sign_in().await;
    drop(app.phone(&token, "market").await);
    until("end of the device", || devices(&app) == 0).await;
    app.phone(&token, "market").await.subscribe(quotes("AAPL")).await;
    assert_eq!(app.connections("market"), 1);
}

#[tokio::test]
async fn a_device_that_says_what_is_not_json_is_disconnected() {
    let app = start().await;
    let mut one = app.phone(&app.sign_in().await, "market").await;
    one.0.send(Message::text("what")).await.unwrap();
    assert_eq!(one.closed().await, 4400);
}

#[tokio::test]
async fn stopping_tells_the_devices_to_come_back() {
    let app = start().await;
    let mut one = app.phone(&app.sign_in().await, "market").await;
    let (code, ()) = tokio::join!(one.closed(), soon("end", app.relay.stop()));
    assert_eq!(code, 4503);
}
