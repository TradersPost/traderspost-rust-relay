//! The sign-in and the calls.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::http::StatusCode;
use futures_util::future::join_all;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;
use crate::calls::{LARGEST_CALL, http};
use crate::config::{Change, Changes};
use crate::{async_trait, text::lock};

#[tokio::test]
async fn the_client_gets_a_token_of_this_server_and_never_one_of_traderspost() {
    let app = start().await;
    let back = app.come_back("code", "tp-code").await;
    assert!(back.to().starts_with(&format!("{CLIENT}?")));
    assert_eq!(back.query("state"), "mine");
    assert_eq!(back.query("iss"), app.relay.0.config.address);
    let taken = app.take(&back.query("code"), &verifier()).await;
    assert!(!taken.text().contains("access-1") && !taken.text().contains("refresh"));

    let token = app.sign_in().await;
    assert_eq!(app.call("GET", "/v1/account", &token, "").await.text(), ACCOUNT);
    assert_eq!(
        app.call("GET", "/hello", &token, "").await.json(),
        json!({ "hello": "Test account" })
    );
    // Once more to learn who it is.
    assert_eq!(app.tokens_at("/v1/account"), ["Bearer access-2"; 3]);
}

#[tokio::test]
async fn a_sign_in_only_goes_back_to_the_client() {
    let app = start().await;
    for address in [
        "https://evil.test/",
        "com.example.app://other",
        "http://localhost.evil.test/",
        "http://localhost/x",
        "",
    ] {
        assert_eq!(app.ask(address, "").await.status, 400, "{address}");
    }
    assert_eq!(app.ask("http://localhost:8081", "").await.status, 302);
}

#[tokio::test]
async fn it_never_asks_for_real_money() {
    let app = start().await;
    let asked = app
        .ask(CLIENT, "read:account write:trading:live write:trading:paper")
        .await;
    assert_eq!(asked.query("scope"), "read:account write:trading:paper");
}

#[tokio::test]
async fn a_code_works_once_and_only_for_who_asked() {
    let app = start().await;
    let code = app.come_back("code", "tp-code").await.query("code");
    assert_eq!(
        app.take(&code, &"w".repeat(43)).await.json(),
        json!({ "error": "invalid_grant" })
    );
    let code = app.come_back("code", "tp-code").await.query("code");
    assert_eq!(app.take(&code, &verifier()).await.status, OK);
    assert_eq!(app.take(&code, &verifier()).await.status, 400);
}

#[tokio::test]
async fn the_person_can_say_no() {
    let app = start().await;
    assert_eq!(
        app.come_back("error", "access_denied").await.query("error"),
        "access_denied"
    );
    assert_eq!(app.get("/oauth/back?state=invented&code=x", "").await, 400);
}

#[tokio::test]
async fn only_allowed_calls_are_passed_on() {
    let app = start().await;
    assert_eq!(app.get("/v1/account", "").await, 401);
    assert_eq!(app.get("/hello", "invented").await, 401);
    let token = app.sign_in().await;
    let path = "/v1/connection-accounts/abc/positions/BTC%2FUSD?cursor=a%2Fb&limit=5";
    assert_eq!(app.call("GET", path, &token, "").await.json(), json!({ "asked": path }));
    let before = lock(&app.calls).len();
    assert_eq!(
        app.call("POST", "/v1/connection-accounts/abc/orders", &token, "")
            .await
            .status,
        403
    );
    assert_eq!(app.call("DELETE", "/v1/strategies/abc", &token, "").await.status, 403);
    for path in [
        "/v1/%2e%2e/oauth/token",
        "/v1//evil",
        "/v1/../oauth/token",
        "/v1/a/../account",
        "/v1/a%2E/b",
    ] {
        assert_eq!(app.get(path, &token).await, 403, "{path}");
    }
    assert_eq!(app.get("/oauth/../v1/account", &token).await, 404);
    assert_eq!(lock(&app.calls).len(), before);
}

#[test]
fn an_allowed_call_has_a_path_that_says_no_more_than_it_means() {
    let orders = Allow::new("POST", "/v1/connection-accounts/*/orders");
    for (path, is) in [
        ("/v1/connection-accounts/a/orders", true),
        ("/v1/connection-accounts/a/orders/b", false),
        ("/v1/connection-accounts/a/b/orders", false),
        ("/v1/connection-accounts/orders", false),
    ] {
        assert_eq!(orders.matches(&axum::http::Method::POST, path), is, "{path}");
    }
    for wrong in ["/v1/**/orders", "/oauth/token", "**"] {
        let config = Config {
            allowed: vec![Allow::new("GET", wrong)],
            ..Config::default()
        };
        assert!(config.check().is_err(), "{wrong}");
    }
}

#[tokio::test]
async fn a_path_that_leads_elsewhere_is_refused_whatever_is_allowed() {
    let app = start_with(|with| {
        for path in ["/v1/connection-accounts/*/orders", "/v1/**"] {
            with.allowed.push(Allow::new("POST", path));
        }
    })
    .await;
    let token = app.sign_in().await;
    for part in [
        "..",
        ".",
        "%2e%2E",
        ".%2e",
        "a%2F..%2Fb",
        "a%2f..",
        "..%2Fa",
        "%2F..",
        "a%5C..%5cb",
        "%5c.",
        "a%2F.",
        "a%2Eb",
    ] {
        let path = format!("/v1/connection-accounts/{part}/orders");
        assert_eq!(app.call("POST", &path, &token, "{}").await.status, 403, "{path}");
        assert!(crate::config::leads_elsewhere(&path), "{path}");
    }
    assert_eq!(app.count("/v1/connection-accounts/../orders"), 0);
    for part in ["BTC%2FUSD", "a..b", "BRK.B", "a."] {
        let path = format!("/v1/connection-accounts/{part}/orders");
        assert_eq!(app.call("POST", &path, &token, "{}").await.status, 201, "{path}");
    }
}

fn orders(with: &mut Config) {
    with.allowed.push(Allow::new("POST", "/v1/orders"));
}

#[tokio::test]
async fn a_call_is_sent_once_even_without_an_answer() {
    let app = start_with(orders).await;
    let token = app.sign_in().await;
    app.is(|mood| mood.silent = true);
    let answer = app.call("POST", "/v1/orders", &token, r#"{"symbol": "AAPL"}"#).await;
    assert_eq!((answer.status, &answer.json()["code"]), (504, &json!("no_answer")));
    let sent = app.to("/v1/orders", |call| {
        (
            call.method.to_string(),
            call.headers["idempotency-key"].clone(),
            call.body.clone(),
        )
    });
    assert_eq!(
        sent,
        [(
            "POST".to_owned(),
            "one".parse().unwrap(),
            r#"{"symbol": "AAPL"}"#.to_owned()
        )]
    );
}

/// Also when the connection was used before, and ends after it took the call.
#[tokio::test]
async fn the_http_client_never_sends_a_call_again() {
    for method in ["GET", "POST"] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut calls = 0;
            while let Ok(Ok((mut socket, _))) =
                tokio::time::timeout(Duration::from_millis(300), listener.accept()).await
            {
                let mut buffer = [0; 4096];
                while socket.read(&mut buffer).await.is_ok_and(|read| read > 0) {
                    calls += 1;
                    if calls > 1 {
                        break;
                    }
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                        .await
                        .unwrap();
                }
            }

            calls
        });
        let client = http().unwrap();
        client.get(&address).send().await.unwrap().bytes().await.unwrap();
        let again = client
            .request(method.parse().unwrap(), &address)
            .header("Idempotency-Key", "one");
        assert!(again.send().await.is_err());
        assert_eq!(server.await.unwrap(), 2, "{method}");
    }
}

#[tokio::test]
async fn calls_that_come_together_share_one_renewal() {
    let app = start().await;
    app.is(|mood| mood.lasts = 30);
    let token = app.sign_in().await;
    app.is(|mood| mood.lasts = 3600);
    let together = join_all((0..5).map(|_| app.get("/v1/account", &token))).await;
    assert_eq!(together, [OK; 5]);
    assert_eq!(app.count("/oauth/token"), 2);
    assert_eq!(app.tokens_at("/v1/account"), ["Bearer access-2"; 5]);
}

#[tokio::test]
async fn a_renewal_goes_on_when_the_caller_gives_up() {
    let app = start().await;
    app.is(|mood| (mood.lasts, mood.slow) = (30, true));
    let token = app.sign_in().await;
    app.is(|mood| mood.lasts = 3600);
    tokio::select! {
        _ = app.get("/v1/account", &token) => panic!("it did not give up"),
        () = until("renewal", || app.count("/oauth/token") == 2) => {}
    }
    assert_eq!(app.get("/v1/account", &token).await, OK);
    assert_eq!(app.count("/oauth/token"), 2);
}

#[tokio::test]
async fn nobody_is_signed_out_while_traderspost_is_down() {
    let app = start().await;
    app.is(|mood| mood.lasts = 30);
    let token = app.sign_in().await;
    app.is(|mood| mood.silent = true);
    assert_eq!(app.get("/v1/account", &token).await, 503);
    assert_eq!(app.get("/hello", &token).await, 503);
    assert_eq!(app.count("/v1/account"), 0);
    app.is(|mood| mood.silent = false);
    assert_eq!(app.get("/v1/account", &token).await, OK);
}

#[tokio::test]
async fn a_sign_in_ends_when_the_new_tokens_were_lost() {
    let app = start().await;
    app.is(|mood| mood.lasts = 30);
    let token = app.sign_in().await;
    app.is(|mood| mood.lost = true);
    assert_eq!(app.get("/v1/account", &token).await, 503);
    app.is(|mood| mood.lost = false);
    assert_eq!(app.get("/v1/account", &token).await, 401);
    assert_eq!(app.get("/hello", &token).await, 401);
    assert_eq!(app.count("/oauth/token"), 3);
}

#[tokio::test]
async fn a_call_can_be_too_large() {
    let app = start().await;
    let token = app.sign_in().await;
    let answer = app.call("POST", SESSIONS, &token, "x".repeat(LARGEST_CALL + 1)).await;
    assert_eq!((answer.status, &answer.json()["code"]), (413, &json!("too_large")));
    assert_eq!(app.count(SESSIONS), 0);
}

#[tokio::test]
async fn a_refused_renewal_is_a_401() {
    for path in ["/hello", "/v1/account"] {
        let app = start().await;
        app.is(|mood| mood.lasts = 30);
        let token = app.sign_in().await;
        app.is(|mood| mood.refresh_tokens.clear());
        assert_eq!(app.get(path, &token).await, 401);
        assert_eq!(app.count("/v1/account"), 0);
    }
}

#[tokio::test]
async fn a_refresh_token_that_was_not_spent_is_kept() {
    let app = start().await;
    app.is(|mood| (mood.lasts, mood.busy) = (30, true));
    let token = app.sign_in().await;
    assert_eq!(app.get("/v1/account", &token).await, 503);
    app.is(|mood| mood.busy = false);
    assert_eq!(app.get("/v1/account", &token).await, OK);
}

#[tokio::test]
async fn signing_out_ends_it_at_traderspost_too() {
    let app = start().await;
    let token = app.sign_in().await;
    assert_eq!(app.sign_out(&token).await, OK);
    assert!(app.to("/oauth/revoke", |call| call.body.contains("refresh-1"))[0]);
    assert_eq!(app.get("/v1/account", &token).await, 401);
}

#[tokio::test]
async fn what_traderspost_refuses_is_refused_here_too() {
    let app = start().await;
    let token = app.sign_in().await;
    app.is(|mood| mood.closed = true);
    for path in ["/hello", "/v1/account"] {
        let answer = app.call("GET", path, &token, "").await;
        assert_eq!(answer.status, 401);
        assert_eq!(answer.headers["content-type"], "application/problem+json");
    }
}

#[tokio::test]
async fn it_registers_again_before_traderspost_forgets_it() {
    let store = Arc::new(MemoryStore::new());
    let app = start_at(&Fake::start().await, &store).await;
    app.sign_in().await;
    app.sign_in().await;
    assert_eq!(app.count("/oauth/register"), 1);
    let days = |days: u64| SystemTime::now() + Duration::from_secs(days * 24 * 3600);
    let at = app.relay.0.registered_at();
    let ends = lock(&store.values)[&at].1;
    assert!(ends > days(28) && ends <= days(29));
    lock(&store.values).get_mut(&at).unwrap().1 = SystemTime::now();
    app.sign_in().await;
    assert_eq!(app.count("/oauth/register"), 2);
}

#[tokio::test]
async fn the_page_of_the_client_may_ask() {
    let app = start().await;
    let ask = Request::builder()
        .method("OPTIONS")
        .uri("/v1/orders")
        .header("Origin", "https://app.test")
        .header("Access-Control-Request-Method", "POST")
        .header("Access-Control-Request-Headers", "authorization,x-new")
        .body(Body::empty())
        .unwrap();
    let may = app.web.clone().oneshot(ask).await.unwrap();
    assert_eq!(may.status(), OK);
    assert_eq!(may.headers()["access-control-allow-origin"], "*");
    assert_eq!(may.headers()["access-control-allow-headers"], "authorization,x-new");
}

struct Careful(Mutex<Vec<u16>>);

#[async_trait]
impl Changes for Careful {
    async fn before(&self, change: &mut Change) -> Result<(), Refused> {
        let text = String::from_utf8_lossy(&change.body).into_owned();
        if text.contains("GME") {
            return Err(Refused::new(
                StatusCode::FORBIDDEN,
                "not_this_one",
                "This app does not trade it.",
            ));
        }
        change.body = text.replacen("100", "10", 1).into();

        Ok(())
    }

    async fn after(&self, change: &Change, status: StatusCode, answer: &[u8]) {
        assert!(change.who.name() == "Test account" && !answer.is_empty());
        lock(&self.0).push(status.as_u16());
    }
}

#[tokio::test]
async fn your_own_code_can_change_or_refuse_an_order() {
    let careful = Arc::new(Careful(Mutex::default()));
    let changes = careful.clone();
    let app = start_with(|with| {
        orders(with);
        with.changes = Some(changes);
    })
    .await;
    let token = app.sign_in().await;
    assert_eq!(
        app.call("POST", "/v1/orders", &token, r#"{"symbol": "GME"}"#)
            .await
            .status,
        403
    );
    assert_eq!(
        app.call("POST", "/v1/orders", &token, r#"{"symbol": "AAPL", "quantity": "100"}"#)
            .await
            .status,
        201
    );
    assert_eq!(
        app.to("/v1/orders", |call| call.body.clone()),
        [r#"{"symbol": "AAPL", "quantity": "10"}"#]
    );
    assert_eq!(*lock(&careful.0), [201]);
}
