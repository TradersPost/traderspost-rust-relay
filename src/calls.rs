//! The calls. An allowed one is sent to TradersPost, once. It is never repeated: an order without an answer may have reached the broker.

use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{FromRequest, Request, State};
use axum::http::{HeaderMap, HeaderName, Method, StatusCode, header};
use axum::response::Response;
use traderspost::reqwest;

use crate::config::{Change, Changes};
use crate::own_code::guard;
use crate::refused::Refused;
use crate::relay::{Hub, Relay};
use crate::sessions::Session;

/// How long a call may take.
pub(crate) const REQUEST: Duration = Duration::from_secs(30);
pub(crate) const LARGEST_CALL: usize = 1 << 20;

const SENT_ON: [HeaderName; 3] = [
    header::ACCEPT,
    header::CONTENT_TYPE,
    HeaderName::from_static("idempotency-key"),
];
const SENT_BACK: [HeaderName; 3] = [
    header::CONTENT_TYPE,
    header::RETRY_AFTER,
    HeaderName::from_static("x-request-id"),
];

/// What TradersPost answered.
struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

pub(crate) async fn pass_on(State(Relay(hub)): State<Relay>, request: Request) -> Result<Response, Refused> {
    let who = hub.session(request.headers()).await?;
    let (method, uri) = (request.method().clone(), request.uri().clone());
    let path = uri.path();
    if !hub.config.allowed.iter().any(|one| one.matches(&method, path)) {
        return Err(Refused::known(
            StatusCode::FORBIDDEN,
            "not_allowed_here",
            "The server of this app does not pass on this call.",
        ));
    }
    let headers = only(&SENT_ON, request.headers());
    let mut body = Bytes::from_request(request, &())
        .await
        .map_err(|no| match no.status() {
            StatusCode::PAYLOAD_TOO_LARGE => {
                Refused::known(StatusCode::PAYLOAD_TOO_LARGE, "too_large", "The call is too large.")
            }
            _ => Refused::invalid("The call did not arrive whole."),
        })?;
    // Opening live data changes nothing, and is not for your own code.
    let opening = method == Method::POST && path == "/v1/streaming/sessions";
    let mut change: Option<(&Arc<dyn Changes>, Change)> = None;
    if let Some(changes) = &hub.config.changes
        && method != Method::GET
        && !opening
    {
        let mut one = Change {
            who: hub.joined(&who).await?,
            method: method.clone(),
            path: path.to_owned(),
            body,
        };
        changes.before(&mut one).await?;
        body = one.body.clone();
        change = Some((changes, one));
    }
    let query = uri.query().map(|query| format!("?{query}")).unwrap_or_default();
    let answer = hub.send(&who, method, &format!("{path}{query}"), headers, body).await?;
    if opening && answer.status == StatusCode::CREATED {
        return hub.opened(&who, &answer.body).await;
    }
    if let Some((changes, change)) = change {
        guard(changes.after(&change, answer.status, &answer.body)).await;
    }
    let mut response = Response::new(Body::from(answer.body));
    *response.status_mut() = answer.status;
    *response.headers_mut() = answer.headers;

    Ok(response)
}

impl Hub {
    async fn send(
        self: &Arc<Self>,
        who: &Arc<Session>,
        method: Method,
        path: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<Answer, Refused> {
        let token = self.access_token(who).await?;
        let call = self
            .http
            .request(method, format!("{}{path}", self.config.api))
            .headers(headers);
        let sending = async {
            let answer = call.bearer_auth(token).body(body).send().await?;

            Ok(Answer {
                status: answer.status(),
                headers: only(&SENT_BACK, answer.headers()),
                body: answer.bytes().await?,
            })
        };

        sending.await.map_err(|_: reqwest::Error| Refused::NO_ANSWER)
    }
}

/// Sends a call once. By itself reqwest sends one again that an HTTP/2 server turned away, and follows redirects.
/// What is left is that hyper takes a new connection when the old one was closed before anything of the call was written to it.
pub(crate) fn http() -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .timeout(REQUEST)
        .pool_idle_timeout(Duration::from_secs(30))
        .retry(reqwest::retry::never())
        .redirect(reqwest::redirect::Policy::none())
        .build()
}

fn only(names: &[HeaderName], headers: &HeaderMap) -> HeaderMap {
    let known = |name: &HeaderName| Some((name.clone(), headers.get(name)?.clone()));

    names.iter().filter_map(known).collect()
}
