//! Where a device gets a ticket for live data, and where it connects with it. To the device it looks like the stream of TradersPost.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::Json;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use traderspost::streaming::Endpoint;

use crate::device;
use crate::refused::Refused;
use crate::relay::{Hub, Relay};
use crate::sessions::Session;
use crate::text::{hash, new_secret, time};
use crate::vault::StoreFailed;

const PROTOCOL: &str = "traderspost.v1";
/// A ticket opens one connection, soon after it was given.
const TICKET: Duration = Duration::from_secs(60);
/// What TradersPost takes too.
const LARGEST_COMMAND: usize = 16 * 1024;
/// A device says little, and each has one of these.
const READ_BUFFER: usize = 4 * 1024;

/// It is in the store, as the connection can go to another process than the question.
#[derive(Serialize, Deserialize)]
struct Ticket {
    session: String,
    endpoint: String,
}

fn endpoint_of(name: &str) -> Option<Endpoint> {
    [Endpoint::Market, Endpoint::Trading, Endpoint::Events]
        .into_iter()
        .find(|one| one.as_str() == name)
}

fn ticket_at(ticket: &str) -> String {
    format!("ticket/{}", hash(ticket))
}

impl Hub {
    /// Answers the call that opens the live data. It went to TradersPost with the token of the device, so somebody who lost access gets no further.
    /// Here the addresses and the tickets of TradersPost are replaced by those of this server.
    pub(crate) async fn opened(&self, who: &Session, answer: &[u8]) -> Result<Response, Refused> {
        let mut body: Map<String, Value> = serde_json::from_slice(answer).unwrap_or_default();
        let Some(Value::Object(endpoints)) = body.get_mut("endpoints") else {
            return Err(Refused::by_traderspost(StatusCode::BAD_GATEWAY));
        };
        // What this server cannot pass on is left out, as a ticket of TradersPost must not leave it.
        endpoints.retain(|name, endpoint| endpoint.is_object() && endpoint_of(name).is_some());
        let at = format!("ws{}", self.config.address.strip_prefix("http").unwrap_or_default());
        let ends = SystemTime::now() + TICKET;
        for (name, endpoint) in endpoints {
            let secret = new_secret();
            let ticket = Ticket {
                session: who.key.clone(),
                endpoint: name.clone(),
            };
            self.vault.save(&ticket_at(&secret), &ticket, ends).await?;
            endpoint["url"] = format!("{at}/stream/{name}").into();
            endpoint["ticket"] = secret.into();
            endpoint["expires_at"] = time(ends).into();
        }

        Ok((StatusCode::CREATED, [(header::CACHE_CONTROL, "no-store")], Json(body)).into_response())
    }

    /// The sign-in of a ticket, once, or `None` when it is not for this endpoint or too old, or the person signed out.
    pub(crate) async fn take_ticket(
        &self,
        ticket: &str,
        endpoint: Endpoint,
    ) -> Result<Option<Arc<Session>>, StoreFailed> {
        match self.vault.take::<Ticket>(&ticket_at(ticket)).await? {
            Some(one) if one.endpoint == endpoint.as_str() => self.find(&one.session, true).await,
            _ => Ok(None),
        }
    }
}

/// Where a device connects. A browser can send the ticket only as a protocol, and others send a header. It is not a cookie, so any page may ask.
pub(crate) async fn connect(
    State(Relay(hub)): State<Relay>,
    Path(name): Path<String>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Result<Response, Refused> {
    let no = Refused::known(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "Open a new streaming session.",
    );
    let endpoint = endpoint_of(&name).ok_or_else(|| no.clone())?;
    let protocols = headers
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|value| value.to_str().ok());
    let as_protocol = protocols
        .flat_map(|all| all.split(','))
        .find_map(|one| one.trim().strip_prefix("ticket."));
    let as_header = || {
        headers
            .get(header::AUTHORIZATION)?
            .to_str()
            .ok()?
            .split_once(' ')
            .map(|(_, ticket)| ticket)
    };
    let ticket = as_protocol.or_else(as_header).unwrap_or_default();
    let who = hub.take_ticket(ticket, endpoint).await?.ok_or(no)?;
    let person = hub.joined(&who).await?;
    let upgrade = upgrade
        .protocols([PROTOCOL])
        .max_message_size(LARGEST_COMMAND)
        .read_buffer_size(READ_BUFFER);
    // The server ends when the devices know it.
    let serving = hub.tasks.token();

    Ok(upgrade.on_upgrade(async move |socket| {
        device::serve(hub, who, person, endpoint, socket).await;
        drop(serving);
    }))
}
