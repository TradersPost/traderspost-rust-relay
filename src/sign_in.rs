//! The sign-in, as the client sees it: as at TradersPost, but the tokens of TradersPost stay here. The client gets a token of this server, which
//! opens nothing else. It is sent in a header and never in a cookie, so no other page can use it and there is nothing to forge.

use std::time::{Duration, SystemTime};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, routing};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use traderspost::oauth::{
    self, ClientAuthMethod, OAuth, OAuthConfig, OAuthMetadata, Scope, TokenSet, code_challenge, parse_callback,
};

use crate::refused::Refused;
use crate::relay::{Hub, Relay};
use crate::sessions::{RENEWAL, Saved, Tokens, session_at};
use crate::text::{Fields, hash, new_secret};

const SIGN_IN: Duration = Duration::from_secs(600);
const SESSION: Duration = Duration::from_secs(30 * 24 * 3600);
/// TradersPost deletes an app that nobody signed in to for 30 days.
const REGISTERED: Duration = Duration::from_secs(29 * 24 * 3600);

/// This server, as an app that TradersPost knows. Tokens are only renewed by the app they were given to.
#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Registered {
    client_id: String,
    issuer: String,
    authorization_endpoint: String,
    token_endpoint: String,
    registration_endpoint: String,
    revocation_endpoint: String,
}

/// What is kept while the person is at TradersPost: what the client asked, and what this server asked for it.
#[derive(Serialize, Deserialize)]
struct SignIn {
    client_address: String,
    client_state: String,
    client_challenge: String,
    app: Registered,
    state: String,
    code_verifier: String,
    tokens: Option<Tokens>,
}

pub(crate) fn routes() -> Router<Relay> {
    Router::new()
        .route("/.well-known/oauth-authorization-server", routing::get(about))
        .route("/oauth/register", routing::post(register))
        .route("/oauth/authorize", routing::get(authorize))
        .route("/oauth/back", routing::get(back))
        .route("/oauth/token", routing::post(token))
        .route("/oauth/revoke", routing::post(revoke))
}

async fn about(State(Relay(hub)): State<Relay>) -> Json<Value> {
    let at = format!("{}/oauth", hub.config.address);

    Json(json!({
        "issuer": hub.config.address,
        "authorization_endpoint": format!("{at}/authorize"),
        "token_endpoint": format!("{at}/token"),
        "registration_endpoint": format!("{at}/register"),
        "revocation_endpoint": format!("{at}/revoke"),
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none"],
        "authorization_response_iss_parameter_supported": true,
    }))
}

/// There is one client, this app's own.
async fn register() -> impl IntoResponse {
    let client = json!({ "client_id": "client", "token_endpoint_auth_method": "none" });

    (StatusCode::CREATED, Json(client))
}

/// Sends the person on to TradersPost. The client proves with its challenge that it is the one that asked.
async fn authorize(State(Relay(hub)): State<Relay>, uri: Uri) -> Result<Response, Refused> {
    let asked = Fields::read(uri.query().unwrap_or_default().as_bytes());
    let address = asked.get("redirect_uri");
    if !hub.config.client_addresses.contains(&without_port(address)) {
        return Err(Refused::invalid("This address is not one of the client of this app."));
    }
    if asked.get("code_challenge_method") != "S256" || asked.get("code_challenge").is_empty() {
        return Err(Refused::invalid("A sign-in needs a code challenge."));
    }
    let app = hub.registration().await?;
    let wanted: Vec<&str> = asked.get("scope").split_whitespace().collect();
    let mut scopes = hub.config.scopes.clone();
    scopes.retain(|scope| wanted.contains(&scope.as_str()));
    if scopes.is_empty() {
        scopes.push(Scope::ReadAccount);
    }
    let ours = hub
        .oauth_of(&app)?
        .new_authorization_request(&hub.back(), &scopes, None, None)?;
    // In the store, as this server can fall asleep or the person can come back to another process.
    let sign_in = SignIn {
        client_address: address.to_owned(),
        client_state: asked.get("state").to_owned(),
        client_challenge: asked.get("code_challenge").to_owned(),
        app,
        state: ours.state,
        code_verifier: ours.code_verifier,
        tokens: None,
    };
    let at = format!("signin/{}", hash(&sign_in.state));
    hub.vault.save(&at, &sign_in, SystemTime::now() + SIGN_IN).await?;

    Ok(go_to(ours.url))
}

/// TradersPost sends the person here. The tokens stay, and the client gets a code of this server.
async fn back(State(Relay(hub)): State<Relay>, uri: Uri) -> Result<Response, Refused> {
    let query = uri.query().unwrap_or_default();
    let at = format!("signin/{}", hash(Fields::read(query.as_bytes()).get("state")));
    let sign_in: Option<SignIn> = hub.vault.take(&at).await?;
    let mut sign_in = sign_in.ok_or(Refused::invalid("This sign-in is over. Start it again."))?;

    let (name, value) = match exchange(&hub, &sign_in, query).await {
        Ok(given) => {
            sign_in.tokens = Some(given.into());
            let code = new_secret();
            let now = SystemTime::now();
            hub.vault
                .save(&format!("code/{}", hash(&code)), &sign_in, now + SIGN_IN)
                .await?;
            hub.vault
                .save(&hub.registered_at(), &sign_in.app, now + REGISTERED)
                .await?;
            ("code", code)
        }
        Err(oauth::Error::OAuth(error)) if error.code == "access_denied" => ("error", error.code),
        Err(error) => {
            tracing::warn!("A sign-in did not work: {error}");
            ("error", "server_error".to_owned())
        }
    };
    let SignIn {
        client_address,
        client_state,
        ..
    } = sign_in;
    let answer = form_urlencoded::Serializer::new(String::new())
        .extend_pairs([("state", &client_state), ("iss", &hub.config.address), (name, &value)])
        .finish();
    let mark = if client_address.contains('?') { '&' } else { '?' };

    Ok(go_to(format!("{client_address}{mark}{answer}")))
}

async fn exchange(hub: &Hub, sign_in: &SignIn, query: &str) -> oauth::Result<TokenSet> {
    let back = hub.back();
    let code = parse_callback(&format!("{back}?{query}"), &sign_in.state, &sign_in.app.issuer)?;

    hub.oauth_of(&sign_in.app)?
        .exchange(&code, &back, &sign_in.code_verifier, None)
        .await
}

/// Takes the code, once, for a token of this server.
async fn token(State(Relay(hub)): State<Relay>, body: Bytes) -> Result<Response, Refused> {
    let sent = Fields::read(&body);
    let sign_in: Option<SignIn> = hub.vault.take(&format!("code/{}", hash(sent.get("code")))).await?;
    let proven = sign_in.filter(|sign_in| {
        sent.get("redirect_uri") == sign_in.client_address
            && code_challenge(sent.get("code_verifier")) == sign_in.client_challenge
    });
    let Some((app, tokens)) = proven.and_then(|sign_in| Some((sign_in.app, sign_in.tokens?))) else {
        return Ok((StatusCode::BAD_REQUEST, Json(json!({ "error": "invalid_grant" }))).into_response());
    };
    let token = new_secret();
    let key = hash(&token);
    let scopes: Vec<&str> = tokens.scopes.iter().map(Scope::as_str).collect();
    let answer = json!({
        "access_token": token,
        "token_type": "Bearer",
        "expires_in": SESSION.as_secs(),
        "scope": scopes.join(" "),
    });
    let saved = Saved {
        app,
        scopes: tokens.scopes.clone(),
        tokens,
        ends: SystemTime::now() + SESSION,
    };
    hub.vault.save(&session_at(&key), &saved, saved.ends).await?;
    if let Some(who) = hub.remember(&key, saved)
        && hub.config.always_on
    {
        // Your own code starts at the sign-in, and not only when the client first asks for something.
        tokio::spawn(async move {
            if let Err(no) = hub.joined(&who).await {
                tracing::warn!("Your own code does not run yet for somebody who signed in, and is tried again: {no}");
            }
        });
    }

    Ok(([(header::CACHE_CONTROL, "no-store")], Json(answer)).into_response())
}

/// Signs out: here, and at TradersPost.
async fn revoke(State(Relay(hub)): State<Relay>, body: Bytes) -> Result<(), Refused> {
    let Some(who) = hub.find(&hash(Fields::read(&body).get("token")), false).await? else {
        return Ok(());
    };
    let ending = async {
        // From the store, as another process may have renewed the tokens.
        let now: Option<Saved> = hub.vault.load(&session_at(&who.key)).await?;
        hub.forget(&who).await;
        if let Some(now) = now {
            who.oauth.revoke(now.tokens.last()).await?;
        }

        Ok(())
    };

    hub.vault.alone(&format!("renew/{}", who.key), RENEWAL, ending).await?
}

impl Hub {
    fn back(&self) -> String {
        format!("{}/oauth/back", self.config.address)
    }

    /// Where the store has this server as an app. It is another app when its address changes.
    pub(crate) fn registered_at(&self) -> String {
        let config = &self.config;

        format!(
            "app/{}",
            hash(&format!("{} {} {}", config.api, config.address, config.name))
        )
    }

    pub(crate) fn oauth_of(&self, app: &Registered) -> oauth::Result<OAuth> {
        let mut metadata = OAuthMetadata::default();
        metadata.issuer.clone_from(&app.issuer);
        metadata.authorization_endpoint.clone_from(&app.authorization_endpoint);
        metadata.token_endpoint.clone_from(&app.token_endpoint);
        metadata.registration_endpoint.clone_from(&app.registration_endpoint);
        metadata.revocation_endpoint.clone_from(&app.revocation_endpoint);
        let config = OAuthConfig::new(&app.client_id).base_url(&self.config.api);

        OAuth::new(config.http_client(self.http.clone()).with_metadata(&metadata))
    }

    /// Makes this server known to TradersPost, at the first sign-in.
    async fn registration(&self) -> Result<Registered, Refused> {
        let _once = self.registering.lock().await;
        if let Some(known) = self.vault.load(&self.registered_at()).await? {
            return Ok(known);
        }
        let unknown = self.oauth_of(&Registered::default())?;
        let metadata = unknown.discover().await?;
        let app = unknown
            .register(&self.config.name, &[&self.back()], ClientAuthMethod::None)
            .await?;
        let known = Registered {
            client_id: app.client_id,
            issuer: metadata.issuer,
            authorization_endpoint: metadata.authorization_endpoint,
            token_endpoint: metadata.token_endpoint,
            registration_endpoint: metadata.registration_endpoint,
            revocation_endpoint: metadata.revocation_endpoint,
        };
        self.vault
            .save(&self.registered_at(), &known, SystemTime::now() + REGISTERED)
            .await?;

        Ok(known)
    }
}

fn go_to(address: String) -> Response {
    (StatusCode::FOUND, [(header::LOCATION, address)]).into_response()
}

/// On this computer the port can change, so it does not count there.
pub(crate) fn without_port(address: &str) -> String {
    for here in ["http://localhost", "http://127.0.0.1"] {
        if let Some(rest) = address.strip_prefix(here) {
            let rest = rest.strip_suffix('/').unwrap_or(rest);
            let is_number = |port: &str| !port.is_empty() && port.bytes().all(|byte| byte.is_ascii_digit());
            if rest.is_empty() || rest.strip_prefix(':').is_some_and(is_number) {
                return format!("{here}/");
            }
        }
    }

    address.to_owned()
}
