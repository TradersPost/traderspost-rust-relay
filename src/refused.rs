//! An answer that says no.

use std::borrow::Cow;
use std::fmt;

use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde_json::json;
use traderspost::oauth;

use crate::vault::StoreFailed;

/// An answer that says no, as TradersPost writes it. The client gets it as an error of TradersPost.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused {
    status: StatusCode,
    code: Cow<'static, str>,
    detail: Cow<'static, str>,
}

impl Refused {
    pub(crate) const NOBODY: Self = Self::known(StatusCode::UNAUTHORIZED, "unauthorized", "Sign in first.");
    pub(crate) const ENDED: Self = Self::known(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "The sign-in has ended. Sign in again.",
    );
    /// Not a 401, as the client would sign out. The call was not sent.
    pub(crate) const NOT_READY: Self = Self::known(
        StatusCode::SERVICE_UNAVAILABLE,
        "not_ready",
        "Nothing was sent. Try again in a moment.",
    );
    pub(crate) const NO_ANSWER: Self = Self::known(
        StatusCode::GATEWAY_TIMEOUT,
        "no_answer",
        "TradersPost did not answer. The call may have arrived: look before you repeat it.",
    );

    /// `code` is for the client to go by, and `detail` a sentence for people.
    pub fn new(status: StatusCode, code: impl Into<Cow<'static, str>>, detail: impl Into<Cow<'static, str>>) -> Self {
        Refused {
            status,
            code: code.into(),
            detail: detail.into(),
        }
    }

    pub(crate) const fn known(status: StatusCode, code: &'static str, detail: &'static str) -> Self {
        Refused {
            status,
            code: Cow::Borrowed(code),
            detail: Cow::Borrowed(detail),
        }
    }

    pub(crate) const fn invalid(detail: &'static str) -> Self {
        Refused::known(StatusCode::BAD_REQUEST, "invalid_request", detail)
    }

    pub(crate) const fn by_traderspost(status: StatusCode) -> Self {
        Refused::known(status, "traderspost_failed", "TradersPost did not do this.")
    }

    pub(crate) fn is_unauthorized(&self) -> bool {
        self.status == StatusCode::UNAUTHORIZED
    }
}

impl IntoResponse for Refused {
    fn into_response(self) -> Response {
        let Refused { status, code, detail } = self;
        let problem = json!({ "type": "about:blank", "title": detail, "status": status.as_u16(), "code": code, "detail": detail });

        (
            status,
            [(header::CONTENT_TYPE, "application/problem+json")],
            problem.to_string(),
        )
            .into_response()
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for Refused {}

/// TradersPost refused a call of your own, or did not answer.
impl From<traderspost::Error> for Refused {
    fn from(error: traderspost::Error) -> Self {
        if let traderspost::Error::TokenProvider { source, .. } = error {
            // This server had no token for it, and said why.
            let why = source.and_then(|source| source.downcast::<Refused>().ok());

            return why.map_or(Refused::NOT_READY, |why| *why);
        }
        // An answer that could not be read has the status of a good one.
        let refused = error.status().filter(|status| *status >= 400);
        let status = refused.and_then(|status| StatusCode::from_u16(status).ok());

        Refused::by_traderspost(status.unwrap_or(StatusCode::BAD_GATEWAY))
    }
}

/// TradersPost did not take part in a sign-in.
impl From<oauth::Error> for Refused {
    fn from(_: oauth::Error) -> Self {
        Refused::by_traderspost(StatusCode::BAD_GATEWAY)
    }
}

impl From<StoreFailed> for Refused {
    fn from(failed: StoreFailed) -> Self {
        tracing::error!("The store failed: {failed}");

        Refused::NOT_READY
    }
}
