//! The HTTP side (unchanged in 0.2.0), the same shape as muxl-pieces-lab's: `/pieces/<cid>` as application/octet-stream, never cached,
//! `nosniff`, CORS only for Raku's own origins; `/` says what this is; a log line per ask for `fly logs`.

use std::sync::Arc;

use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};

use crate::{log, tail, Gateway, Outcome};

pub fn router(gateway: Arc<Gateway>) -> Router {
    Router::new()
        .route("/", get(home))
        .route("/pieces/{cid}", get(piece))
        .fallback(not_here)
        .layer(middleware::from_fn_with_state(gateway.clone(), common_headers))
        .with_state(gateway)
}

async fn home(State(gw): State<Arc<Gateway>>) -> Response {
    ([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], gw.status()).into_response()
}

async fn not_here() -> Response {
    (StatusCode::NOT_FOUND, [(header::CONTENT_TYPE, "text/plain")], "not here\n").into_response()
}

async fn piece(State(gw): State<Arc<Gateway>>, Path(cid): Path<String>, headers: HeaderMap) -> Response {
    let answer = gw.piece(&cid).await;
    let origin = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()).unwrap_or("-");
    let size = answer.bytes.as_ref().map(|b| format!("{} bytes, ", b.len())).unwrap_or_default();
    log(format!(
        "{} {:<8} {}{} ms  {}  {}{}",
        if cid.len() >= 8 { tail(&cid) } else { "?" },
        answer.outcome.word(),
        size,
        answer.ms,
        answer.path.as_deref().unwrap_or("-"),
        origin,
        answer.note.map(|n| format!("  ({n})")).unwrap_or_default()
    ));
    match (answer.outcome, answer.bytes) {
        (Outcome::Copy | Outcome::Fetched, Some(bytes)) => {
            let len = bytes.len();
            let mut res = Response::new(Body::from(bytes));
            let h = res.headers_mut();
            h.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
            h.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
            res
        }
        _ => not_here().await,
    }
}

/// Every answer: never cached, no sniffing, readable across origins; CORS only for the listed origins; OPTIONS → 204.
async fn common_headers(State(gw): State<Arc<Gateway>>, req: Request<Body>, next: Next) -> Response {
    let origin = req.headers().get(header::ORIGIN).and_then(|v| v.to_str().ok()).map(str::to_string);
    let mut res = if req.method() == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else if req.method() != Method::GET && req.method() != Method::HEAD {
        (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "GET, HEAD, OPTIONS")]).into_response()
    } else {
        next.run(req).await
    };
    let h = res.headers_mut();
    if let Some(origin) = origin.filter(|o| gw.config.origins.iter().any(|a| a == o)) {
        if let Ok(v) = HeaderValue::from_str(&origin) {
            h.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, v);
            h.insert(header::ACCESS_CONTROL_ALLOW_METHODS, HeaderValue::from_static("GET, HEAD, OPTIONS"));
            h.insert(header::ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("600"));
        }
    }
    h.insert(header::VARY, HeaderValue::from_static("Origin"));
    h.insert(header::X_CONTENT_TYPE_OPTIONS, HeaderValue::from_static("nosniff"));
    h.insert("cross-origin-resource-policy", HeaderValue::from_static("cross-origin"));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    res
}
