//! Test-only controls for the local server. Bindings run on independent
//! loopback connections, so use a shared clock, never a "last request" time.
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    body::{Body, Bytes},
    extract::Request,
    http::{HeaderMap, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    fs,
    io::Write,
    path::Path,
    sync::{
        Mutex,
        atomic::{AtomicI64, Ordering},
    },
};

pub mod snapshot;

pub const CLOCK: &str = "/cdn-cgi/local/clock";
const FILE: &str = ".tinyflare-clock";
const WALL: i64 = -1;
static FROZEN: AtomicI64 = AtomicI64::new(WALL);
static UPDATE: Mutex<()> = Mutex::new(());

fn frozen() -> Option<i64> {
    let ms = FROZEN.load(Ordering::Acquire);
    (ms != WALL).then_some(ms)
}

pub(crate) fn now() -> i64 {
    frozen().unwrap_or_else(|| chrono::Utc::now().timestamp_millis())
}

fn valid(ms: i64) -> bool {
    (0..=253_402_300_799_999).contains(&ms)
}

pub fn load(dir: &Path) -> Result<()> {
    let path = dir.join(FILE);
    if path.try_exists()? {
        let ms = fs::read_to_string(path)?
            .parse()
            .context("Invalid test clock")?;
        ensure!(valid(ms), "Invalid test clock");
        FROZEN.store(ms, Ordering::Release);
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Time {
    time_ms: i64,
}

pub fn clock(dir: &Path, method: Method, headers: HeaderMap, body: Bytes) -> Result<Response> {
    if headers.get_all("authorization").iter().count() != 1
        || headers
            .get("authorization")
            .is_none_or(|v| v != "Bearer tinyflare-local")
    {
        return Ok(StatusCode::UNAUTHORIZED.into_response());
    }
    let _guard = UPDATE.lock().unwrap();
    let path = dir.join(FILE);
    match method {
        Method::GET => {}
        Method::PUT => {
            let Ok(Time { time_ms }) = serde_json::from_slice(&body) else {
                return Ok(StatusCode::BAD_REQUEST.into_response());
            };
            if !valid(time_ms) {
                return Ok(StatusCode::BAD_REQUEST.into_response());
            }
            let mut temp = tempfile::NamedTempFile::new_in(dir)?;
            write!(temp, "{time_ms}")?;
            temp.persist(path)?;
            FROZEN.store(time_ms, Ordering::Release);
        }
        Method::DELETE => {
            if path.try_exists()? {
                fs::remove_file(path)?;
            }
            FROZEN.store(WALL, Ordering::Release);
        }
        _ => return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response()),
    }
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"time_ms":now(),"frozen":frozen().is_some()})),
    )
        .into_response())
}

pub fn service(path: &str) -> bool {
    [
        "/k2/",
        "/client/v4/",
        "/basin/streams/",
        "/iceberg/",
        "/api/v1/accounts/",
        "/cdn-cgi/local/queues/",
        "/cdn-cgi/local/cron/",
        "/cdn-cgi/local/pipelines/",
        "/cdn-cgi/local/r2/s3/",
    ]
    .iter()
    .any(|prefix| path.starts_with(prefix))
}

#[derive(Clone, Copy)]
enum Fault {
    None,
    Unavailable,
    Timeout,
    Lost,
}

// Mounted only with --test-clock. A boundary failure before dispatch never
// enters the service. After dispatch, preserve all original non-2xx errors.
pub async fn middleware(mut request: Request, next: Next) -> Response {
    if !service(request.uri().path()) {
        return next.run(request).await;
    }
    let k2 = request.uri().path().starts_with("/k2/");
    let dispatch = request.method() == Method::POST
        && request.uri().path() == "/cdn-cgi/local/queues/dispatch";
    let head = request.method() == Method::HEAD;
    let headers = request.headers_mut();
    let bad = || StatusCode::BAD_REQUEST.into_response();
    if headers.get_all("x-test-time").iter().count() > 1 {
        return bad();
    }
    if let Some(value) = headers.get("x-test-time") {
        // Preserve the existing K2 invalid-input envelope.
        if !k2
            && !value
                .to_str()
                .ok()
                .and_then(|s| s.parse().ok())
                .is_some_and(valid)
        {
            return bad();
        }
    } else if let Some(ms) = frozen() {
        headers.insert("x-test-time", ms.into());
    }
    let fault = if let Some(value) = headers.get("x-test-fault") {
        if headers.get_all("x-test-fault").iter().count() != 1
            || headers.contains_key("x-test-k2-fault")
        {
            return bad();
        }
        match value.as_bytes() {
            b"before-commit" => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
            b"timeout-before" => return StatusCode::GATEWAY_TIMEOUT.into_response(),
            b"after-commit" => Fault::Unavailable,
            b"timeout-after" => Fault::Timeout,
            b"lost-ack" if dispatch => Fault::None, // injected by Dispatch
            b"lost-reply" if !head => Fault::Lost,
            _ => return bad(),
        }
    } else {
        Fault::None
    };
    let response = next.run(request).await;
    if !response.status().is_success() {
        return response;
    }
    match fault {
        Fault::None => response,
        Fault::Unavailable => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        Fault::Timeout => StatusCode::GATEWAY_TIMEOUT.into_response(),
        Fault::Lost => {
            // As in the K2-specific fault, promise one byte and close early.
            let body = Body::from_stream(Body::empty().into_data_stream());
            ([("content-length", "1"), ("connection", "close")], body).into_response()
        }
    }
}
