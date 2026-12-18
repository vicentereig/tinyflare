use super::{fail, identifier, invalid, json_body, media_ok, poll};
use anyhow::{Context, Result, ensure};
use axum::{
    body::Body,
    http::{HeaderMap, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use std::{
    collections::HashMap,
    env,
    sync::{LazyLock, Mutex, OnceLock, mpsc},
    time::Duration,
};

struct Config {
    retention_ms: i64,
    produce: Option<String>,
    consume: Option<String>,
    read: Option<String>,
    write: Option<String>,
}

static CONFIG: OnceLock<Config> = OnceLock::new();

pub(super) fn configure() -> Result<()> {
    fn setting(name: &str) -> Result<Option<String>> {
        env::var_os(name)
            .map(|s| {
                s.into_string()
                    .ok()
                    .with_context(|| format!("Invalid {name}"))
            })
            .transpose()
    }
    fn token(name: &str) -> Result<Option<String>> {
        let value = setting(name)?;
        if let Some(s) = &value {
            ensure!(
                !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic()),
                "Invalid {name}"
            );
        }
        Ok(value)
    }

    let retention = setting("TINYFLARE_K2_RETENTION_SECONDS")?
        .as_deref()
        .unwrap_or("604800")
        .parse::<i64>()
        .context("Invalid TINYFLARE_K2_RETENTION_SECONDS")?;
    ensure!(
        (3600..=2_592_000).contains(&retention),
        "TINYFLARE_K2_RETENTION_SECONDS must be between 3600 and 2592000"
    );
    let mut produce = token("TINYFLARE_K2_PRODUCE_TOKEN")?;
    let mut consume = token("TINYFLARE_K2_CONSUME_TOKEN")?;
    let read = token("TINYFLARE_K2_CONFIG_READ_TOKEN")?;
    let mut write = token("TINYFLARE_K2_CONFIG_WRITE_TOKEN")?;
    if produce.is_none() && consume.is_none() && read.is_none() && write.is_none() {
        write = Some("tinyflare-local".to_owned());
        produce = Some("tinyflare-local".to_owned());
        consume = produce.clone();
    }
    CONFIG.get_or_init(|| Config {
        retention_ms: retention * 1000,
        produce,
        consume,
        read,
        write,
    });
    Ok(())
}

pub(super) fn retention_ms() -> i64 {
    CONFIG.get().expect("K2 initialized").retention_ms
}

pub(super) fn denied(headers: &HeaderMap, producer: bool) -> Option<Response> {
    check(headers, producer, None)
}

pub(super) fn config_denied(headers: &HeaderMap, write: bool) -> Option<Response> {
    check(headers, false, Some(write))
}

fn check(headers: &HeaderMap, producer: bool, config_write: Option<bool>) -> Option<Response> {
    let mut auth = headers.get_all("authorization").iter();
    let Some(value) = auth.next() else {
        return Some(fail(
            producer,
            StatusCode::UNAUTHORIZED,
            10208,
            "Missing token",
        ));
    };
    let config = CONFIG.get().expect("K2 initialized");
    let token = value
        .to_str()
        .ok()
        .and_then(|v| v.split_once(' '))
        .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer") && auth.next().is_none())
        .map(|(_, token)| token.trim_start_matches(' '));
    let produce = token.is_some() && token == config.produce.as_deref();
    let consume = token.is_some() && token == config.consume.as_deref();
    let read = token.is_some() && token == config.read.as_deref();
    let write = token.is_some() && token == config.write.as_deref();
    let allowed = match config_write {
        Some(true) => write,
        Some(false) => read || write,
        None if producer => produce,
        None => consume,
    };
    if !produce && !consume && !read && !write {
        Some(fail(
            producer,
            StatusCode::UNAUTHORIZED,
            10209,
            "Invalid token",
        ))
    } else if !allowed {
        Some(fail(
            producer,
            StatusCode::FORBIDDEN,
            10210,
            "Insufficient permission",
        ))
    } else {
        None
    }
}

// Reserve a worker before contending for SQLite. A paused test request owns a
// sender in the same map, so its first real contender can wake it without a race.
type Key = (String, String, String);
type Pending = HashMap<Key, Option<mpsc::Sender<()>>>;
static PENDING: LazyLock<Mutex<Pending>> = LazyLock::new(Mutex::default);

pub struct Guard(Key);

impl Drop for Guard {
    fn drop(&mut self) {
        PENDING.lock().unwrap().remove(&self.0);
    }
}

pub fn guard(
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    test_clock: bool,
) -> Result<std::result::Result<Option<Guard>, Response>> {
    let Some((stream, path)) = super::target(uri) else {
        return Ok(Ok(None));
    };
    let Some(sub) = path
        .strip_prefix("subscriptions/")
        .and_then(|p| p.strip_suffix("/consume"))
        .filter(|s| identifier(s))
    else {
        return Ok(Ok(None));
    };
    // Invalid requests must neither reserve a worker nor learn if it is busy.
    if denied(headers, false).is_some()
        || !media_ok(headers)
        || headers.contains_key("content-encoding")
        || body.len() > super::MAX_REQUEST
    {
        return Ok(Ok(None));
    }
    let Some(json) = json_body(body) else {
        return Ok(Ok(None));
    };
    let Some((worker, _)) = poll(&json) else {
        return Ok(Ok(None));
    };
    // Let the handler report invalid controls and pre-dispatch faults without
    // reserving a worker or waking an existing paused read.
    let Ok(fault) = Fault::parse(headers, test_clock, &["subscriptions", sub, "consume"]) else {
        return Ok(Ok(None));
    };
    let key = (stream.to_owned(), sub.to_owned(), worker.to_owned());
    let channel = matches!(fault, Fault::PauseRead).then(mpsc::channel);
    {
        let mut pending = PENDING.lock().unwrap();
        if let Some(waiter) = pending.get_mut(&key) {
            if let Some(sender) = waiter.take() {
                let _ = sender.send(());
            }
            return Ok(Err(fail(
                false,
                StatusCode::CONFLICT,
                10217,
                "Read in progress",
            )));
        }
        pending.insert(key.clone(), channel.as_ref().map(|(tx, _)| tx.clone()));
    }
    let guard = Guard(key);
    if let Some((_, receiver)) = channel {
        let _ = receiver.recv_timeout(Duration::from_secs(5));
    }
    Ok(Ok(Some(guard)))
}

#[derive(Clone, Copy)]
pub(super) enum Fault {
    None,
    PauseRead,
    UncertainAfter,
    LostReply,
}

pub(super) fn fault_header(
    headers: &HeaderMap,
    test_clock: bool,
    producer: bool,
) -> Result<Option<&[u8]>, Box<Response>> {
    if !test_clock {
        return Ok(None);
    }
    let mut values = headers.get_all("x-test-k2-fault").iter();
    let first = values.next();
    if values.next().is_some() {
        return Err(Box::new(invalid(producer)));
    }
    Ok(first.map(|v| v.as_bytes()))
}

impl Fault {
    pub(super) fn parse(
        headers: &HeaderMap,
        test_clock: bool,
        path: &[&str],
    ) -> Result<Self, Box<Response>> {
        let producer = path == ["produce"];
        let Some(value) = fault_header(headers, test_clock, producer)? else {
            return Ok(Self::None);
        };
        let read = matches!(path, ["subscriptions", _, "consume"]);
        let unavailable = StatusCode::SERVICE_UNAVAILABLE;
        Err(Box::new(match value {
            b"missing-stream" => fail(producer, StatusCode::NOT_FOUND, 10200, "Stream unavailable"),
            b"unavailable" => fail(producer, unavailable, 10211, "Temporarily unavailable"),
            b"internal" => fail(
                producer,
                StatusCode::INTERNAL_SERVER_ERROR,
                10213,
                "Internal error",
            ),
            b"read-failure" if read => fail(false, unavailable, 10214, "Storage read failed"),
            b"uncertain-before" if producer => uncertain(),
            b"uncertain-after" if producer => return Ok(Self::UncertainAfter),
            b"lost-reply" => return Ok(Self::LostReply),
            b"pause-read" if read => return Ok(Self::PauseRead),
            _ => invalid(producer),
        }))
    }

    pub(super) fn after_commit(self, response: Response) -> Response {
        match self {
            Self::None | Self::PauseRead => response,
            Self::UncertainAfter => uncertain(),
            Self::LostReply => {
                // End a streamed HTTP/1 reply before the promised byte. Hyper
                // closes the connection and the client sees a transport error.
                let body = Body::from_stream(Body::empty().into_data_stream());
                ([("content-length", "1"), ("connection", "close")], body).into_response()
            }
        }
    }
}

fn uncertain() -> Response {
    fail(
        true,
        StatusCode::SERVICE_UNAVAILABLE,
        10212,
        "Append outcome unknown",
    )
}
