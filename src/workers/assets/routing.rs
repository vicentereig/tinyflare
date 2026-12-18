use super::*;

const REDIRECT_ENCODE: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'/')
    .remove(b'.')
    .remove(b'-')
    .remove(b'_')
    .remove(b'~')
    .remove(b'!')
    .remove(b'*')
    .remove(b'(')
    .remove(b')')
    .remove(b'\'');

pub(in crate::workers) fn serve(
    db: &Connection,
    config: &Value,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<Option<Response>> {
    route(db, config, method, uri, headers, false)
}

pub(in crate::workers) fn fetch(
    db: &Connection,
    config: &Value,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<Response> {
    Ok(route(db, config, method, uri, headers, true)?
        .unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()))
}

pub(super) fn validate(assets: &Value) -> Result<()> {
    for key in assets.as_object().ok_or_else(invalid)?.keys() {
        if !matches!(key.as_str(), "jwt" | "config") {
            return Err(unsupported());
        }
    }
    let Some(options) = assets.get("config") else {
        return Ok(());
    };
    for (key, value) in options.as_object().ok_or_else(invalid)? {
        let valid = match key.as_str() {
            "_headers" | "_redirects" => value.is_string(),
            "html_handling" => matches!(
                value.as_str(),
                Some(
                    "auto-trailing-slash" | "force-trailing-slash" | "drop-trailing-slash" | "none"
                )
            ),
            "not_found_handling" => matches!(
                value.as_str(),
                Some("none" | "404-page" | "single-page-application")
            ),
            "base_path" => {
                value.is_null()
                    || value.as_str().is_some_and(|s| {
                        s.starts_with('/')
                            && !s.contains("//")
                            && !s.split('/').any(|p| matches!(p, "." | ".."))
                            && !s.contains(['\\', '?', '#', '%'])
                            && !s.chars().any(char::is_control)
                    })
            }
            "run_worker_first" => {
                value.is_boolean()
                    || value.as_array().is_some_and(|rules| {
                        rules.len() <= 100
                            && rules
                                .iter()
                                .any(|v| v.as_str().is_some_and(|p| p.starts_with('/')))
                            && rules.iter().all(|v| {
                                v.as_str()
                                    .is_some_and(|p| p.starts_with('/') || p.starts_with("!/"))
                            })
                    })
            }
            "serve_directly" => value.is_boolean() && options.get("run_worker_first").is_none(),
            _ => return Err(unsupported()),
        };
        if !valid {
            return Err(invalid());
        }
    }
    Ok(())
}

fn worker_first(options: &Value, path: &str) -> bool {
    let first = &options["run_worker_first"];
    let Some(rules) = first.as_array() else {
        return first == true || options["serve_directly"] == false;
    };
    let mut matched = false;
    for rule in rules.iter().filter_map(Value::as_str) {
        let positive = rule.strip_prefix('!').unwrap_or(rule);
        if glob(positive, path) {
            if rule.starts_with('!') {
                return false;
            }
            matched = true;
        }
    }
    matched
}

// '*' may cross path components. Consume each literal only once.
fn glob(pattern: &str, path: &str) -> bool {
    let mut parts = pattern.split('*');
    let Some(mut rest) = path.strip_prefix(parts.next().unwrap()) else {
        return false;
    };
    let Some(last) = parts.next_back() else {
        return rest.is_empty();
    };
    let Some(prefix) = rest.strip_suffix(last) else {
        return false;
    };
    rest = prefix;
    for literal in parts {
        let Some((_, tail)) = rest.split_once(literal) else {
            return false;
        };
        rest = tail;
    }
    true
}

fn navigation(config: &Value, headers: &HeaderMap) -> bool {
    let flag = |name: &str| {
        config["compatibility_flags"]
            .as_array()
            .is_some_and(|list| list.iter().any(|v| v == name))
    };
    headers
        .get("sec-fetch-mode")
        .is_some_and(|v| v == "navigate")
        && !flag("assets_navigation_has_no_effect")
        && (flag("assets_navigation_prefers_asset_serving")
            || config["compatibility_date"]
                .as_str()
                .is_some_and(|date| date >= "2025-04-01"))
}

fn decode(path: &str) -> Option<std::borrow::Cow<'_, str>> {
    let path = percent_encoding::percent_decode_str(path)
        .decode_utf8()
        .ok()?;
    if path.contains('\\')
        || path.contains("//")
        || path.split('/').any(|s| matches!(s, "." | ".."))
        || path.chars().any(char::is_control)
    {
        return None;
    }
    Some(path)
}

fn mounted<'a>(base: &str, path: &'a str) -> Option<&'a str> {
    path.strip_prefix(base)
        .filter(|s| s.is_empty() || s.starts_with('/'))
}

fn route(
    db: &Connection,
    config: &Value,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    binding: bool,
) -> Result<Option<Response>> {
    let Some(jwt) = config["assets"]["jwt"].as_str() else {
        return Ok(None);
    };
    let options = &config["assets"]["config"];
    let Some(path) = decode(uri.path()) else {
        return Ok(Some(StatusCode::BAD_REQUEST.into_response()));
    };
    if !binding && worker_first(options, &path) {
        return Ok(None);
    }
    let base = options["base_path"]
        .as_str()
        .unwrap_or("")
        .trim_end_matches('/');
    if mounted(base, &path).is_none() {
        return Ok(None);
    }
    let rules = rules::Rules::load(options);
    let redirect = rules.redirect(uri);
    let pathname = match &redirect {
        Some((200, to)) => to.split(['?', '#']).next().unwrap(),
        Some((status, to)) => {
            return Ok(Some(
                Response::builder()
                    .status(*status)
                    .header("location", to)
                    .body(Body::empty())?,
            ));
        }
        None => uri.path(),
    };
    // Rewrite at most once. Both ends must be inside the public base.
    let effective = if redirect.is_some() {
        let Some(target) = decode(pathname) else {
            return Ok(Some(StatusCode::BAD_REQUEST.into_response()));
        };
        target
    } else {
        path
    };
    let Some(local) = mounted(base, &effective) else {
        return Ok(Some(StatusCode::NOT_FOUND.into_response()));
    };
    let id: i64 = db.query_row(
        "SELECT id FROM asset_sessions WHERE completion=?",
        [jwt],
        |r| r.get(0),
    )?;
    let mut query = db.prepare_cached("SELECT blob FROM asset_paths WHERE session=? AND path=?")?;
    let mut lookup = |key: &str| -> Result<Option<i64>> {
        Ok(query.query_row(params![id, key], |r| r.get(0)).optional()?)
    };
    let html = options["html_handling"]
        .as_str()
        .unwrap_or("auto-trailing-slash");
    let matched = resolve(local, html, &mut lookup)?;
    let (blob, mut canonical, status) = if let Some((id, canonical)) = matched {
        (id, canonical, 200)
    } else {
        // With a script, an ordinary miss belongs to its fetch handler.
        // Binding calls explicitly opt into the configured fallback.
        let fallback =
            if binding || navigation(config, headers) || options["run_worker_first"].is_array() {
                fallback(local, &options["not_found_handling"], &mut lookup)?
            } else {
                None
            };
        let Some((id, status)) = fallback else {
            return Ok(redirect
                .is_some()
                .then(|| StatusCode::NOT_FOUND.into_response()));
        };
        (id, local.to_owned(), status)
    };
    if !matches!(*method, Method::GET | Method::HEAD) {
        return Ok(Some(StatusCode::METHOD_NOT_ALLOWED.into_response()));
    }
    if !base.is_empty() && canonical == "/" && html == "drop-trailing-slash" {
        canonical.clear();
    }
    let mut location =
        percent_encoding::utf8_percent_encode(&format!("{base}{canonical}"), REDIRECT_ENCODE)
            .to_string();
    if location != pathname {
        if let Some(q) = uri.query() {
            location.push('?');
            location.push_str(q)
        }
        return Ok(Some(
            Response::builder()
                .status(307)
                .header("location", location)
                .body(Body::empty())?,
        ));
    }
    let mut response = respond(db, blob, status, method, headers)?;
    rules.apply(uri, headers, &mut response);
    Ok(Some(response))
}

fn fallback(
    local: &str,
    mode: &Value,
    lookup: &mut impl FnMut(&str) -> Result<Option<i64>>,
) -> Result<Option<(i64, u16)>> {
    match mode.as_str() {
        Some("single-page-application") => return Ok(lookup("/index.html")?.map(|id| (id, 200))),
        Some("404-page") => {
            let mut path = local;
            while let Some((parent, _)) = path.rsplit_once('/') {
                if let Some(blob) = lookup(&format!("{parent}/404.html"))? {
                    return Ok(Some((blob, 404)));
                }
                path = parent;
            }
        }
        _ => {}
    }
    Ok(None)
}

fn resolve(
    path: &str,
    html: &str,
    lookup: &mut impl FnMut(&str) -> Result<Option<i64>>,
) -> Result<Option<(i64, String)>> {
    if html == "none" || !path.ends_with(".html") {
        let exact = lookup(path)?;
        if exact.is_some() || html == "none" {
            return Ok(exact.map(|id| (id, path.to_owned())));
        }
    }
    let stem = path
        .strip_suffix(".html")
        .or_else(|| path.strip_suffix('/'))
        .unwrap_or(path);
    let stem = stem.strip_suffix("/index").unwrap_or(stem);
    let page = format!("{stem}.html");
    let index = format!("{stem}/index.html");
    let directory_first =
        path.ends_with('/') || path.ends_with("/index.html") || path.ends_with("/index");
    let candidates = if directory_first {
        [&index, &page]
    } else {
        [&page, &index]
    };
    for candidate in candidates {
        if let Some(id) = lookup(candidate)? {
            let slash = stem.is_empty()
                || html == "force-trailing-slash"
                || (html == "auto-trailing-slash" && candidate == &index);
            let canonical = if slash {
                format!("{stem}/")
            } else {
                stem.to_owned()
            };
            // An exact file at the redirect destination takes precedence.
            // Avoid redirecting an HTML file to an unrelated asset.
            if canonical != path && lookup(&canonical)?.is_some() {
                continue;
            }
            return Ok(Some((id, canonical)));
        }
    }
    Ok(lookup(path)?.map(|id| (id, path.to_owned())))
}

fn respond(
    db: &Connection,
    blob: i64,
    status: u16,
    method: &Method,
    headers: &HeaderMap,
) -> Result<Response> {
    let (hash, mime, size): (String, Option<String>, usize) = db.query_row(
        "SELECT hash,mime,length(data) FROM asset_blobs WHERE id=?",
        [blob],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let etag = format!("\"{hash}\"");
    let mut response = Response::builder().status(status).header("etag", &etag);
    if !headers.contains_key("authorization") && !headers.contains_key("range") {
        response = response.header("cache-control", "public, max-age=0, must-revalidate");
    }
    if let Some(mime) = mime {
        response = response.header("content-type", mime)
    }
    if status == 200
        && headers
            .get_all("if-none-match")
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|s| s.split(','))
            .map(str::trim)
            .any(|tag| tag == "*" || tag.strip_prefix("W/").unwrap_or(tag) == etag)
    {
        return Ok(response.status(304).body(Body::empty())?);
    }
    response = response.header("content-length", size);
    // Cache by immutable blob ID so the same path can safely change versions.
    // Keep at most 64 MiB or 1,024 entries on this connection, evicting oldest first.
    let hit = db.execute(
        "INSERT INTO temp.asset_cache(blob,data)
         SELECT id,data FROM asset_blobs WHERE id=?1
         AND NOT EXISTS(SELECT 1 FROM temp.asset_cache WHERE blob=?1)",
        [blob],
    )? == 0;
    if !hit {
        db.execute(
            "DELETE FROM temp.asset_cache WHERE rowid IN
             (SELECT id FROM (SELECT rowid AS id, sum(length(data)) OVER (ORDER BY rowid DESC) AS bytes,
                row_number() OVER (ORDER BY rowid DESC) AS position FROM temp.asset_cache)
              WHERE bytes>67108864 OR position>1024)",
            [],
        )?;
    }
    let body = if method == Method::HEAD {
        Body::empty()
    } else {
        let data: Vec<u8> = db.query_row(
            "SELECT data FROM temp.asset_cache WHERE blob=?",
            [blob],
            |r| r.get(0),
        )?;
        Body::from(data)
    };
    Ok(response
        .header("cf-cache-status", if hit { "HIT" } else { "MISS" })
        .body(body)?)
}
