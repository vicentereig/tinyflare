//! Workers Direct Upload. A completed manifest is immutable. Publishing only
//! stores its completion token in the private configuration of a version.
use super::*;
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::collections::btree_map::Entry;

mod blake3;
mod routing;
mod rules;
pub(super) use routing::{fetch, serve};

const MAX_FILE: u64 = 25 * 1024 * 1024;

pub(super) fn init(db: &Connection) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS asset_sessions(
            id INTEGER PRIMARY KEY, account TEXT NOT NULL, script TEXT NOT NULL,
            upload TEXT UNIQUE, upload_until INTEGER, completion TEXT UNIQUE, complete_until INTEGER
         );
         CREATE TABLE IF NOT EXISTS asset_blobs(
            id INTEGER PRIMARY KEY, account TEXT NOT NULL, script TEXT NOT NULL, hash TEXT NOT NULL,
            mime TEXT, data BLOB NOT NULL, UNIQUE(account,script,hash)
         );
         CREATE TABLE IF NOT EXISTS asset_checks(
            blob INTEGER PRIMARY KEY REFERENCES asset_blobs ON DELETE CASCADE,
            extension TEXT
         );
         CREATE TABLE IF NOT EXISTS asset_paths(
            session INTEGER NOT NULL REFERENCES asset_sessions ON DELETE CASCADE,
            path TEXT NOT NULL, hash TEXT NOT NULL, size INTEGER NOT NULL,
            blob INTEGER REFERENCES asset_blobs, PRIMARY KEY(session,path)
         );
         CREATE INDEX IF NOT EXISTS asset_hashes ON asset_paths(session,hash);
         CREATE INDEX IF NOT EXISTS asset_pending ON asset_paths(session) WHERE blob IS NULL;
         CREATE TEMP TABLE IF NOT EXISTS asset_cache(blob INTEGER UNIQUE, data BLOB NOT NULL);",
    )?;
    Ok(())
}

pub(super) fn handle(
    db: &Connection,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Option<Response>> {
    let Some(rest) = uri
        .path()
        .trim_end_matches('/')
        .strip_prefix("/client/v4/accounts/")
    else {
        return Ok(None);
    };
    let parts: Vec<_> = rest.split('/').collect();
    let (account, script) = match parts.as_slice() {
        [
            account,
            "workers",
            "scripts",
            script,
            "assets-upload-session",
        ] => (*account, Some(*script)),
        [account, "workers", "assets", "upload"] => (*account, None),
        _ => return Ok(None),
    };
    let decode = |key: &str| {
        percent_encoding::percent_decode_str(key)
            .decode_utf8()
            .map(|s| s.into_owned())
            .map_err(|_| invalid())
    };
    let account = decode(account)?;
    if !upload::safe_name(&account) {
        return Err(invalid());
    }
    let bearer = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or_else(unauthorized)?;
    if method != Method::POST {
        return Err(reject(405, 10000, "Expected POST"));
    }
    let tx = db.unchecked_transaction()?;
    let result = if let Some(script) = script {
        if bearer != "tinyflare-local" {
            return Err(unauthorized());
        }
        let name = decode(script)?;
        Worker::new(&name)?;
        register(&tx, &account, &name, body)?
    } else {
        receive(&tx, &account, bearer, uri, headers, body)?
    };
    tx.commit()?;
    Ok(Some(result))
}

fn unauthorized() -> anyhow::Error {
    reject(401, 10000, "Invalid or expired asset credentials")
}

// A published version keeps its immutable manifest after the upload token
// expires. Only expose the path, digest and size on an explicit version read.
pub(super) fn manifest(db: &Connection, completion: &str) -> Result<Value> {
    let mut stmt = db.prepare(
        "SELECT path,hash,size FROM asset_paths
         WHERE session=(SELECT id FROM asset_sessions WHERE completion=?)",
    )?;
    let mut rows = stmt.query([completion])?;
    let mut manifest = json!({});
    while let Some(row) = rows.next()? {
        let path: String = row.get(0)?;
        let hash: String = row.get(1)?;
        let size: u64 = row.get(2)?;
        manifest[path] = json!({"hash":hash,"size":size});
    }
    Ok(manifest)
}

pub(super) fn validate(db: &Connection, account: &str, name: &str, config: &Value) -> Result<()> {
    let Some(assets) = config.get("assets") else {
        return Ok(());
    };
    let jwt = assets["jwt"].as_str().ok_or_else(invalid)?;
    let valid: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM asset_sessions WHERE account=? AND script=?
          AND completion=? AND complete_until>?
          AND NOT EXISTS(SELECT 1 FROM asset_paths p LEFT JOIN asset_checks c ON c.blob=p.blob
                         WHERE p.session=asset_sessions.id AND c.blob IS NULL))",
        params![account, name, jwt, crate::control::now() / 1000],
        |r| r.get(0),
    )?;
    if !valid {
        return Err(reject(
            400,
            10021,
            "Invalid or expired asset completion token",
        ));
    }
    routing::validate(assets)
}

// Clients may read exp to decide whether to restart an interrupted upload.
// The database checks the entire issued token (including the random signature)
// and its scope. No claims supplied by a client are trusted.
fn token() -> (String, i64) {
    let expires = crate::control::now() / 1000 + 3600;
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#);
    let claims =
        URL_SAFE_NO_PAD.encode(json!({"exp":expires,"jti":Uuid::new_v4().to_string()}).to_string());
    let data = format!("{header}.{claims}");
    let mut mac = Hmac::<Sha256>::new_from_slice(Uuid::new_v4().as_bytes()).unwrap();
    mac.update(data.as_bytes());
    (
        format!(
            "{data}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        ),
        expires,
    )
}

fn complete(db: &Connection, session: i64) -> Result<String> {
    let (jwt, expires) = token();
    db.execute(
        "UPDATE asset_sessions SET completion=?,complete_until=? WHERE id=?",
        params![jwt, expires, session],
    )?;
    Ok(jwt)
}

fn register(db: &Connection, account: &str, script: &str, body: &[u8]) -> Result<Response> {
    let request = object(body)?;
    let manifest = request["manifest"].as_object().ok_or_else(invalid)?;
    if manifest.len() > 100_000 {
        return Err(reject(400, 10021, "Too many assets"));
    }
    let (upload, expires) = token();
    db.execute(
        "INSERT INTO asset_sessions(account,script,upload,upload_until) VALUES(?,?,?,?)",
        params![account, script, upload, expires],
    )?;
    let session = db.last_insert_rowid();
    let mut add =
        db.prepare("INSERT INTO asset_paths(session,path,hash,size,blob) VALUES(?,?,?,?,?)")?;
    // Pre-integrity databases have no check records. Keep their published
    // versions readable, but request those bytes again for new manifests.
    let mut reused = db.prepare(
        "SELECT id,length(data),extension FROM asset_blobs JOIN asset_checks ON blob=id
         WHERE account=? AND script=? AND hash=?",
    )?;
    let mut hashes = BTreeMap::new();
    let mut buckets = vec![];
    let mut bucket = vec![];
    let mut bytes = 0;
    for (path, item) in manifest {
        let hash = item["hash"].as_str().ok_or_else(invalid)?;
        let size = item["size"].as_u64().ok_or_else(invalid)?;
        if hash.len() != 32
            || !hash.bytes().all(|c| c.is_ascii_hexdigit())
            || size > MAX_FILE
            || !path.starts_with('/')
            || matches!(path.as_str(), "/_headers" | "/_redirects")
            || path.ends_with('/')
            || path.contains("//")
            || path.contains('\\')
            || path.chars().any(char::is_control)
            || path.split('/').any(|s| matches!(s, "." | ".."))
        {
            return Err(invalid());
        }
        let (length, blob, extension) = match hashes.entry(hash) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let existing: Option<(i64, u64, Option<String>)> = reused
                    .query_row(params![account, script, hash], |r| {
                        Ok((r.get(0)?, r.get(1)?, r.get(2)?))
                    })
                    .optional()?;
                if let Some((id, length, extension)) = existing {
                    entry.insert((length, Some(id), extension))
                } else {
                    // Keep base64 and multipart overhead within the 64 MiB request limit.
                    if bucket.len() == 512 || bytes + size > 32 * 1024 * 1024 {
                        buckets.push(std::mem::take(&mut bucket));
                        bytes = 0;
                    }
                    bucket.push(hash);
                    bytes += size;
                    entry.insert((size, None, None))
                }
            }
        };
        if *length != size
            || extension
                .as_ref()
                .is_some_and(|ext| ext != file_extension(path))
        {
            return Err(invalid());
        }
        add.execute(params![session, path, hash, size, *blob])?;
    }
    if !bucket.is_empty() {
        buckets.push(bucket)
    }
    let jwt = if buckets.is_empty() {
        complete(db, session)?
    } else {
        upload
    };
    Ok(ok(json!({"jwt":jwt,"buckets":buckets})))
}

fn file_extension(path: &str) -> &str {
    Path::new(path)
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
}

fn verify(
    db: &Connection,
    session: i64,
    hash: &str,
    data: &[u8],
    encoded: &str,
) -> Result<Option<String>> {
    // Existing Tinyflare Direct Upload clients use SHA-256 truncated to 16 bytes.
    if hex::encode(&Sha256::digest(data)[..16]).eq_ignore_ascii_case(hash) {
        return Ok(None);
    }
    // Wrangler hashes canonical standard base64 followed by the extension
    // without the dot. Every alias of this blob must have the same suffix.
    let mut stmt = db.prepare_cached("SELECT path FROM asset_paths WHERE session=? AND hash=?")?;
    let mut paths = stmt.query_map(params![session, hash], |r| r.get::<_, String>(0))?;
    let first = paths.next().ok_or_else(invalid)??;
    let extension = file_extension(&first);
    for path in paths {
        if file_extension(&path?) != extension {
            return Err(invalid());
        }
    }
    let input = [encoded, extension].concat();
    if !blake3::prefix(input.as_bytes()).eq_ignore_ascii_case(hash) {
        return Err(reject(
            400,
            10021,
            "Asset hash does not match contents and extension",
        ));
    }
    Ok(Some(extension.to_owned()))
}

fn receive(
    db: &Connection,
    account: &str,
    bearer: &str,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    let (session, script, done): (i64, String, Option<String>) = db
        .query_row(
            "SELECT id,script,completion FROM asset_sessions
             WHERE account=? AND upload=? AND upload_until>?",
            params![account, bearer, crate::control::now() / 1000],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?
        .ok_or_else(unauthorized)?;
    let mut encoding = url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes())
        .filter(|(k, _)| k == "base64");
    if encoding.next().is_none_or(|(_, v)| v != "true") || encoding.next().is_some() {
        return Err(reject(400, 10021, "Asset upload requires base64=true"));
    }
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(invalid)?;
    for (hash, mime, encoded) in parts(content_type, body)? {
        let size: usize = db
            .query_row(
                "SELECT size FROM asset_paths WHERE session=? AND hash=?",
                params![session, hash],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(invalid)?;
        if encoded.len() != size.div_ceil(3) * 4 {
            return Err(invalid());
        }
        let data = STANDARD.decode(encoded).map_err(|_| invalid())?;
        if data.len() != size {
            return Err(invalid());
        }
        // Never overwrite bytes or metadata referenced by an earlier version.
        // Exact retries also recover a completion response lost after commit.
        let inserted = db.execute(
            "INSERT INTO asset_blobs(account,script,hash,mime,data) VALUES(?,?,?,?,?)
                    ON CONFLICT(account,script,hash) DO NOTHING",
            params![account, script, hash, mime, data],
        )?;
        let id = if inserted != 0 {
            db.last_insert_rowid()
        } else {
            db.query_row(
                "SELECT id FROM asset_blobs WHERE account=? AND script=? AND hash=? AND mime IS ? AND data=?",
                params![account, script, hash, mime, data],
                |r| r.get(0),
            ).optional()?.ok_or_else(conflict)?
        };
        let extension = verify(db, session, hash, &data, encoded)?;
        db.execute(
            "INSERT INTO asset_checks(blob,extension) VALUES(?,?) ON CONFLICT(blob) DO NOTHING",
            params![id, extension],
        )?;
        db.execute(
            "UPDATE asset_paths SET blob=? WHERE session=? AND hash=? AND blob IS NULL",
            params![id, session, hash],
        )?;
    }
    let pending: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM asset_paths WHERE session=? AND blob IS NULL)",
        [session],
        |r| r.get(0),
    )?;
    if pending {
        return Ok((StatusCode::ACCEPTED, ok(json!({}))).into_response());
    }
    let jwt = match done {
        Some(jwt) => jwt,
        None => complete(db, session)?,
    };
    Ok((StatusCode::CREATED, ok(json!({"jwt":jwt}))).into_response())
}

// Asset parts are ASCII base64, so a CRLF delimiter cannot occur in the
// payload. Preserve the full media type (including e.g. charset parameters).
type Part<'a> = (&'a str, Option<&'a str>, &'a str);
fn parts<'a>(content_type: &str, body: &'a [u8]) -> Result<Vec<Part<'a>>> {
    fn param<'a>(header: &'a str, key: &str) -> Option<&'a str> {
        header.split(';').skip(1).find_map(|p| {
            let (k, v) = p.trim().split_once('=')?;
            let v = v.trim();
            k.trim().eq_ignore_ascii_case(key).then_some(
                v.strip_prefix('"')
                    .and_then(|s| s.strip_suffix('"'))
                    .unwrap_or(v),
            )
        })
    }
    if !content_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("multipart/form-data")
    {
        return Err(reject(415, 10021, "Expected multipart/form-data"));
    }
    let boundary = param(content_type, "boundary")
        .filter(|s| !s.is_empty() && s.len() <= 70 && s.bytes().all(|b| b.is_ascii_graphic()))
        .ok_or_else(invalid)?;
    let delimiter = format!("\r\n--{boundary}");
    let mut rest = std::str::from_utf8(body)
        .map_err(|_| invalid())?
        .strip_prefix(&delimiter[2..])
        .ok_or_else(invalid)?;
    let mut seen = std::collections::HashSet::new();
    let mut parts = vec![];
    while !matches!(rest, "--" | "--\r\n") {
        let (head, tail) = rest
            .strip_prefix("\r\n")
            .and_then(|s| s.split_once("\r\n\r\n"))
            .ok_or_else(invalid)?;
        if head.len() > 16384 {
            return Err(invalid());
        }
        let mut name = None;
        let mut mime = None;
        for line in head.split("\r\n") {
            let (key, value) = line.split_once(':').ok_or_else(invalid)?;
            let value = value.trim();
            if key.eq_ignore_ascii_case("content-disposition") {
                if name.is_some()
                    || !value
                        .split(';')
                        .next()
                        .unwrap_or("")
                        .trim()
                        .eq_ignore_ascii_case("form-data")
                {
                    return Err(invalid());
                }
                name = Some(param(value, "name").ok_or_else(invalid)?);
            } else if key.eq_ignore_ascii_case("content-type") {
                if mime.is_some() || axum::http::HeaderValue::from_str(value).is_err() {
                    return Err(invalid());
                }
                mime = Some(value);
            }
        }
        let hash = name.ok_or_else(invalid)?;
        if !seen.insert(hash) || seen.len() > 100_000 {
            return Err(invalid());
        }
        let (encoded, next) = tail.split_once(&delimiter).ok_or_else(invalid)?;
        parts.push((
            hash,
            mime.filter(|m| !m.is_empty() && !m.eq_ignore_ascii_case("application/null")),
            encoded,
        ));
        rest = next;
    }
    if parts.is_empty() {
        return Err(invalid());
    }
    Ok(parts)
}
