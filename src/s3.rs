//! Local path-style S3 endpoint. The Worker adapter reads the same objects table.
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

use anyhow::{Result, ensure};
use axum::{
    body::Body,
    http::{HeaderMap, Method, Uri},
    response::Response,
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use chrono::{DateTime, NaiveDateTime, SecondsFormat, Utc};
use hmac::{Hmac, Mac};
use md5::Md5;
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

const ENDPOINT: &str = "/cdn-cgi/local/r2/s3/";
const ACCESS: &str = "tinyflare-dev";
const SECRET: &str = "local-test-only";
const ESCAPE: &percent_encoding::AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

type Metadata = BTreeMap<String, String>;

fn encode(value: &str) -> String {
    utf8_percent_encode(value, ESCAPE).to_string()
}

mod auth;
pub(crate) mod checksum;
pub(crate) mod multipart;
pub(crate) mod response;
mod session;
mod uploads;

type Query = BTreeMap<String, String>;
const INVALID: Failure = Failure(400, "InvalidArgument");
const UNSUPPORTED: Failure = Failure(501, "NotImplemented");
const NS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

#[derive(Debug, Clone, Copy)]
pub(crate) struct Failure(pub u16, pub &'static str);
impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.1)
    }
}
impl std::error::Error for Failure {}

fn timestamp(ms: i64) -> Result<String> {
    Ok(DateTime::from_timestamp_millis(ms)
        .ok_or(INVALID)?
        .to_rfc3339_opts(SecondsFormat::Millis, true))
}

fn xml(status: u16, text: String) -> Result<Response> {
    Ok(Response::builder()
        .status(status)
        .header("content-type", "application/xml")
        .body(Body::from(text))?)
}

fn error(status: u16, code: &str) -> Result<Response> {
    xml(
        status,
        format!("<Error><Code>{code}</Code><Message>{code}</Message></Error>"),
    )
}

fn metadata_header(name: &str) -> bool {
    matches!(
        name,
        "content-type"
            | "content-language"
            | "content-disposition"
            | "content-encoding"
            | "cache-control"
            | "expires"
    ) || name.starts_with("x-amz-meta-")
}

fn matches_etag(value: &str, etag: Option<&str>) -> bool {
    etag.is_some_and(|tag| {
        value.split(',').map(str::trim).any(|item| {
            item == "*" || item.strip_prefix('"').and_then(|s| s.strip_suffix('"')) == Some(tag)
        })
    })
}

fn precondition(
    headers: &HeaderMap,
    object: Option<(&str, i64)>,
    read: bool,
    source: bool,
) -> Option<u16> {
    let field = |name: &str| {
        let key = if source {
            format!("x-amz-copy-source-{name}")
        } else {
            name.to_string()
        };
        headers.get(key)?.to_str().ok()
    };
    let time = |name: &str| {
        httpdate::parse_http_date(field(name)?)
            .ok()
            .map(DateTime::<Utc>::from)
            .map(|t| t.timestamp())
    };
    let tag = object.map(|v| v.0);
    if let Some(value) = field("if-match") {
        if !matches_etag(value, tag) {
            return Some(412);
        }
    } else if let Some(date) = time("if-unmodified-since")
        && object.is_some_and(|(_, ms)| ms / 1000 > date)
    {
        return Some(412);
    }
    let unchanged = if let Some(value) = field("if-none-match") {
        matches_etag(value, tag)
    } else {
        time("if-modified-since")
            .is_some_and(|date| object.is_some_and(|(_, ms)| ms / 1000 <= date))
    };
    unchanged.then_some(if read { 304 } else { 412 })
}

fn condition(db: &Connection, bucket: &str, key: &str, headers: &HeaderMap) -> Result<()> {
    let current: Option<(String, i64)> = db
        .query_row(
            "SELECT etag,uploaded FROM objects WHERE bucket=? AND key=?",
            [bucket, key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    ensure!(
        precondition(
            headers,
            current.as_ref().map(|(tag, time)| (tag.as_str(), *time)),
            false,
            false
        )
        .is_none(),
        Failure(412, "PreconditionFailed")
    );
    Ok(())
}

fn metadata(headers: &HeaderMap) -> Result<Metadata> {
    let mut metadata = Metadata::new();
    let mut custom_size = 0;
    for (name, value) in headers {
        if let Some(key) = name.as_str().strip_prefix("x-amz-meta-") {
            custom_size += key.len() + value.as_bytes().len();
            ensure!(custom_size <= 8192, Failure(400, "MetadataTooLarge"));
        }
        if metadata_header(name.as_str()) || name.as_str().starts_with("x-amz-checksum-") {
            metadata.insert(
                name.to_string(),
                value.to_str().map_err(|_| INVALID)?.to_owned(),
            );
        }
    }
    Ok(metadata)
}

struct Source {
    bucket: String,
    key: String,
    data: Vec<u8>,
    metadata: String,
}

fn copy_source(headers: &HeaderMap) -> Result<(String, String)> {
    let raw = headers["x-amz-copy-source"].to_str().map_err(|_| INVALID)?;
    ensure!(!raw.contains('?'), UNSUPPORTED);
    let path = percent_decode_str(raw).decode_utf8().map_err(|_| INVALID)?;
    let (bucket, key) = path
        .strip_prefix('/')
        .unwrap_or(&path)
        .split_once('/')
        .ok_or(INVALID)?;
    Ok((bucket.to_owned(), key.to_owned()))
}

fn source(
    db: &Connection,
    buckets: &BTreeSet<String>,
    headers: &HeaderMap,
    part: bool,
) -> Result<Source> {
    let (bucket, key) = copy_source(headers)?;
    ensure!(buckets.contains(&bucket), Failure(404, "NoSuchBucket"));
    let (size, metadata, etag, uploaded): (usize, String, String, i64) = db
        .query_row(
            "SELECT length(data),metadata,etag,uploaded FROM objects WHERE bucket=? AND key=?",
            [&bucket, &key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?
        .ok_or(Failure(404, "NoSuchKey"))?;
    ensure!(
        precondition(headers, Some((&etag, uploaded)), false, true).is_none(),
        Failure(412, "PreconditionFailed")
    );
    let data = if let Some(range) = headers.get("x-amz-copy-source-range") {
        ensure!(part, INVALID);
        let range = range
            .to_str()
            .map_err(|_| INVALID)?
            .strip_prefix("bytes=")
            .ok_or(INVALID)?;
        let (start, end) = range.split_once('-').ok_or(INVALID)?;
        let start = start.parse::<usize>().map_err(|_| INVALID)?;
        let end = end.parse::<usize>().map_err(|_| INVALID)?;
        ensure!(start <= end && end < size, Failure(416, "InvalidRange"));
        db.query_row(
            "SELECT substr(data,?,?) FROM objects WHERE bucket=? AND key=?",
            params![start + 1, end - start + 1, bucket, key],
            |r| r.get(0),
        )?
    } else {
        db.query_row(
            "SELECT data FROM objects WHERE bucket=? AND key=?",
            [&bucket, &key],
            |r| r.get(0),
        )?
    };
    Ok(Source {
        bucket,
        key,
        data,
        metadata,
    })
}

fn put(
    db: &mut Connection,
    buckets: &BTreeSet<String>,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    body: &[u8],
    now: i64,
) -> Result<Response> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    condition(&tx, bucket, key, headers)?;
    let copied;
    let copy = headers.contains_key("x-amz-copy-source");
    let (data, meta) = if copy {
        ensure!(body.is_empty(), INVALID);
        copied = source(&tx, buckets, headers, false)?;
        let mut meta = match headers
            .get("x-amz-metadata-directive")
            .map(|v| v.as_bytes())
        {
            Some(b"REPLACE") => metadata(headers)?,
            None | Some(b"COPY") => {
                let mut fields = serde_json::from_str::<Metadata>(&copied.metadata)?;
                fields.retain(|name, _| metadata_header(name));
                fields
            }
            _ => return Err(INVALID.into()),
        };
        // The notification trigger needs the immediate source even on REPLACE.
        meta.insert(
            ":copySource".into(),
            serde_json::json!({"bucket":copied.bucket, "object":copied.key}).to_string(),
        );
        (copied.data.as_slice(), meta)
    } else {
        (body, metadata(headers)?)
    };
    let etag = hex::encode(Md5::digest(data));
    let meta = serde_json::to_string(&meta)?;
    tx.execute("INSERT OR REPLACE INTO objects(bucket,key,data,etag,uploaded,metadata) VALUES(?,?,?,?,?,?)",
        params![bucket,key,data,etag,now,meta])?;
    tx.commit()?;
    if copy {
        return copy_result("CopyObjectResult", &etag, now, "");
    }
    tagged(&etag, headers)
}

fn tagged(etag: &str, headers: &HeaderMap) -> Result<Response> {
    let mut response = Response::builder();
    for (name, value) in headers {
        if name.as_str().starts_with("x-amz-checksum-") {
            response = response.header(name, value);
        }
    }
    Ok(response
        .header("etag", format!("\"{etag}\""))
        .body(Body::empty())?)
}

fn copy_result(root: &str, etag: &str, time: i64, extra: &str) -> Result<Response> {
    xml(
        200,
        format!(
            r#"<{root} xmlns="{NS}"><LastModified>{}</LastModified><ETag>"{etag}"</ETag>{extra}</{root}>"#,
            timestamp(time)?
        ),
    )
}

// Return inclusive bounds for a single bytes range.
pub(crate) fn byte_range(value: &str, size: usize) -> Option<(usize, usize)> {
    let last = size.checked_sub(1)?;
    let (a, b) = value.strip_prefix("bytes=")?.split_once('-')?;
    if a.is_empty() {
        let count = b.parse::<usize>().ok()?;
        return (count > 0).then_some((size.saturating_sub(count), last));
    }
    let start = a.parse::<usize>().ok()?;
    let end = if b.is_empty() {
        last
    } else {
        b.parse::<usize>().ok()?.min(last)
    };
    (start <= end).then_some((start, end))
}

fn get(
    db: &Connection,
    bucket: &str,
    key: &str,
    headers: &HeaderMap,
    head: bool,
    part: Option<usize>,
) -> Result<Response> {
    let object = db
        .query_row(
            "SELECT etag,uploaded,metadata,length(data)
         FROM objects WHERE bucket=? AND key=?",
            params![bucket, key],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, usize>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((etag, uploaded, metadata, size)) = object else {
        return error(404, "NoSuchKey");
    };
    let modified = DateTime::from_timestamp_millis(uploaded)
        .ok_or_else(|| anyhow::anyhow!("invalid upload time"))?;
    let mut response = Response::builder()
        .header("etag", format!("\"{etag}\""))
        .header("last-modified", httpdate::fmt_http_date(modified.into()))
        .header("accept-ranges", "bytes");
    match precondition(headers, Some((&etag, uploaded)), true, false) {
        Some(304) => return Ok(response.status(304).body(Body::empty())?),
        Some(_) => return error(412, "PreconditionFailed"),
        None => (),
    }
    let metadata = serde_json::from_str::<Metadata>(&metadata)?;
    let checksum = headers.contains_key("x-amz-checksum-mode")
        && !headers.contains_key("range")
        && part.is_none();
    for (name, value) in &metadata {
        if metadata_header(name) || (checksum && name.starts_with("x-amz-checksum-")) {
            response = response.header(name, value);
        }
    }
    let mut offset = 0;
    let mut length = size;
    if let Some(number) = part {
        ensure!(
            !headers.contains_key("range") && (1..=10000).contains(&number),
            INVALID
        );
        if let Some(parts) = metadata.get(":parts") {
            let sizes: Vec<usize> = serde_json::from_str(parts)?;
            length = *sizes.get(number - 1).ok_or(Failure(416, "InvalidRange"))?;
            let start: usize = sizes[..number - 1].iter().sum();
            response = response
                .header("x-amz-mp-parts-count", sizes.len())
                .status(206);
            if length > 0 {
                response = response.header(
                    "content-range",
                    format!("bytes {start}-{}/{size}", start + length - 1),
                );
            }
            offset = start;
        } else {
            ensure!(number == 1, Failure(416, "InvalidRange"));
        }
    } else if let Some(range) = headers.get("range") {
        let Some((start, end)) = byte_range(range.to_str().unwrap_or_default(), size) else {
            let mut failed = error(416, "InvalidRange")?;
            failed
                .headers_mut()
                .insert("content-range", format!("bytes */{size}").parse()?);
            return Ok(failed);
        };
        response = response
            .status(206)
            .header("content-range", format!("bytes {start}-{end}/{size}"));
        length = end - start + 1;
        offset = start;
    }
    let body = if head {
        Body::empty()
    } else {
        response::read(db, bucket, key, offset, length, vec![])?
    };
    Ok(response.header("content-length", length).body(body)?)
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('\r', "&#13;")
}

pub(crate) fn common_prefix<'a>(key: &'a str, prefix: &str, delimiter: &str) -> Option<&'a str> {
    if delimiter.is_empty() {
        return None;
    }
    let offset = key.strip_prefix(prefix)?.find(delimiter)?;
    Some(&key[..prefix.len() + offset + delimiter.len()])
}

fn list(db: &Connection, bucket: &str, query: &Query) -> Result<Response> {
    let param = |name: &str| query.get(name).map(String::as_str);
    ensure!(param("list-type") == Some("2"), UNSUPPORTED);
    let delimiter = param("delimiter").unwrap_or("");
    let prefix = param("prefix").unwrap_or("");
    let Ok(limit) = param("max-keys").unwrap_or("1000").parse::<usize>() else {
        return error(400, "InvalidArgument");
    };
    let limit = limit.min(1000);
    let after = if let Some(token) = param("continuation-token") {
        let Some(key) = URL_SAFE_NO_PAD
            .decode(token)
            .ok()
            .and_then(|b| String::from_utf8(b).ok())
        else {
            return error(400, "InvalidArgument");
        };
        key
    } else {
        param("start-after").unwrap_or("").to_owned()
    };
    let url_encoded = param("encoding-type") == Some("url");
    let render = |s: &str| if url_encoded { encode(s) } else { escape(s) };
    let mut result = format!(
        "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{}</Name><Prefix>{}</Prefix><MaxKeys>{limit}</MaxKeys>",
        escape(bucket),
        render(prefix)
    );
    if url_encoded {
        result.push_str("<EncodingType>url</EncodingType>");
    }
    if !delimiter.is_empty() {
        write!(result, "<Delimiter>{}</Delimiter>", render(delimiter))?;
    }
    let mut statement = db.prepare(
        "SELECT key,etag,uploaded,length(data) FROM objects
         WHERE bucket=? AND key>=? AND key>? ORDER BY key",
    )?;
    let mut rows = statement.query(params![bucket, prefix, after])?;
    let mut count = 0;
    let mut last = String::new();
    let mut truncated = false;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        // SQLite's binary key order keeps all literal prefix matches together.
        if !key.starts_with(prefix) {
            break;
        }
        let group = common_prefix(&key, prefix, delimiter);
        if group.is_some_and(|p| p <= after.as_str() || p == last) {
            continue;
        }
        if count == limit {
            truncated = count > 0;
            break;
        }
        if let Some(group) = group {
            write!(
                result,
                "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                render(group)
            )?;
            last = group.to_string();
            count += 1;
            continue;
        }
        let etag: String = row.get(1)?;
        let time = DateTime::from_timestamp_millis(row.get(2)?)
            .ok_or_else(|| anyhow::anyhow!("invalid upload time"))?
            .to_rfc3339_opts(SecondsFormat::Millis, true);
        let size: usize = row.get(3)?;
        write!(
            result,
            "<Contents><Key>{}</Key><LastModified>{time}</LastModified><ETag>\"{}\"</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass></Contents>",
            render(&key),
            escape(&etag)
        )?;
        last = key;
        count += 1;
    }
    if truncated {
        write!(
            result,
            "<NextContinuationToken>{}</NextContinuationToken>",
            URL_SAFE_NO_PAD.encode(last)
        )?;
    }
    write!(
        result,
        "<KeyCount>{count}</KeyCount><IsTruncated>{truncated}</IsTruncated></ListBucketResult>"
    )?;
    xml(200, result)
}

pub fn handle(
    db: &mut Connection,
    buckets: &BTreeSet<String>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    test_clock: bool,
) -> Result<Response> {
    if uri.path().starts_with("/client/v4/") {
        return session::credentials(buckets, method, uri, headers, body, test_clock);
    }
    dispatch(db, buckets, method, uri, headers.clone(), body, test_clock).or_else(|e| {
        if let Some(Failure(status, code)) = e.downcast_ref::<Failure>() {
            error(*status, code)
        } else {
            Err(e)
        }
    })
}

fn dispatch(
    db: &mut Connection,
    buckets: &BTreeSet<String>,
    method: &Method,
    uri: &Uri,
    mut headers: HeaderMap,
    body: &[u8],
    test_clock: bool,
) -> Result<Response> {
    let path = percent_decode_str(uri.path())
        .decode_utf8()
        .map_err(|_| Failure(400, "InvalidURI"))?;
    let mut query = Query::new();
    for (k, v) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        ensure!(
            query.insert(k.into_owned(), v.into_owned()).is_none(),
            INVALID
        );
    }
    let (body, now) = auth::verify(method, &path, &mut query, &mut headers, body, test_clock)?;
    query.remove("x-id");
    // R2 ignores Range on HeadObject, but signed headers still need verification.
    if *method == Method::HEAD {
        headers.remove("range");
    }
    let resource = path.strip_prefix(ENDPOINT).ok_or(INVALID)?;
    let (bucket, key) = resource.split_once('/').unwrap_or((resource, ""));
    ensure!(buckets.contains(bucket), Failure(404, "NoSuchBucket"));
    ensure!(key.len() <= 1024, Failure(400, "InvalidObjectName"));
    // Botocore requests stored checksums on normal reads. Objects created
    // through the Worker binding may only have an ETag, with no checksum.
    if let Some(mode) = headers.get("x-amz-checksum-mode") {
        ensure!(
            matches!(*method, Method::GET | Method::HEAD) && mode == "ENABLED",
            INVALID
        );
    }
    for name in headers.keys().map(|n| n.as_str()) {
        if name.starts_with("x-amz-") && !name.starts_with("x-amz-meta-") {
            ensure!(headers.get_all(name).iter().count() == 1, INVALID);
            ensure!(
                matches!(
                    name,
                    "x-amz-date"
                        | "x-amz-content-sha256"
                        | "x-amz-decoded-content-length"
                        | "x-amz-trailer"
                        | "x-amz-checksum-algorithm"
                        | "x-amz-checksum-mode"
                        | "x-amz-checksum-type"
                        | "x-amz-checksum-sha1"
                        | "x-amz-checksum-crc64nvme"
                        | "x-amz-checksum-crc32"
                        | "x-amz-checksum-crc32c"
                        | "x-amz-checksum-sha256"
                        | "x-amz-sdk-checksum-algorithm"
                        | "x-amz-copy-source"
                        | "x-amz-copy-source-range"
                        | "x-amz-copy-source-if-match"
                        | "x-amz-copy-source-if-none-match"
                        | "x-amz-copy-source-if-modified-since"
                        | "x-amz-copy-source-if-unmodified-since"
                        | "x-amz-metadata-directive"
                        | "x-amz-storage-class"
                ),
                UNSUPPORTED
            );
        }
    }
    if let Some(algo) = headers.get("x-amz-checksum-algorithm") {
        ensure!(
            method == Method::POST
                && query.contains_key("uploads")
                && matches!(
                    algo.as_bytes(),
                    b"SHA256" | b"SHA1" | b"CRC32" | b"CRC32C" | b"CRC64NVME"
                ),
            UNSUPPORTED
        );
    }
    if let Some(kind) = headers.get("x-amz-checksum-type") {
        ensure!(
            method == Method::POST
                && (query.contains_key("uploads") || query.contains_key("uploadId")),
            INVALID
        );
        if query.contains_key("uploads") {
            let algo = headers
                .get("x-amz-checksum-algorithm")
                .ok_or(INVALID)?
                .to_str()?
                .to_ascii_lowercase();
            ensure!(kind == checksum::kind(&algo), UNSUPPORTED);
        }
    }
    if let Some(class) = headers.get("x-amz-storage-class") {
        ensure!(class == "STANDARD", UNSUPPORTED);
    }
    if headers.contains_key("x-amz-copy-source") {
        ensure!(method == Method::PUT && !key.is_empty(), INVALID);
    }
    if key.is_empty() {
        return match *method {
            Method::GET if query.contains_key("uploads") => uploads::list(db, bucket, &query, now),
            Method::GET => list(db, bucket, &query),
            Method::HEAD if query.is_empty() => Ok(Response::new(Body::empty())),
            _ => error(405, "MethodNotAllowed"),
        };
    }
    if matches!(*method, Method::GET | Method::HEAD) && !query.contains_key("uploadId") {
        let part = query
            .remove("partNumber")
            .map(|n| n.parse::<usize>())
            .transpose()
            .map_err(|_| INVALID)?;
        ensure!(query.is_empty(), UNSUPPORTED);
        return get(db, bucket, key, &headers, method == Method::HEAD, part);
    }
    if !query.is_empty() {
        let request = uploads::Request {
            now,
            buckets,
            bucket,
            key,
            headers: &headers,
            query: &query,
        };
        return request.run(db, method, &body);
    }
    match *method {
        Method::PUT => put(db, buckets, bucket, key, &headers, &body, now),
        Method::DELETE => {
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            crate::queues::delete_object(&tx, bucket, key, now)?;
            tx.commit()?;
            Ok(Response::builder().status(204).body(Body::empty())?)
        }
        _ => error(405, "MethodNotAllowed"),
    }
}
