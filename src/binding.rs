// workerd R2 bindings use a JSON header for reads, a length-prefixed JSON
// envelope for writes and a JSON prefix followed by raw bytes for responses.
use crate::s3::{Failure, byte_range, checksum, common_prefix, multipart, response};
use anyhow::{Context, Result};
use axum::{body::Body, http::HeaderMap, response::Response};
use base64::{Engine, engine::general_purpose::STANDARD};
use md5::{Digest, Md5};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

const HTTP_FIELDS: [(&str, &str); 5] = [
    ("contentType", "content-type"),
    ("contentLanguage", "content-language"),
    ("contentEncoding", "content-encoding"),
    ("contentDisposition", "content-disposition"),
    ("cacheControl", "cache-control"),
];

fn reply(value: &Value, error: Option<(u16, u32, &str)>) -> Result<Response> {
    let data = if value.is_null() {
        vec![]
    } else {
        serde_json::to_vec(value)?
    };
    let mut res = Response::builder().header("cf-r2-metadata-size", data.len());
    if let Some((status, code, message)) = error {
        res = res.status(status).header(
            "cf-r2-error",
            json!({"version":1,"v4code":code,"message":message}).to_string(),
        );
    }
    Ok(res.body(Body::from(data))?)
}

fn properties(key: &str, size: usize, etag: &str, time: i64, metadata: &str) -> Result<Value> {
    let fields: Value = serde_json::from_str(metadata)?;
    let mut http = json!({});
    for (field, header) in HTTP_FIELDS {
        if let Some(v) = fields.get(header) {
            http[field] = v.clone();
        }
    }
    let mut custom = vec![];
    if let Some(map) = fields.as_object() {
        for (k, v) in map {
            if let Some(name) = k.strip_prefix("x-amz-meta-") {
                custom.push(json!({"k":name,"v":v}));
            }
        }
    }
    // A composite multipart ETag is not a hex MD5 checksum.
    let mut checksums = if etag.len() == 32 {
        json!({"0":etag})
    } else {
        json!({})
    };
    for (index, algo) in ["sha1", "sha256", "sha384", "sha512"]
        .into_iter()
        .enumerate()
    {
        let header = if matches!(algo, "sha1" | "sha256") {
            format!("x-amz-checksum-{algo}")
        } else {
            format!(":{algo}")
        };
        if let Some(value) = fields[header].as_str().filter(|s| !s.contains('-')) {
            checksums[(index + 1).to_string()] = json!(hex::encode(STANDARD.decode(value)?));
        }
    }
    Ok(
        json!({"name":key,"version":format!("{time}-{etag}"),"size":size,"uploaded":time,"etag":etag,
        "httpFields":http,"customFields":custom,"checksums":checksums}),
    )
}

fn matches_etag(tags: &Value, etag: &str) -> bool {
    tags.as_array().is_some_and(|tags| {
        tags.iter()
            .any(|tag| tag["type"] == "wildcard" || tag["value"] == etag)
    })
}

fn number(v: &Value) -> Option<u64> {
    v.as_u64().or_else(|| v.as_str()?.parse().ok())
}

fn metadata(req: &Value) -> Result<Value> {
    let mut metadata = json!({});
    for (field, header) in HTTP_FIELDS {
        if let Some(v) = req["httpFields"].get(field) {
            metadata[header] = v.clone();
        }
    }
    if let Some(fields) = req["customFields"].as_array() {
        for field in fields {
            let name = field["k"].as_str().context("Missing custom key")?;
            metadata[format!("x-amz-meta-{name}")] = field["v"].clone();
        }
    }
    Ok(metadata)
}

fn multipart_request(
    db: &mut Connection,
    bucket: &str,
    key: &str,
    method: &str,
    req: &Value,
    data: &[u8],
) -> Result<Response> {
    let now = crate::control::now();
    multipart::init(db, bucket, now)?;
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let value = if method == "createMultipartUpload" {
        let id = multipart::create(&tx, bucket, key, &metadata(req)?.to_string(), now)?;
        json!({"uploadId":id})
    } else {
        let invalid = Failure(400, "InvalidArgument");
        let id = req["uploadId"].as_str().ok_or(invalid)?;
        let upload = multipart::Upload::open(&tx, bucket, key, id, now)?;
        match method {
            "uploadPart" => {
                let (etag, _, _) =
                    upload.put(number(&req["partNumber"]).ok_or(invalid)?, data, None)?;
                json!({"etag":etag})
            }
            "abortMultipartUpload" => {
                upload.abort()?;
                Value::Null
            }
            "completeMultipartUpload" => {
                let mut parts = Vec::new();
                for part in req["parts"].as_array().ok_or(invalid)? {
                    parts.push(multipart::Part {
                        number: number(&part["part"]).ok_or(invalid)?,
                        tag: part["etag"].as_str().ok_or(invalid)?.to_string(),
                        checksum: None,
                    });
                }
                let object = upload.complete(&parts)?;
                properties(
                    key,
                    object.size,
                    &object.etag,
                    object.uploaded,
                    &object.metadata,
                )?
            }
            _ => return Err(invalid.into()),
        }
    };
    tx.commit()?;
    reply(&value, None)
}

fn list(db: &Connection, bucket: &str, req: &Value) -> Result<Response> {
    let prefix = req["prefix"].as_str().unwrap_or("");
    let delimiter = req["delimiter"].as_str().unwrap_or("");
    let after = req["cursor"]
        .as_str()
        .or(req["startAfter"].as_str())
        .unwrap_or("");
    let limit = number(&req["limit"]).unwrap_or(1000).clamp(1, 1000) as usize;
    let mut stmt = db.prepare(
        "SELECT key,length(data),etag,uploaded,metadata FROM objects
         WHERE bucket=? AND key>=? AND key>? ORDER BY key",
    )?;
    let mut rows = stmt.query(params![bucket, prefix, after])?;
    let mut objects = vec![];
    let mut prefixes = vec![];
    let mut cursor = after.to_owned();
    let mut truncated = false;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        if !key.starts_with(prefix) {
            break;
        }
        // Each group consumes a single slot. Skip its remaining children
        // before testing for another page, including after a cursor resume.
        let group = common_prefix(&key, prefix, delimiter);
        if group.is_some_and(|p| p <= cursor.as_str()) {
            continue;
        }
        if objects.len() + prefixes.len() == limit {
            truncated = true;
            break;
        }
        if let Some(group) = group {
            cursor = group.to_owned();
            prefixes.push(cursor.clone());
        } else {
            objects.push(properties(
                &key,
                row.get(1)?,
                &row.get::<_, String>(2)?,
                row.get(3)?,
                &row.get::<_, String>(4)?,
            )?);
            cursor = key;
        }
    }
    let mut page = json!({"objects":objects,"truncated":truncated,"delimitedPrefixes":prefixes});
    if truncated {
        page["cursor"] = cursor.into();
    }
    reply(&page, None)
}

pub fn handle(
    db: &mut Connection,
    bucket: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<Response> {
    let (meta, data) = if let Some(raw) = headers.get("cf-r2-request") {
        (raw.as_bytes(), body)
    } else {
        let n = headers
            .get("cf-r2-metadata-size")
            .context("Missing length")?
            .to_str()?
            .parse()?;
        body.split_at_checked(n).context("Bad metadata length")?
    };
    let req: Value = serde_json::from_slice(meta)?;
    let method = req["method"].as_str().context("Missing method")?;
    let key = req["object"].as_str().unwrap_or("");
    if req.get("ssec").is_some()
        || req
            .get("storageClass")
            .is_some_and(|v| v != "Standard" && v != "")
    {
        return reply(
            &Value::Null,
            Some((501, 10001, "Unsupported binding options")),
        );
    }
    if matches!(
        method,
        "createMultipartUpload" | "uploadPart" | "abortMultipartUpload" | "completeMultipartUpload"
    ) {
        return multipart_request(db, bucket, key, method, &req, data).or_else(|e| {
            if let Some(Failure(status, message)) = e.downcast_ref::<Failure>() {
                let code = match *message {
                    "NoSuchUpload" => 10024,
                    "EntityTooSmall" => 10011,
                    "EntityTooLarge" => 100100,
                    _ => 10025,
                };
                reply(&Value::Null, Some((*status, code, message)))
            } else {
                Err(e)
            }
        });
    }
    if method == "list" {
        return list(db, bucket, &req);
    }
    let tx = db.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    if method == "delete" {
        let keys = if let Some(items) = req["objects"].as_array() {
            items.iter().filter_map(Value::as_str).collect()
        } else {
            vec![key]
        };
        let now = crate::control::now();
        for k in keys {
            crate::queues::delete_object(&tx, bucket, k, now)?;
        }
        tx.commit()?;
        return reply(&Value::Null, None);
    }
    if !matches!(method, "put" | "head" | "get") {
        return reply(
            &Value::Null,
            Some((501, 10001, "Unsupported binding operation")),
        );
    }
    let old: Option<(String, i64, String, usize)> = tx
        .query_row(
            "SELECT etag,uploaded,metadata,length(data) FROM objects WHERE bucket=? AND key=?",
            params![bucket, key],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let cond = &req["onlyIf"];
    let mut props = Value::Null;
    let mut allowed = cond.get("etagMatches").is_none();
    if let Some((etag, time, meta, len)) = &old {
        props = properties(key, *len, etag, *time, meta)?;
        let time = if cond["secondsGranularity"] == true {
            time / 1000 * 1000
        } else {
            *time
        } as u64;
        allowed = (allowed || matches_etag(&cond["etagMatches"], etag))
            && !matches_etag(&cond["etagDoesNotMatch"], etag)
            && number(&cond["uploadedBefore"]).is_none_or(|v| time <= v)
            && number(&cond["uploadedAfter"]).is_none_or(|v| time > v);
    } else if method != "put" {
        return reply(&Value::Null, Some((404, 10007, "Missing key")));
    }
    if !allowed {
        return reply(&props, Some((412, 10031, "Precondition failed")));
    }
    if method == "put" {
        let mut fields = metadata(&req)?;
        let md5 = Md5::digest(data);
        let etag = hex::encode(md5);
        for algo in ["md5", "sha1", "sha256", "sha384", "sha512"] {
            let Some(expected) = req[algo].as_str() else {
                continue;
            };
            let actual = match algo {
                "md5" => STANDARD.encode(md5),
                "sha384" => STANDARD.encode(sha2::Sha384::digest(data)),
                "sha512" => STANDARD.encode(sha2::Sha512::digest(data)),
                _ => checksum::value(algo, data)?,
            };
            let encoded = if algo == "md5" {
                actual.clone()
            } else {
                hex::encode(STANDARD.decode(&actual)?)
            };
            if expected != encoded {
                return reply(&Value::Null, Some((400, 10037, "BadDigest")));
            }
            match algo {
                "md5" => (),
                "sha256" | "sha1" => fields[format!("x-amz-checksum-{algo}")] = json!(actual),
                _ => fields[format!(":{algo}")] = json!(actual),
            }
        }
        let metadata = fields.to_string();
        let now = crate::control::now();
        tx.execute("INSERT OR REPLACE INTO objects(bucket,key,data,etag,uploaded,metadata) VALUES(?,?,?,?,?,?)",
            params![bucket,key,data,etag,now,metadata])?;
        tx.commit()?;
        return reply(&properties(key, data.len(), &etag, now, &metadata)?, None);
    }
    if method == "head" {
        return reply(&props, None);
    }
    let size = props["size"].as_u64().unwrap();
    let (start, length) = if let Some(header) = req["rangeHeader"].as_str() {
        let Some((start, end)) = byte_range(header, size as usize) else {
            return reply(&Value::Null, Some((416, 10039, "Invalid range")));
        };
        (start as u64, (end - start + 1) as u64)
    } else if let Some(range) = req.get("range") {
        let start = number(&range["offset"])
            .unwrap_or_else(|| size.saturating_sub(number(&range["suffix"]).unwrap_or(size)));
        let length = number(&range["length"])
            .unwrap_or(size)
            .min(size.saturating_sub(start));
        (start, length)
    } else {
        (0, size)
    };
    if req.get("range").is_some() || req.get("rangeHeader").is_some() {
        if length == 0 {
            return reply(&Value::Null, Some((416, 10039, "Invalid range")));
        }
        props["range"] = json!({"offset":start,"length":length});
    }
    let prefix = serde_json::to_vec(&props)?;
    Ok(Response::builder()
        .header("cf-r2-metadata-size", prefix.len())
        .header("content-length", prefix.len() + length as usize)
        .body(response::read(
            &tx,
            bucket,
            key,
            start as usize,
            length as usize,
            prefix,
        )?)?)
}
