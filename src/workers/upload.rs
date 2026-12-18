use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Deserialize, Serialize)]
pub(super) struct Module {
    pub name: String,
    pub content_type: String,
    content_base64: String,
}

impl Module {
    pub fn bytes(&self) -> Result<Vec<u8>> {
        STANDARD.decode(&self.content_base64).map_err(|_| invalid())
    }

    pub fn kind(&self) -> Result<&'static str> {
        Ok(match self.content_type.as_str() {
            "application/javascript+module" | "text/javascript+module" => "esModule",
            "application/javascript" | "text/javascript" | "application/node" => "commonJsModule",
            "application/wasm" => "wasm",
            "text/plain" => "text",
            "application/json" => "json",
            "application/octet-stream" => "data",
            "application/source-map" => "sourceMap",
            _ => return Err(unsupported()),
        })
    }
}

fn param<'a>(header: &'a str, key: &str) -> Option<&'a str> {
    header.split(';').skip(1).find_map(|field| {
        let (k, v) = field.trim().split_once('=')?;
        let v = v.trim();
        k.trim().eq_ignore_ascii_case(key).then_some(
            v.strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .unwrap_or(v),
        )
    })
}

fn media_type(header: &str) -> String {
    header
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase()
}

fn find(data: &[u8], needle: &[u8]) -> Option<usize> {
    data.windows(needle.len()).position(|w| w == needle)
}

pub(super) struct Part<'a> {
    pub(super) name: &'a str,
    pub(super) mime: String,
    pub(super) data: &'a [u8],
}

// Search for complete delimiter lines only. Module bytes may include CRLF,
// non-UTF-8, and strings that merely begin with the boundary.
pub(super) fn multipart<'a>(content_type: &str, data: &'a [u8]) -> Result<Vec<Part<'a>>> {
    let boundary = param(content_type, "boundary").ok_or_else(invalid)?;
    if boundary.is_empty() || boundary.len() > 70 || !boundary.bytes().all(|c| c.is_ascii_graphic())
    {
        return Err(invalid());
    }
    let marker = format!("\r\n--{boundary}");
    let mut rest = data
        .strip_prefix(&marker.as_bytes()[2..])
        .ok_or_else(invalid)?;
    let mut parts = vec![];
    let mut names = HashSet::new();
    while rest != b"--" && rest != b"--\r\n" {
        rest = rest.strip_prefix(b"\r\n").ok_or_else(invalid)?;
        let end = find(&rest[..rest.len().min(16384)], b"\r\n\r\n").ok_or_else(invalid)?;
        let head = std::str::from_utf8(&rest[..end]).map_err(|_| invalid())?;
        let mut name = None;
        let mut mime = String::new();
        for line in head.split("\r\n") {
            let (field, value) = line.split_once(':').ok_or_else(invalid)?;
            if field.eq_ignore_ascii_case("content-disposition") {
                name = param(value, "name");
            } else if field.eq_ignore_ascii_case("content-type") {
                mime = media_type(value);
            }
        }
        let name = name.ok_or_else(invalid)?;
        if !names.insert(name) || names.len() > 1024 {
            return Err(invalid());
        }
        let bytes = &rest[end + 4..];
        let mut offset = 0;
        loop {
            let pos = offset + find(&bytes[offset..], marker.as_bytes()).ok_or_else(invalid)?;
            rest = &bytes[pos + marker.len()..];
            if rest.starts_with(b"\r\n") || rest == b"--" || rest == b"--\r\n" {
                parts.push(Part {
                    name,
                    mime,
                    data: &bytes[..pos],
                });
                break;
            }
            offset = pos + 2;
        }
    }
    Ok(parts)
}

pub(super) fn settings(content_type: &str, body: &[u8]) -> Result<Value> {
    if media_type(content_type) == "multipart/form-data" {
        let parts = multipart(content_type, body)?;
        object(
            parts
                .iter()
                .find(|p| p.name == "settings")
                .ok_or_else(invalid)?
                .data,
        )
    } else {
        object(body)
    }
}

pub(super) fn parse(content_type: &str, body: &[u8]) -> Result<(Value, Vec<Module>)> {
    let mime = media_type(content_type);
    if mime == "multipart/form-data" {
        let parts = multipart(content_type, body)?;
        let meta = object(
            parts
                .iter()
                .find(|p| p.name == "metadata")
                .ok_or_else(invalid)?
                .data,
        )?;
        let mut files = vec![];
        for part in parts.into_iter().filter(|p| p.name != "metadata") {
            let mut mime = part.mime;
            if mime.is_empty()
                || (meta["main_module"] == part.name && mime == "application/octet-stream")
            {
                mime = match part.name.rsplit('.').next().unwrap_or("") {
                    "wasm" => "application/wasm",
                    "txt" => "text/plain",
                    "json" => "application/json",
                    "map" => "application/source-map",
                    _ => "application/javascript+module",
                }
                .into();
            }
            files.push(Module {
                name: part.name.into(),
                content_type: mime,
                content_base64: STANDARD.encode(part.data),
            });
        }
        Ok((meta, files))
    } else {
        let module = match mime.as_str() {
            "application/javascript" | "text/javascript" => false,
            "application/javascript+module" | "text/javascript+module" => true,
            _ => {
                return Err(reject(
                    415,
                    10021,
                    "Expected JavaScript or multipart/form-data",
                ));
            }
        };
        let key = if module { "main_module" } else { "body_part" };
        Ok((
            json!({(key):"index.js"}),
            vec![Module {
                name: "index.js".into(),
                content_type: mime,
                content_base64: STANDARD.encode(body),
            }],
        ))
    }
}

pub(super) fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_.-$".contains(&c))
}

pub(super) fn service(binding: &Value) -> Result<(&str, Option<&str>)> {
    let name = binding["service"]
        .as_str()
        .filter(|s| safe_name(s))
        .ok_or_else(invalid)?;
    if binding.get("remote").is_some_and(|v| v != false) {
        return Err(unsupported());
    }
    if let Some(environment) = binding.get("environment")
        && environment.as_str().ok_or_else(invalid)? != "production"
    {
        return Err(unsupported());
    }
    let entrypoint = binding
        .get("entrypoint")
        .map(|v| {
            v.as_str()
                .filter(|s| safe_name(s) && *s != "default")
                .ok_or_else(invalid)
        })
        .transpose()?;
    Ok((name, entrypoint))
}

pub(super) fn validate_files(config: &Value, files: &mut [Module]) -> Result<()> {
    let entry = config
        .get("main_module")
        .or_else(|| config.get("body_part"))
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    if config.get("main_module").is_some() && config.get("body_part").is_some() {
        return Err(invalid());
    }
    let mut names = HashSet::new();
    for file in files.iter() {
        if file.name.len() > 512
            || !file
                .name
                .split('/')
                .all(|s| safe_name(s) && !matches!(s, "." | ".."))
            || !names.insert(&file.name)
            || file.name == "metadata"
        {
            return Err(invalid());
        }
        let kind = file.kind()?;
        let bytes = file.bytes()?;
        if file.name == entry
            && (bytes.is_empty() || !matches!(kind, "esModule" | "commonJsModule"))
        {
            return Err(invalid());
        }
    }
    let pos = files
        .iter()
        .position(|f| f.name == entry)
        .ok_or_else(invalid)?;
    files.swap(0, pos);
    if config.get("body_part").is_some() && files.len() != 1 {
        return Err(unsupported());
    }
    Ok(())
}

pub(super) fn download(v: &Version, headers: &HeaderMap) -> Result<Response> {
    let etag = format!("\"{}\"", v.etag);
    if headers
        .get("if-none-match")
        .is_some_and(|x| x == etag.as_str() || x == "*")
    {
        return Ok(Response::builder()
            .status(304)
            .header("etag", etag)
            .body(Body::empty())?);
    }
    let mut response = Response::builder().header("etag", etag);
    let mut data = vec![];
    if let Some(entry) = v.config["main_module"].as_str() {
        let boundary = Uuid::new_v4().simple().to_string();
        response = response.header("cf-entrypoint", entry).header(
            "content-type",
            format!("multipart/form-data; boundary={boundary}"),
        );
        // Metadata contains write-only bindings. Reconstruct content from
        // module parts instead of replaying the upload request.
        for f in &v.files {
            let header = format!(
                "--{boundary}\r\nContent-Disposition: form-data; name=\"{0}\"; filename=\"{0}\"\r\nContent-Type: {1}\r\n\r\n",
                f.name, f.content_type
            );
            data.extend(header.as_bytes());
            data.extend(f.bytes()?);
            data.extend(b"\r\n");
        }
        data.extend(format!("--{boundary}--\r\n").as_bytes());
    } else {
        response = response.header("content-type", "application/javascript");
        data = v.files[0].bytes()?;
    }
    Ok(response.body(Body::from(data))?)
}
