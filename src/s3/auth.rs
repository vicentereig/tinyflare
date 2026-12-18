//! SigV4 request authentication and aws-chunked payload verification.
use super::*;
use anyhow::ensure;
use std::borrow::Cow;

const SIGNATURE: Failure = Failure(403, "SignatureDoesNotMatch");
const DIGEST: Failure = Failure(400, "BadDigest");
const UNSIGNED: &str = "UNSIGNED-PAYLOAD";
const ALGORITHM: &str = "AWS4-HMAC-SHA256";
const QUERY_AUTH: [&str; 7] = [
    "X-Amz-Algorithm",
    "X-Amz-Security-Token",
    "X-Amz-Credential",
    "X-Amz-Date",
    "X-Amz-Expires",
    "X-Amz-SignedHeaders",
    "X-Amz-Signature",
];

pub(super) fn mac(key: &[u8], data: &str) -> Hmac<Sha256> {
    let mut hmac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key size");
    hmac.update(data.as_bytes());
    hmac
}

fn hash(data: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(data))
}

struct SigningKey<'a> {
    key: Vec<u8>,
    timestamp: &'a str,
    scope: &'a str,
}

impl SigningKey<'_> {
    fn check(&self, algorithm: &str, content: &str, signature: &str) -> Result<()> {
        let message = format!("{algorithm}\n{}\n{}\n{content}", self.timestamp, self.scope);
        let mut bytes = [0; 32];
        hex::decode_to_slice(signature, &mut bytes).map_err(|_| SIGNATURE)?;
        mac(&self.key, &message)
            .verify_slice(&bytes)
            .map_err(|_| SIGNATURE)?;
        Ok(())
    }
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Result<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .ok_or(SIGNATURE)?
        .to_str()
        .map_err(|_| SIGNATURE)?;
    ensure!(values.next().is_none(), SIGNATURE);
    Ok(value)
}

fn canonical_headers(headers: &HeaderMap, signed: &str, presigned: bool) -> Result<String> {
    let names: Vec<_> = signed.split(';').collect();
    ensure!(
        names.contains(&"host")
            && (presigned || names.contains(&"x-amz-date"))
            && names.windows(2).all(|pair| pair[0] < pair[1]),
        SIGNATURE
    );
    for name in headers.keys().map(|n| n.as_str()) {
        if name.starts_with("x-amz-") && name != "x-amz-content-sha256" {
            ensure!(names.binary_search(&name).is_ok(), SIGNATURE);
        }
    }
    let mut canonical = String::new();
    for name in names {
        ensure!(
            name == name.to_ascii_lowercase() && headers.contains_key(name),
            SIGNATURE
        );
        let mut values = Vec::new();
        for v in headers.get_all(name) {
            values.push(
                v.to_str()
                    .map_err(|_| SIGNATURE)?
                    .split_ascii_whitespace()
                    .collect::<Vec<_>>()
                    .join(" "),
            );
        }
        writeln!(canonical, "{name}:{}", values.join(","))?;
    }
    Ok(canonical)
}

pub(super) fn verify<'a>(
    method: &Method,
    path: &str,
    query: &mut Query,
    headers: &mut HeaderMap,
    body: &'a [u8],
    test_clock: bool,
) -> Result<(Cow<'a, [u8]>, i64)> {
    let presigned = query.contains_key("X-Amz-Algorithm");
    let param = |k: &str| query.get(k).map(String::as_str).ok_or(SIGNATURE);
    let (credential, signed, signature, timestamp, expiry) = if presigned {
        ensure!(
            !headers.contains_key("authorization") && param("X-Amz-Algorithm")? == ALGORITHM,
            SIGNATURE
        );
        ensure!(
            matches!(
                *method,
                Method::PUT | Method::GET | Method::HEAD | Method::DELETE
            ),
            SIGNATURE
        );
        let expires = param("X-Amz-Expires")?;
        ensure!(expires.bytes().all(|c| c.is_ascii_digit()), INVALID);
        let seconds = expires.parse::<i64>().map_err(|_| INVALID)?;
        ensure!((1..=604800).contains(&seconds), INVALID);
        (
            param("X-Amz-Credential")?,
            param("X-Amz-SignedHeaders")?,
            param("X-Amz-Signature")?,
            param("X-Amz-Date")?,
            seconds,
        )
    } else {
        ensure!(
            !QUERY_AUTH.iter().any(|k| query.contains_key(*k)),
            SIGNATURE
        );
        let auth = header(headers, "authorization")?
            .strip_prefix("AWS4-HMAC-SHA256 ")
            .ok_or(SIGNATURE)?;
        let mut fields = auth.split(',').map(str::trim);
        let mut field = |prefix: &str| {
            fields
                .next()
                .and_then(|v| v.strip_prefix(prefix))
                .ok_or(SIGNATURE)
        };
        let fields_tuple = (
            field("Credential=")?,
            field("SignedHeaders=")?,
            field("Signature=")?,
            header(headers, "x-amz-date")?,
            900,
        );
        ensure!(fields.next().is_none(), SIGNATURE);
        fields_tuple
    };
    let date = NaiveDateTime::parse_from_str(timestamp, "%Y%m%dT%H%M%SZ")
        .map_err(|_| SIGNATURE)?
        .and_utc();
    ensure!(timestamp.len() == 16, SIGNATURE);
    let (access, scope) = credential.split_once('/').ok_or(SIGNATURE)?;
    let (day, rest) = scope.split_once('/').ok_or(SIGNATURE)?;
    let (region, service) = rest.split_once('/').ok_or(SIGNATURE)?;
    ensure!(
        access == ACCESS
            && day == timestamp.get(..8).ok_or(SIGNATURE)?
            && matches!(region, "auto" | "us-east-1" | "")
            && service == "s3/aws4_request",
        SIGNATURE
    );
    let now = if test_clock && headers.contains_key("x-test-time") {
        header(headers, "x-test-time")?
            .parse::<i64>()
            .map_err(|_| INVALID)?
    } else {
        Utc::now().timestamp_millis()
    };
    let token = if presigned {
        ensure!(!headers.contains_key("x-amz-security-token"), SIGNATURE);
        query.get("X-Amz-Security-Token").map(String::as_str)
    } else if headers.contains_key("x-amz-security-token") {
        Some(header(headers, "x-amz-security-token")?)
    } else {
        None
    };
    let session = token
        .map(|t| session::Session::parse(t, header(headers, "host")?, now))
        .transpose()?;
    let secret = session
        .as_ref()
        .map_or(SECRET, |(_, secret)| secret.as_str());
    let mut key = format!("AWS4{secret}").into_bytes();
    for field in scope.split('/') {
        key = mac(&key, field).finalize().into_bytes().to_vec();
    }
    let signing = SigningKey {
        key,
        timestamp,
        scope,
    };
    let age = now.saturating_sub(date.timestamp_millis());
    ensure!(age >= -900_000, Failure(403, "RequestTimeTooSkewed"));
    if presigned {
        ensure!(age < expiry * 1000, Failure(403, "ExpiredRequest"));
    } else {
        ensure!(age <= 900_000, Failure(403, "ExpiredRequest"));
    }

    let payload = if presigned && !headers.contains_key("x-amz-content-sha256") {
        UNSIGNED
    } else {
        header(headers, "x-amz-content-sha256")?
    };
    let encoded_path = path.split('/').map(encode).collect::<Vec<_>>().join("/");
    let mut pairs: Vec<_> = query
        .iter()
        .filter(|(k, _)| *k != "X-Amz-Signature")
        .map(|(k, v)| (encode(k), encode(v)))
        .collect();
    pairs.sort_unstable();
    let search = pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let canonical_headers = canonical_headers(headers, signed, presigned)?;
    let canonical =
        format!("{method}\n{encoded_path}\n{search}\n{canonical_headers}\n{signed}\n{payload}");
    signing.check(ALGORITHM, &hash(canonical), signature)?;
    let decoded = if payload.starts_with("STREAMING-") {
        ensure!(!presigned, SIGNATURE);
        let (bytes, trailer) = decode_chunks(&signing, signature, payload, headers, body)?;
        let remaining = header(headers, "content-encoding")?
            .split(',')
            .map(str::trim)
            .filter(|s| !s.eq_ignore_ascii_case("aws-chunked"))
            .collect::<Vec<_>>()
            .join(", ");
        if remaining.is_empty() {
            headers.remove("content-encoding");
        } else {
            headers.insert("content-encoding", remaining.parse()?);
        }
        if let Some((name, value)) = trailer {
            ensure!(name != "x-amz-security-token", SIGNATURE);
            ensure!(!headers.contains_key(&name), INVALID);
            headers.insert(name, value);
        }
        Cow::Owned(bytes)
    } else {
        ensure!(payload == UNSIGNED || payload == hash(body), SIGNATURE);
        ensure!(
            !headers.contains_key("x-amz-trailer")
                && !headers.contains_key("x-amz-decoded-content-length"),
            INVALID
        );
        Cow::Borrowed(body)
    };
    if presigned {
        for k in QUERY_AUTH {
            query.remove(k);
        }
        // SDKs can move signed x-amz-* fields to the query string.
        for (name, value) in
            query.extract_if(.., |k, _| k.to_ascii_lowercase().starts_with("x-amz-"))
        {
            let name = axum::http::HeaderName::try_from(name).map_err(|_| INVALID)?;
            ensure!(name != "x-amz-security-token", SIGNATURE);
            ensure!(!headers.contains_key(&name), INVALID);
            if name == "x-amz-content-sha256" {
                ensure!(value == UNSIGNED, SIGNATURE);
            }
            headers.insert(name, value.parse().map_err(|_| INVALID)?);
        }
    }
    if let Some((claims, _)) = session {
        headers.remove("x-amz-security-token");
        claims.authorize(method, path, query, headers)?;
    }
    if headers.contains_key("content-md5") {
        ensure!(
            header(headers, "content-md5")? == STANDARD.encode(Md5::digest(&decoded)),
            DIGEST
        );
    }
    let complete = *method == Method::POST && query.contains_key("uploadId");
    let field = checksum::field(headers)?;
    if let Some((algo, expected)) = field {
        // CompleteMultipartUpload checks the published object, not the XML.
        if !complete {
            ensure!(
                *method == Method::PUT && !headers.contains_key("x-amz-copy-source"),
                INVALID
            );
            ensure!(checksum::value(algo, &decoded)? == expected, DIGEST);
        }
    }
    if let Some(algo) = headers.get("x-amz-sdk-checksum-algorithm") {
        ensure!(
            field.is_some_and(|(name, _)| algo == name.to_ascii_uppercase().as_str()),
            INVALID
        );
    }
    Ok((decoded, now))
}

fn line<'a>(input: &mut &'a [u8]) -> Result<&'a str> {
    let end = input.iter().position(|&b| b == b'\n').ok_or(SIGNATURE)?;
    let raw = input[..end].strip_suffix(b"\r").ok_or(SIGNATURE)?;
    *input = &input[end + 1..];
    Ok(std::str::from_utf8(raw).map_err(|_| SIGNATURE)?)
}

type Trailer = (axum::http::HeaderName, axum::http::HeaderValue);

fn decode_chunks(
    signing: &SigningKey<'_>,
    seed: &str,
    payload: &str,
    headers: &HeaderMap,
    mut input: &[u8],
) -> Result<(Vec<u8>, Option<Trailer>)> {
    let (signed, trailer) = match payload {
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" => (true, false),
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER" => (true, true),
        "STREAMING-UNSIGNED-PAYLOAD-TRAILER" => (false, true),
        _ => return Err(SIGNATURE.into()),
    };
    ensure!(
        header(headers, "content-encoding")?
            .split(',')
            .any(|s| s.trim().eq_ignore_ascii_case("aws-chunked")),
        INVALID
    );
    ensure!(trailer == headers.contains_key("x-amz-trailer"), INVALID);
    let expected_len = header(headers, "x-amz-decoded-content-length")?
        .parse::<usize>()
        .map_err(|_| INVALID)?;
    let mut previous = seed;
    let empty = hash([]);
    ensure!(expected_len <= input.len(), Failure(400, "IncompleteBody"));
    let mut data = Vec::with_capacity(expected_len);
    let mut checksum_field = None;
    loop {
        let start = line(&mut input)?;
        let (size, sig) = if signed {
            start.split_once(";chunk-signature=").ok_or(SIGNATURE)?
        } else {
            (start, "")
        };
        ensure!(size.bytes().all(|c| c.is_ascii_hexdigit()), SIGNATURE);
        let size = usize::from_str_radix(size, 16).map_err(|_| SIGNATURE)?;
        let (chunk, rest) = input.split_at_checked(size).ok_or(SIGNATURE)?;
        if signed {
            signing.check(
                "AWS4-HMAC-SHA256-PAYLOAD",
                &format!("{previous}\n{empty}\n{}", hash(chunk)),
                sig,
            )?;
            previous = sig;
        }
        input = rest;
        if size == 0 {
            break;
        }
        ensure!(
            chunk.len() <= expected_len - data.len(),
            Failure(400, "IncompleteBody")
        );
        data.extend_from_slice(chunk);
        input = input.strip_prefix(b"\r\n").ok_or(SIGNATURE)?;
    }
    ensure!(data.len() == expected_len, Failure(400, "IncompleteBody"));
    if trailer {
        let name = header(headers, "x-amz-trailer")?;
        let algo = name.strip_prefix("x-amz-checksum-").ok_or(INVALID)?;
        let field = line(&mut input)?;
        ensure!(checksum::NAMES.contains(&algo), UNSUPPORTED);
        let value = field
            .strip_prefix(name)
            .and_then(|v| v.strip_prefix(':'))
            .ok_or(DIGEST)?;
        checksum_field = Some((
            name.parse().map_err(|_| INVALID)?,
            value.parse().map_err(|_| DIGEST)?,
        ));
        if signed {
            let sig = line(&mut input)?
                .strip_prefix("x-amz-trailer-signature:")
                .ok_or(SIGNATURE)?;
            signing.check(
                "AWS4-HMAC-SHA256-TRAILER",
                &format!("{previous}\n{}", hash(format!("{field}\n"))),
                sig,
            )?;
        }
    }
    ensure!(input == b"\r\n", SIGNATURE);
    Ok((data, checksum_field))
}
