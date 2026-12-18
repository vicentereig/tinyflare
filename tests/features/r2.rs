use super::*;
use md5::Md5;
use std::collections::BTreeMap;

// The clock is explicit so expiry and future skew tests need no sleeps.
const DATE: &str = "20250101T000000Z";
const NOW: i64 = 1735689600000;
const SCOPE: &str = "20250101/us-east-1/s3/aws4_request";
const ROOT: &str = "/cdn-cgi/local/r2/s3/";
const UNSIGNED: &str = "UNSIGNED-PAYLOAD";

fn hash(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn sign(algorithm: &str, content: &str) -> String {
    sign_with(SECRET, algorithm, content)
}

fn sign_with(secret: &str, algorithm: &str, content: &str) -> String {
    fn hmac(key: &[u8], data: &str) -> Vec<u8> {
        let mut h = Hmac::<Sha256>::new_from_slice(key).unwrap();
        h.update(data.as_bytes());
        h.finalize().into_bytes().to_vec()
    }
    let mut key = format!("AWS4{secret}").into_bytes();
    for field in SCOPE.split('/') {
        key = hmac(&key, field);
    }
    hex::encode(hmac(
        &key,
        &format!("{algorithm}\n{DATE}\n{SCOPE}\n{content}"),
    ))
}

fn signed(
    t: &Twin,
    method: Method,
    target: &str,
    payload: &str,
    extra: &[(&str, &str)],
) -> (RequestBuilder, String) {
    signed_with(t, method, target, payload, extra, SECRET)
}

fn signed_with(
    t: &Twin,
    method: Method,
    target: &str,
    payload: &str,
    extra: &[(&str, &str)],
    secret: &str,
) -> (RequestBuilder, String) {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let mut fields = BTreeMap::from([
        ("host", t.origin.strip_prefix("http://").unwrap()),
        ("x-amz-content-sha256", payload),
        ("x-amz-date", DATE),
    ]);
    fields.extend(extra.iter().copied());
    let names = fields.keys().copied().collect::<Vec<_>>().join(";");
    let mut canonical = format!("{method}\n{ROOT}{path}\n{query}\n");
    let mut request = t.request(method, &format!("{ROOT}{target}"));
    for (name, value) in fields {
        canonical.push_str(&format!("{name}:{value}\n"));
        request = request.header(name, value);
    }
    canonical.push_str(&format!("\n{names}\n{payload}"));
    let signature = sign_with(secret, "AWS4-HMAC-SHA256", &hash(canonical));
    (request.header("authorization",format!("AWS4-HMAC-SHA256 Credential=tinyflare-dev/{SCOPE},SignedHeaders={names},Signature={signature}")),signature)
}

fn put(t: &Twin, target: &str, extra: &[(&str, &str)]) -> RequestBuilder {
    signed(t, Method::PUT, target, UNSIGNED, extra)
        .0
        .header("x-test-time", NOW)
}

fn presigned(t: &Twin, method: Method, seconds: u64) -> String {
    let credential = format!("tinyflare-dev/{SCOPE}").replace('/', "%2F");
    let query = format!(
        "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential={credential}&X-Amz-Date={DATE}&X-Amz-Expires={seconds}&X-Amz-SignedHeaders=content-type%3Bhost"
    );
    let path = format!("{ROOT}tinyflare/report%20%2B%20%C3%B1");
    let host = t.origin.strip_prefix("http://").unwrap();
    let canonical = format!(
        "{method}\n{path}\n{query}\ncontent-type:text/plain\nhost:{host}\n\ncontent-type;host\n{UNSIGNED}"
    );
    format!(
        "{path}?{query}&X-Amz-Signature={}",
        sign("AWS4-HMAC-SHA256", &hash(canonical))
    )
}

fn code(req: RequestBuilder, status: u16, code: &str) {
    let text = send(req, status).text().unwrap();
    assert!(text.contains(&format!("<Code>{code}</Code>")), "{text}");
}

#[test]
fn presigned_urls_bind_method_path_headers_and_expiry() {
    let t = Twin::start(&[], &[]);
    let req = |method, path: &str, offset| {
        t.request(method, path)
            .header("x-test-time", NOW + offset)
            .header("content-type", "text/plain")
    };
    let url = presigned(&t, Method::PUT, 10);
    send(req(Method::PUT, &url, 0).body("first"), 200);
    send(req(Method::PUT, &url, 9999).body("last"), 200);
    code(
        req(Method::PUT, &url, 10000).body("expired"),
        403,
        "ExpiredRequest",
    );
    send(req(Method::GET, &url, 0), 403);
    send(req(Method::PUT, &url.replace("report", "other"), 0), 403);
    send(t.request(Method::PUT, &url).header("x-test-time", NOW), 403);
    send(req(Method::PUT, &format!("{url}&X-Amz-Expires=50"), 0), 400);
    send(
        req(Method::PUT, &presigned(&t, Method::PUT, 604801), 0),
        400,
    );
    send(req(Method::PUT, &presigned(&t, Method::PUT, 0), 0), 400);
    let read = presigned(&t, Method::GET, 604800);
    assert_eq!(
        send(req(Method::GET, &read, 25000), 200).text().unwrap(),
        "last"
    );
    send(req(Method::HEAD, &presigned(&t, Method::HEAD, 10), 0), 200);
    send(
        req(Method::DELETE, &presigned(&t, Method::DELETE, 10), 0),
        204,
    );
    code(req(Method::GET, &read, 0), 404, "NoSuchKey");
}

#[test]
fn signed_payload_skew_and_integrity_checks_precede_writes() {
    let t = Twin::start(&[], &[]);
    let key = "tinyflare/timed";
    let req = || signed(&t, Method::PUT, key, &hash("valid"), &[]).0;
    for (at, error) in [
        (NOW - 900001, "RequestTimeTooSkewed"),
        (NOW + 900001, "ExpiredRequest"),
    ] {
        code(req().header("x-test-time", at).body("valid"), 403, error);
    }
    send(req().header("x-test-time", NOW).body("broken"), 403);
    send(req().header("x-test-time", NOW).body("valid"), 200);
    send(
        t.s3(Method::PUT, key)
            .header("content-md5", "bogus")
            .body("bad"),
        400,
    );
    code(
        put(&t, key, &[("x-amz-checksum-sha256", "bad")]).body("bad"),
        400,
        "BadDigest",
    );
    assert_eq!(t.read(key), b"valid");
}

fn tag(resp: &Response) -> String {
    resp.headers()["etag"].to_str().unwrap().to_string()
}

fn create(t: &Twin, key: &str) -> String {
    let response = send(
        t.s3(Method::POST, &format!("{key}?uploads="))
            .header("content-type", "text/plain"),
        200,
    )
    .text()
    .unwrap();
    response
        .split_once("<UploadId>")
        .unwrap()
        .1
        .split_once("</UploadId>")
        .unwrap()
        .0
        .to_string()
}

fn manifest(parts: &[(usize, &str)]) -> String {
    let mut xml=r#"<?xml version="1.0"?><CompleteMultipartUpload xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#.to_string();
    for (n, etag) in parts {
        xml.push_str(&format!(
            "<Part><PartNumber>{n}</PartNumber><ETag>{etag}</ETag></Part>"
        ));
    }
    xml + "</CompleteMultipartUpload>"
}

#[test]
fn multipart_restart_replace_retry_and_abort_are_atomic() {
    let mut t = Twin::start(&[], &[]);
    let key = "tinyflare/month";
    send(t.s3(Method::PUT, key).body("old"), 200);
    let id = create(&t, key);
    let upload = format!("{key}?uploadId={id}");
    let part = |n| format!("{key}?partNumber={n}&uploadId={id}");
    send(t.s3(Method::PUT, &part(0)), 400);
    send(t.s3(Method::PUT, &part(10001)), 400);
    send(t.s3(Method::PUT, &part(1).replace("month", "day")), 404);
    let old = tag(&send(t.s3(Method::PUT, &part(1)).body("small"), 200));
    let end = tag(&send(t.s3(Method::PUT, &part(2)).body("tail"), 200));
    let listing = String::from_utf8(t.read(&format!("{key}?max-parts=1&uploadId={id}"))).unwrap();
    assert!(
        listing.contains("<IsTruncated>true</IsTruncated>")
            && listing.contains(&old)
            && !listing.contains(&end)
    );
    assert!(
        String::from_utf8(t.read("tinyflare/?prefix=mon&uploads="))
            .unwrap()
            .contains(&id)
    );
    code(
        t.s3(Method::POST, &upload)
            .body(manifest(&[(1, &old), (2, &end)])),
        400,
        "EntityTooSmall",
    );
    t.restart();
    let first = vec![42u8; 5 << 20];
    let begin = tag(&send(t.s3(Method::PUT, &part(1)).body(first.clone()), 200));
    let finish = || t.s3(Method::POST, &upload);
    code(finish().body("<bad/>"), 400, "MalformedXML");
    code(
        finish().body(manifest(&[(2, &end), (1, &begin)])),
        400,
        "InvalidPartOrder",
    );
    code(finish().body(manifest(&[(1, &old)])), 400, "InvalidPart");
    let complete = manifest(&[(1, &begin), (2, &end)]);
    code(
        finish().header("if-none-match", "*").body(complete.clone()),
        412,
        "PreconditionFailed",
    );
    assert_eq!(t.read(key), b"old");
    let completed = send(finish().body(complete), 200);
    let digest = [Md5::digest(&first), Md5::digest(b"tail")].concat();
    assert_eq!(
        tag(&completed),
        format!("\"{}-2\"", hex::encode(Md5::digest(digest)))
    );
    code(t.s3(Method::GET, &upload), 404, "NoSuchUpload");
    let retry = create(&t, key);
    send(
        t.s3(Method::PUT, &format!("{key}?partNumber=1&uploadId={retry}"))
            .body("abort"),
        200,
    );
    let aborted = format!("{key}?uploadId={retry}");
    send(t.s3(Method::DELETE, &aborted), 204);
    t.restart();
    send(t.s3(Method::GET, &aborted), 404);
    let object = send(t.s3(Method::GET, key), 200);
    assert_eq!(object.headers()["content-type"], "text/plain");
    let bytes = object.bytes().unwrap();
    assert_eq!(&bytes[..first.len()], first);
    assert_eq!(&bytes[first.len()..], b"tail");
    let last = send(t.s3(Method::GET, &format!("{key}?partNumber=2")), 206);
    assert_eq!(last.headers()["x-amz-mp-parts-count"], "2");
    assert_eq!(last.bytes().unwrap().as_ref(), b"tail");
    let first = send(t.s3(Method::HEAD, &format!("{key}?partNumber=1")), 206);
    assert_eq!(first.headers()["content-length"], "5242880");
    send(t.s3(Method::GET, &format!("{key}?partNumber=3")), 416);
}

#[test]
fn copy_source_conditions_metadata_and_part_range() {
    let mut t = Twin::start(&["--r2", "OTHER=other"], &[]);
    let key = "tinyflare/from%20%2B";
    let target = "other/to";
    let source = ("x-amz-copy-source", "/tinyflare/from%20%2B");
    let original = send(
        put(&t, key, &[("x-amz-meta-owner", "source")]).body("abcdef"),
        200,
    );
    code(
        put(
            &t,
            target,
            &[source, ("x-amz-copy-source-if-match", "\"bad\"")],
        ),
        412,
        "PreconditionFailed",
    );
    send(
        put(
            &t,
            target,
            &[source, ("x-amz-copy-source-if-match", &tag(&original))],
        ),
        200,
    );
    let copy = send(t.s3(Method::GET, target), 200);
    assert_eq!(copy.headers()["x-amz-meta-owner"], "source");
    assert_eq!(copy.text().unwrap(), "abcdef");
    send(
        put(
            &t,
            target,
            &[
                source,
                ("x-amz-metadata-directive", "REPLACE"),
                ("content-type", "text/plain"),
            ],
        ),
        200,
    );
    let id = create(&t, key);
    let part = format!("{key}?partNumber=1&uploadId={id}");
    send(
        put(
            &t,
            &part,
            &[source, ("x-amz-copy-source-range", "bytes=1-9")],
        ),
        416,
    );
    let copied = send(
        put(
            &t,
            &part,
            &[source, ("x-amz-copy-source-range", "bytes=1-3")],
        ),
        200,
    )
    .text()
    .unwrap();
    let etag = copied
        .split_once("<ETag>")
        .unwrap()
        .1
        .split_once("</ETag>")
        .unwrap()
        .0;
    send(
        t.s3(Method::POST, &format!("{key}?uploadId={id}"))
            .body(manifest(&[(1, etag)])),
        200,
    );
    t.restart();
    assert_eq!(t.read(key), b"bcd");
    let copy = send(t.s3(Method::GET, target), 200);
    assert_eq!(copy.headers()["content-type"], "text/plain");
    assert!(!copy.headers().contains_key("x-amz-meta-owner"));
    assert_eq!(copy.text().unwrap(), "abcdef");
}

fn chunked(t: &Twin, trailer: bool) -> (RequestBuilder, Vec<u8>) {
    let mut fields = vec![
        ("content-encoding", "gzip,aws-chunked"),
        ("x-amz-decoded-content-length", "8195"),
    ];
    let payload = if trailer {
        fields.push(("x-amz-trailer", "x-amz-checksum-sha256"));
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
    } else {
        "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
    };
    let (req, mut previous) = signed(t, Method::PUT, "tinyflare/chunks", payload, &fields);
    let mut wire = Vec::new();
    let mut decoded = Vec::new();
    for data in [&[0xff; 8192][..], b"xyz", b""] {
        previous = sign(
            "AWS4-HMAC-SHA256-PAYLOAD",
            &format!("{previous}\n{}\n{}", hash([]), hash(data)),
        );
        wire.extend(format!("{:x};chunk-signature={previous}\r\n", data.len()).as_bytes());
        wire.extend(data);
        decoded.extend_from_slice(data);
        if !data.is_empty() {
            wire.extend(b"\r\n");
        }
    }
    if trailer {
        let field = format!(
            "x-amz-checksum-sha256:{}",
            STANDARD.encode(Sha256::digest(decoded))
        );
        let signature = sign(
            "AWS4-HMAC-SHA256-TRAILER",
            &format!("{previous}\n{}", hash(format!("{field}\n"))),
        );
        wire.extend(format!("{field}\r\nx-amz-trailer-signature:{signature}\r\n").as_bytes());
    }
    wire.extend(b"\r\n");
    (req.header("x-test-time", NOW), wire)
}

#[test]
fn streaming_verifies_every_chunk_terminator_and_trailer() {
    let t = Twin::start(&[], &[]);
    let key = "tinyflare/chunks";
    send(t.s3(Method::PUT, key).body("existing"), 200);
    for trailer in [false, true] {
        let (req, wire) = chunked(&t, trailer);
        for at in [120, wire.len() - 10] {
            let mut corrupted = wire.clone();
            corrupted[at] ^= 1;
            send(req.try_clone().unwrap().body(corrupted), 403);
        }
        send(req.body(wire[..wire.len() - 2].to_vec()), 403);
        assert_eq!(t.read(key), b"existing");
    }
    for trailer in [false, true] {
        let (req, wire) = chunked(&t, trailer);
        send(req.body(wire), 200);
        let object = send(t.s3(Method::GET, key), 200);
        assert_eq!(object.headers()["content-encoding"], "gzip");
        assert_eq!(
            object.bytes().unwrap().as_ref(),
            [&[0xff; 8192][..], b"xyz"].concat()
        );
    }
    let req = || {
        signed(
            &t,
            Method::PUT,
            key,
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
            &[
                ("content-encoding", "aws-chunked"),
                ("x-amz-decoded-content-length", "9"),
                ("x-amz-trailer", "x-amz-checksum-crc32c"),
            ],
        )
        .0
        .header("x-test-time", NOW)
    };
    let wire = "9\r\n123456789\r\n0\r\nx-amz-checksum-crc32c:4waSgw==\r\n\r\n";
    code(req().body(wire.replace("123", "321")), 400, "BadDigest");
    let stored = send(req().body(wire), 200);
    assert_eq!(stored.headers()["x-amz-checksum-crc32c"], "4waSgw==");
    let object = with_checksums(&t, key);
    assert_eq!(object.headers()["x-amz-checksum-crc32c"], "4waSgw==");
    assert!(!object.headers().contains_key("content-encoding"));
    assert_eq!(object.text().unwrap(), "123456789");
}

#[test]
fn workerd_and_s3_resume_each_others_uploads() {
    let worker = r#"
    export default { async fetch(r,{ARCHIVE:b}) {
        const {pathname,searchParams:p}=new URL(r.url);
        const key="shared";
        if(pathname==="/start"){
            const upload=await b.createMultipartUpload(key,{customMetadata:{owner:"worker"}});
            const part=await upload.uploadPart(1,"from-worker");
            return Response.json({id:upload.uploadId,etag:part.etag});
        }
        if(pathname==="/read"){
            const obj=await b.get(key);
            return Response.json([obj.etag,await obj.text()]);
        }
        const upload=b.resumeMultipartUpload(key,p.get("id"));
        if(pathname==="/abort"){
            await upload.abort();
            return new Response("aborted");
        }
        try {
            const obj=await upload.complete([{partNumber:1,etag:p.get("etag")}]);
            return Response.json([obj.size,obj.httpMetadata.contentType]);
        } catch(e) {return new Response(String(e),{status:409});}
    }}"#;
    let mut t = Twin::start(&[], &[("multi.mjs", worker)]);
    let key = "tinyflare/shared";
    let part: Value = send(t.request(Method::POST, "/start"), 200).json().unwrap();
    t.restart();
    let id = part["id"].as_str().unwrap();
    let etag = part["etag"].as_str().unwrap();
    send(
        t.s3(Method::POST, &format!("{key}?uploadId={id}"))
            .body(manifest(&[(1, etag)])),
        200,
    );
    let object = send(t.s3(Method::GET, key), 200);
    assert_eq!(object.headers()["x-amz-meta-owner"], "worker");
    let read: Value = send(t.request(Method::GET, "/read"), 200).json().unwrap();
    assert_eq!(read, json!([tag(&object).trim_matches('"'), "from-worker"]));
    let id = create(&t, key);
    let response = send(
        t.s3(Method::PUT, &format!("{key}?partNumber=1&uploadId={id}"))
            .body("from-s3"),
        200,
    );
    t.restart();
    send(
        t.request(Method::POST, &format!("/finish?id={id}&etag=missing")),
        409,
    );
    let done: Value = send(
        t.request(
            Method::POST,
            &format!("/finish?id={id}&etag={}", tag(&response).trim_matches('"')),
        ),
        200,
    )
    .json()
    .unwrap();
    assert_eq!(done, json!([7, "text/plain"]));
    let aborted = create(&t, key);
    send(
        t.request(Method::POST, &format!("/abort?id={aborted}")),
        200,
    );
    send(t.s3(Method::GET, &format!("{key}?uploadId={aborted}")), 404);
    assert_eq!(t.read(key), b"from-s3");
}

#[test]
fn multipart_listing_paginates_common_prefixes_and_reclaims_expired_parts() {
    let mut t = Twin::start(&[], &[]);
    let first = create(&t, "tinyflare/a/first");
    let second = create(&t, "tinyflare/a/second");
    let last = create(&t, "tinyflare/z");
    let page =
        String::from_utf8(t.read("tinyflare/?delimiter=%2F&max-uploads=1&uploads=")).unwrap();
    assert!(page.contains("<CommonPrefixes><Prefix>a/</Prefix></CommonPrefixes>"));
    assert!(page.contains("<NextKeyMarker>a/</NextKeyMarker>"));
    assert!(!page.contains(&first) && !page.contains(&second));
    let page = String::from_utf8(
        t.read("tinyflare/?delimiter=%2F&key-marker=a%2F&max-uploads=1&uploads="),
    )
    .unwrap();
    assert!(page.contains(&last) && page.contains("<IsTruncated>false</IsTruncated>"));
    send(
        t.s3(
            Method::PUT,
            &format!("tinyflare/z?partNumber=1&uploadId={last}"),
        )
        .body("pending"),
        200,
    );
    // Backdate only this upload to simulate a week offline across the restart.
    let db = rusqlite::Connection::open(t._dir.path().join("state/r2.sqlite")).unwrap();
    db.execute(
        "UPDATE r2_uploads SET created=created-604801000 WHERE id=?",
        [&last],
    )
    .unwrap();
    t.restart();
    code(
        t.s3(Method::GET, &format!("tinyflare/z?uploadId={last}")),
        404,
        "NoSuchUpload",
    );
    let parts: i64 = db
        .query_row(
            "SELECT count(*) FROM r2_parts WHERE upload=?",
            [&last],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(parts, 0);
    let list = String::from_utf8(t.read("tinyflare/?uploads=")).unwrap();
    assert!(list.contains(&first) && list.contains(&second) && !list.contains(&last));
}

#[test]
fn rust_sdk_checksum_multipart_and_presigned_read() {
    use object_store::{
        ObjectStore,
        aws::{AmazonS3Builder, Checksum},
        path::Path,
        signer::Signer,
    };
    let t = Twin::start(&[], &[]);
    let store = AmazonS3Builder::new()
        .with_bucket_name("tinyflare")
        .with_region("auto")
        .with_endpoint(format!("{}{}", t.origin, ROOT.trim_end_matches('/')))
        .with_access_key_id("tinyflare-dev")
        .with_secret_access_key(SECRET)
        .with_checksum_algorithm(Checksum::SHA256)
        .with_allow_http(true)
        .build()
        .unwrap();
    let path = Path::from("annual report.bin");
    let url = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let mut upload = store.put_multipart(&path).await.unwrap();
            upload.put_part(vec![0, 255, 1].into()).await.unwrap();
            upload.complete().await.unwrap();
            store
                .signed_url(Method::GET, &path, Duration::from_secs(60))
                .await
                .unwrap()
        });
    let bytes = send(t.client.get(url), 200).bytes().unwrap();
    assert_eq!(bytes.as_ref(), [0, 255, 1]);
    let req = signed(
        &t,
        Method::GET,
        "tinyflare/annual%20report.bin",
        UNSIGNED,
        &[("x-amz-checksum-mode", "ENABLED")],
    )
    .0;
    let read = send(req.header("x-test-time", NOW), 200);
    let digest = Sha256::digest(Sha256::digest([0, 255, 1]));
    assert_eq!(
        read.headers()["x-amz-checksum-sha256"],
        format!("{}-1", STANDARD.encode(digest))
    );
}

fn session(t: &Twin, grant: Value, time: i64) -> (String, String) {
    use base64::engine::general_purpose::URL_SAFE_NO_PAD as URL;
    let mut claims = json!({"iss":"tinyflare-dev","aud":t.origin.strip_prefix("http://").unwrap(),
        "sub":"local","iat":time,"exp":time+60,"bucket":"tinyflare"});
    claims
        .as_object_mut()
        .unwrap()
        .extend(grant.as_object().unwrap().clone());
    let mut jwt = format!(
        "{}.{}",
        URL.encode(br#"{"alg":"HS256","typ":"JWT"}"#),
        URL.encode(claims.to_string())
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(SECRET.as_bytes()).unwrap();
    mac.update(jwt.as_bytes());
    jwt.push('.');
    jwt.push_str(&URL.encode(mac.finalize().into_bytes()));
    (hash(&jwt), STANDARD.encode(format!("jwt/{jwt}")))
}

#[test]
fn scoped_session_permissions_cover_listing_copy_and_expiry() {
    let t = Twin::start(&["--r2", "OTHER=other"], &[]);
    let grant = json!({"scope":"object-read-write","paths":{"prefixPaths":["public/"],"objectPaths":["one"]}});
    let (secret, token) = session(&t, grant, NOW / 1000);
    let req = |method, target, extra: &[(&str, &str)]| {
        let mut headers = vec![("x-amz-security-token", token.as_str())];
        headers.extend_from_slice(extra);
        signed_with(&t, method, target, UNSIGNED, &headers, &secret).0
    };
    let get = |target| req(Method::GET, target, &[]).header("x-test-time", NOW);
    send(t.s3(Method::PUT, "tinyflare/private").body("hidden"), 200);
    send(
        req(Method::PUT, "tinyflare/public/a", &[])
            .header("x-test-time", NOW)
            .body("ok"),
        200,
    );
    send(
        req(
            Method::PUT,
            "tinyflare/one",
            &[("x-amz-copy-source", "/tinyflare/public/a")],
        )
        .header("x-test-time", NOW),
        200,
    );
    for source in ["/tinyflare/%70rivate", "/other/public/a"] {
        code(
            req(
                Method::PUT,
                "tinyflare/one",
                &[("x-amz-copy-source", source)],
            )
            .header("x-test-time", NOW),
            403,
            "AccessDenied",
        );
    }
    assert_eq!(send(get("tinyflare/one"), 200).text().unwrap(), "ok");
    let list = send(get("tinyflare/?list-type=2&prefix=public%2F"), 200)
        .text()
        .unwrap();
    assert!(list.contains("public/a") && !list.contains("hidden"));
    for key in [
        "tinyflare/one-more",
        "tinyflare/private",
        "other/public/a",
        "tinyflare/?list-type=2",
        "tinyflare/?uploads=",
    ] {
        code(get(key), 403, "AccessDenied");
    }
    let key = "tinyflare/public/a";
    send(
        req(Method::GET, key, &[]).header("x-test-time", NOW + 59999),
        200,
    );
    code(
        req(Method::GET, key, &[]).header("x-test-time", NOW + 60000),
        403,
        "ExpiredRequest",
    );
    send(
        req(Method::GET, key, &[]).header("x-test-time", NOW - 1),
        403,
    );
    send(
        signed_with(&t, Method::GET, key, UNSIGNED, &[], &secret)
            .0
            .header("x-test-time", NOW),
        403,
    );
    send(
        t.s3(Method::GET, key)
            .header("x-amz-security-token", &token),
        403,
    );
    // A valid request signature with a forged JWT is insufficient, even
    // when the caller uses the secret derived from the tampered JWT.
    let mut forged = STANDARD.decode(&token).unwrap();
    let pos = forged.len() - 8;
    forged[pos] = if forged[pos] == b'A' { b'B' } else { b'A' };
    let derived = hash(&forged[4..]);
    code(
        signed_with(
            &t,
            Method::PUT,
            key,
            UNSIGNED,
            &[("x-amz-security-token", &STANDARD.encode(forged))],
            &derived,
        )
        .0
        .header("x-test-time", NOW)
        .body("forged"),
        403,
        "AccessDenied",
    );
    for (extra, expected) in [
        (json!({"actions":["GetObject"]}), 403),
        (json!({"scope":"object-read-only"}), 403),
        (
            json!({"scope":"object-read-write","actions":["PutObject"]}),
            400,
        ),
        (json!({"scope":"object-read-write","aud":"elsewhere"}), 403),
        (json!({"actions":[]}), 400),
    ] {
        let (secret, token) = session(&t, extra, NOW / 1000);
        send(
            signed_with(
                &t,
                Method::PUT,
                key,
                UNSIGNED,
                &[("x-amz-security-token", &token)],
                &secret,
            )
            .0
            .header("x-test-time", NOW)
            .body("denied"),
            expected,
        );
    }
    assert_eq!(t.read(key), b"ok");
}

#[test]
fn sdk_session_header_and_presigned_url_share_worker_data_after_restart() {
    use object_store::{ObjectStore, aws::AmazonS3Builder, path::Path, signer::Signer};
    let mut t = Twin::start(
        &[],
        &[(
            "session.mjs",
            r#"export default {async fetch(r,{ARCHIVE}) {
        await ARCHIVE.put("session","worker"); return new Response("ok");
    }}"#,
        )],
    );
    send(t.request(Method::POST, "/"), 200);
    t.restart();
    let now = chrono::Utc::now().timestamp();
    let (secret, token) = session(&t, json!({"actions":["GetObject"]}), now);
    let store = AmazonS3Builder::new()
        .with_bucket_name("tinyflare")
        .with_region("auto")
        .with_endpoint(format!("{}{}", t.origin, ROOT.trim_end_matches('/')))
        .with_access_key_id("tinyflare-dev")
        .with_secret_access_key(secret)
        .with_token(&token)
        .with_allow_http(true)
        .build()
        .unwrap();
    let path = Path::from("session");
    let url = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            assert_eq!(
                store.get(&path).await.unwrap().bytes().await.unwrap(),
                "worker"
            );
            assert!(store.head(&path).await.is_err());
            store
                .signed_url(Method::GET, &path, Duration::from_secs(120))
                .await
                .unwrap()
        });
    let get = || t.client.get(url.clone());
    assert_eq!(send(get(), 200).text().unwrap(), "worker");
    send(get().header("x-amz-security-token", token), 403);
    code(
        get().header("x-test-time", (now + 60) * 1000),
        403,
        "ExpiredRequest",
    );
    send(
        t.client.get(
            url.as_str()
                .replace("X-Amz-Security-Token=", "X-Amz-Security-Token=A"),
        ),
        403,
    );
}

fn with_checksums(t: &Twin, key: &str) -> Response {
    send(
        signed(
            t,
            Method::GET,
            key,
            UNSIGNED,
            &[("x-amz-checksum-mode", "ENABLED")],
        )
        .0
        .header("x-test-time", NOW),
        200,
    )
}

#[test]
fn worker_and_s3_checksums_survive_restart_and_reject_mismatch() {
    let worker = r#"
    export default { async fetch(r,{ARCHIVE:b}) {
        const [_,op,algo]=new URL(r.url).pathname.split("/");
        try {
            const data=new TextEncoder().encode("123456789");
            const digest=async()=>algo==="md5"?"25f9e794323b453885f5181f1b624d0b":
                crypto.subtle.digest(algo.replace("sha","SHA-"),data);
            const obj=op==="get"?await b.head("checked"):
                await b.put("checked",op==="bad"?"broken":data,{[algo]:await digest()});
            return Response.json(obj.checksums.toJSON());
        }catch(e){return new Response(String(e),{status:409})}
    }}"#;
    let mut t = Twin::start(&[], &[("digest.mjs", worker)]);
    let key = "tinyflare/checked";
    let sha1 = "f7c3bc1d808e04732adf679965ccc34ca7ae3441";
    for (algo, expected) in [
        ("md5", hex::encode(Md5::digest("123456789"))),
        ("sha1", sha1.to_string()),
        ("sha384", hex::encode(sha2::Sha384::digest("123456789"))),
        ("sha512", hex::encode(sha2::Sha512::digest("123456789"))),
        ("sha256", hash("123456789")),
    ] {
        let written: Value = send(t.request(Method::POST, &format!("/write/{algo}")), 200)
            .json()
            .unwrap();
        assert_eq!(written[algo], expected);
        let error = send(t.request(Method::POST, &format!("/bad/{algo}")), 409)
            .text()
            .unwrap();
        assert!(error.contains("BadDigest"), "{error}");
        assert_eq!(t.read(key), b"123456789");
    }
    t.restart();
    assert_eq!(
        with_checksums(&t, key).headers()["x-amz-checksum-sha256"],
        STANDARD.encode(Sha256::digest("123456789"))
    );
    let checksum = STANDARD.encode(hex::decode(sha1).unwrap());
    send(
        put(&t, key, &[("x-amz-checksum-sha1", &checksum)]).body("123456789"),
        200,
    );
    t.restart();
    let result: Value = send(t.request(Method::GET, "/get/sha1"), 200)
        .json()
        .unwrap();
    assert_eq!(result["sha1"], sha1);
    // RFC 3174's two-block padding and million-byte vectors.
    for (data, expected) in [
        (
            b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq".to_vec(),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1",
        ),
        (
            vec![b'a'; 1_000_000],
            "34aa973cd4c4daa4f61eeb2bdbad27316534016f",
        ),
    ] {
        let sum = STANDARD.encode(hex::decode(expected).unwrap());
        send(
            put(&t, key, &[("x-amz-checksum-sha1", &sum)]).body(data),
            200,
        );
    }
}

#[test]
fn file_backed_reads_release_the_database_and_preserve_a_snapshot() {
    let worker = r#"export default { async fetch(r,{ARCHIVE:b}) {
        const obj=await b.get("large");return new Response(obj.body);
    }}"#;
    let t = Twin::start(&[], &[("large.mjs", worker)]);
    let key = "tinyflare/large";
    let bytes = vec![42u8; 6 << 20];
    send(t.s3(Method::PUT, key).body(bytes.clone()), 200);
    let held = send(t.s3(Method::GET, key), 200);
    let worker = send(t.request(Method::GET, "/"), 200);
    let partial = send(
        t.s3(Method::GET, key).header("range", "bytes=1-1500000"),
        206,
    );
    assert_eq!(partial.bytes().unwrap().as_ref(), &bytes[1..=1_500_000]);
    send(t.s3(Method::PUT, key).body("new"), 200);
    assert_eq!(t.read(key), b"new");
    assert_eq!(held.bytes().unwrap().as_ref(), &bytes);
    assert_eq!(worker.bytes().unwrap().as_ref(), &bytes);
}

#[test]
fn multipart_crc64_validates_full_payload_and_atomic_retry() {
    let mut t = Twin::start(&[], &[]);
    let key = "tinyflare/checked";
    send(t.s3(Method::PUT, key).body("old"), 200);
    let start = |kind| {
        signed(
            &t,
            Method::POST,
            "tinyflare/checked?uploads=",
            UNSIGNED,
            &[
                ("x-amz-checksum-algorithm", "CRC64NVME"),
                ("x-amz-checksum-type", kind),
            ],
        )
        .0
        .header("x-test-time", NOW)
    };
    code(start("COMPOSITE"), 501, "NotImplemented");
    let result = send(start("FULL_OBJECT"), 200).text().unwrap();
    let id = result
        .split_once("<UploadId>")
        .unwrap()
        .1
        .split_once('<')
        .unwrap()
        .0;
    let upload = format!("{key}?uploadId={id}");
    let target = format!("{key}?partNumber=1&uploadId={id}");
    let header = "x-amz-checksum-crc64nvme";
    let checksum = STANDARD.encode(0xae8b14860a799888u64.to_be_bytes());
    code(
        put(&t, &target, &[(header, &checksum)]).body("123456780"),
        400,
        "BadDigest",
    );
    code(
        put(&t, &target, &[("x-amz-checksum-crc32c", "4waSgw==")]).body("123456789"),
        400,
        "InvalidArgument",
    );
    let part = send(
        put(&t, &target, &[(header, &checksum)]).body("123456789"),
        200,
    );
    assert_eq!(part.headers()[header], checksum);
    let etag = tag(&part);
    t.restart();
    let listing = send(
        signed(&t, Method::GET, &upload, UNSIGNED, &[])
            .0
            .header("x-test-time", NOW),
        200,
    )
    .text()
    .unwrap();
    let field = format!("<ChecksumCRC64NVME>{checksum}</ChecksumCRC64NVME>");
    assert!(listing.contains(&field), "{listing}");
    let finish = |sum| {
        signed(
            &t,
            Method::POST,
            &upload,
            UNSIGNED,
            &[(header, sum), ("x-amz-checksum-type", "FULL_OBJECT")],
        )
        .0
        .header("x-test-time", NOW)
    };
    let xml = manifest(&[(1, &etag)]).replace("<Part>", &format!("<Part>{field}"));
    code(
        finish(&checksum).body(xml.replace(&checksum, "bogus")),
        400,
        "InvalidPart",
    );
    code(finish("AAAAAAAAAAA=").body(xml.clone()), 400, "BadDigest");
    assert_eq!(t.read(key), b"old");
    let response = send(finish(&checksum).body(xml), 200).text().unwrap();
    assert!(response.contains(&field));
    t.restart();
    let read = with_checksums(&t, key);
    assert_eq!(read.headers()[header], checksum);
    assert_eq!(read.headers()["x-amz-checksum-type"], "FULL_OBJECT");
    assert_eq!(read.text().unwrap(), "123456789");
}

#[test]
fn multipart_manifest_is_namespace_aware_and_consumes_the_entire_document() {
    let t = Twin::start(&[], &[]);
    let key = "tinyflare/xml";
    let id = create(&t, key);
    let target = format!("{key}?partNumber=1&uploadId={id}");
    let etag = tag(&send(t.s3(Method::PUT, &target).body("data"), 200)).replace('"', "&#x22;");
    let xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
        <s:CompleteMultipartUpload xmlns:s = 'http://s3.amazonaws.com/doc/2006-03-01/'>
        <!-- final part -->
        <s:Part><s:ETag>{etag}</s:ETag><s:PartNumber>1</s:PartNumber></s:Part>
        </s:CompleteMultipartUpload>"#
    );
    let finish = || t.s3(Method::POST, &format!("{key}?uploadId={id}"));
    for bad in [
        xml.replace("version", "vers"),
        xml.replace("s3.amazonaws.com", "s3-amazonaws-com"),
        xml.replace("xmlns:s", "xmlns:other"),
        xml.replace("s:PartNumber", "PartNumber"),
        xml.replace("<s:Part>", "<s:Part><s:PartNumber>1</s:PartNumber>"),
        xml.replace("<!-- final part -->", "<!DOCTYPE test>"),
        xml.replace("&#x22;", "&unknown;"),
        format!("{xml}<trailing/>"),
    ] {
        code(finish().body(bad), 400, "MalformedXML");
    }
    send(finish().body(xml), 200);
    assert_eq!(t.read(key), b"data");
}

#[test]
fn signed_session_and_checksum_failures_cannot_publish_staged_parts() {
    let t = Twin::start(&[], &[]);
    let key = "tinyflare/session-multipart";
    let at = |req: RequestBuilder| req.header("x-test-time", NOW);
    let request = |action: &str, method: Method, path: &str, extra: &[(&str, &str)]| {
        let (secret, token) = session(
            &t,
            json!({"actions":[action],"paths":{"objectPaths":["session-multipart"]}}),
            NOW / 1000,
        );
        let mut fields = vec![("x-amz-security-token", token.as_str())];
        fields.extend_from_slice(extra);
        at(signed_with(&t, method, path, UNSIGNED, &fields, &secret).0)
    };
    let start = send(
        request(
            "CreateMultipartUpload",
            Method::POST,
            &format!("{key}?uploads="),
            &[("x-amz-checksum-algorithm", "SHA1")],
        ),
        200,
    )
    .text()
    .unwrap();
    let id = start
        .split_once("<UploadId>")
        .unwrap()
        .1
        .split_once('<')
        .unwrap()
        .0;
    let upload = format!("{key}?uploadId={id}");
    let target = format!("{key}?partNumber=1&uploadId={id}");
    code(
        request("PutObject", Method::PUT, &target, &[]).body("bad"),
        403,
        "AccessDenied",
    );
    let sum = "qZk+NkcGgWq6PiVxeFDCbJzQ2J0=";
    let part = send(
        request(
            "UploadPart",
            Method::PUT,
            &target,
            &[("x-amz-checksum-sha1", sum)],
        )
        .body("abc"),
        200,
    );
    let etag = tag(&part);
    code(
        request("GetObject", Method::GET, &upload, &[]),
        403,
        "AccessDenied",
    );
    assert!(
        send(request("ListParts", Method::GET, &upload, &[]), 200)
            .text()
            .unwrap()
            .contains(sum)
    );
    let xml = manifest(&[(1, &etag)]).replace(
        "</Part>",
        &format!("<ChecksumSHA1>{sum}</ChecksumSHA1></Part>"),
    );
    code(
        request("CreateMultipartUpload", Method::POST, &upload, &[]).body(xml.clone()),
        403,
        "AccessDenied",
    );
    code(
        request(
            "CompleteMultipartUpload",
            Method::POST,
            &upload,
            &[("x-amz-checksum-sha1", sum)],
        )
        .body(xml.clone()),
        400,
        "BadDigest",
    );
    send(t.s3(Method::GET, key), 404);
    let response = send(
        request("CompleteMultipartUpload", Method::POST, &upload, &[]).body(xml),
        200,
    )
    .text()
    .unwrap();
    let read = with_checksums(&t, key);
    let actual = read.headers()["x-amz-checksum-sha1"].to_str().unwrap();
    assert!(actual.ends_with("-1") && response.contains(actual));
    assert_eq!(read.headers()["x-amz-checksum-type"], "COMPOSITE");
    assert_eq!(read.text().unwrap(), "abc");
}
