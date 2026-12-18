//! Cloudflare's client-signed temporary credential format. This only trusts
//! the fixed local parent key and a token issued for this loopback origin.
use super::*;
use serde::{Deserialize, Serialize};

const DENIED: Failure = Failure(403, "AccessDenied");
const ACTIONS: &[&str] = &[
    "HeadBucket",
    "HeadObject",
    "GetObject",
    "GetBucketLocation",
    "ListObjectsV1",
    "ListObjectsV2",
    "ListMultipartUploads",
    "ListParts",
    "PutObject",
    "DeleteObject",
    "DeleteObjects",
    "DeleteObjectsByPrefix",
    "CopyObject",
    "CreateMultipartUpload",
    "UploadPart",
    "UploadPartCopy",
    "AbortMultipartUpload",
    "CompleteMultipartUpload",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Protected {
    alg: String,
    typ: String,
}

#[derive(Deserialize, Serialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Paths {
    #[serde(default)]
    prefix_paths: Vec<String>,
    #[serde(default)]
    object_paths: Vec<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Session {
    iss: String,
    aud: String,
    sub: String,
    iat: i64,
    exp: i64,
    bucket: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    actions: Option<Vec<String>>,
    #[serde(default)]
    paths: Paths,
}

impl Session {
    pub fn parse(token: &str, host: &str, now: i64) -> Result<(Self, String)> {
        let wire = STANDARD.decode(token).map_err(|_| DENIED)?;
        let jwt = std::str::from_utf8(&wire)
            .ok()
            .and_then(|s| s.strip_prefix("jwt/"))
            .ok_or(DENIED)?;
        let (input, sig) = jwt.rsplit_once('.').ok_or(DENIED)?;
        let signature = URL_SAFE_NO_PAD.decode(sig).map_err(|_| DENIED)?;
        auth::mac(SECRET.as_bytes(), input)
            .verify_slice(&signature)
            .map_err(|_| DENIED)?;
        let (protected, payload) = input.split_once('.').ok_or(DENIED)?;
        let decode = |s: &str| URL_SAFE_NO_PAD.decode(s).map_err(|_| DENIED);
        let protected: Protected =
            serde_json::from_slice(&decode(protected)?).map_err(|_| DENIED)?;
        ensure!(protected.alg == "HS256" && protected.typ == "JWT", DENIED);
        let claims: Session = serde_json::from_slice(&decode(payload)?).map_err(|_| INVALID)?;
        ensure!(
            claims.iss == ACCESS && claims.aud == host && claims.sub == "local",
            DENIED
        );
        let seconds = now.div_euclid(1000);
        ensure!(claims.iat <= seconds && claims.iat < claims.exp, DENIED);
        ensure!(seconds < claims.exp, Failure(403, "ExpiredRequest"));
        claims.validate()?;
        Ok((claims, hex::encode(Sha256::digest(jwt))))
    }

    fn validate(&self) -> Result<()> {
        match (&self.actions, self.scope.as_deref()) {
            (Some(actions), None) => ensure!(
                !actions.is_empty() && actions.iter().all(|a| ACTIONS.contains(&a.as_str())),
                INVALID
            ),
            (
                None,
                Some(
                    "admin-read-only" | "object-read-only" | "admin-read-write"
                    | "object-read-write",
                ),
            ) => (),
            _ => return Err(INVALID.into()),
        }
        Ok(())
    }

    fn path(&self, key: &str, list: bool) -> bool {
        let paths = &self.paths;
        (paths.prefix_paths.is_empty() && paths.object_paths.is_empty())
            || paths
                .prefix_paths
                .iter()
                .any(|prefix| key.starts_with(prefix))
            || (!list && paths.object_paths.iter().any(|name| name == key))
    }

    pub fn authorize(
        &self,
        method: &Method,
        path: &str,
        query: &Query,
        headers: &HeaderMap,
    ) -> Result<()> {
        let resource = path.strip_prefix(ENDPOINT).ok_or(INVALID)?;
        let (bucket, key) = resource.split_once('/').unwrap_or((resource, ""));
        ensure!(bucket == self.bucket, DENIED);
        let copy = headers.contains_key("x-amz-copy-source");
        let upload = query.contains_key("uploadId");
        let action = if key.is_empty() {
            // Require a listing wholly contained in an allowed prefix. An
            // exact object grant must never expose sibling keys via List.
            ensure!(
                self.path(query.get("prefix").map_or("", String::as_str), true),
                DENIED
            );
            match *method {
                Method::HEAD => "HeadBucket",
                Method::GET if query.contains_key("uploads") => "ListMultipartUploads",
                Method::GET => "ListObjectsV2",
                _ => return Err(DENIED.into()),
            }
        } else {
            ensure!(self.path(key, false), DENIED);
            if copy {
                let (bucket, key) = copy_source(headers)?;
                ensure!(bucket == self.bucket && self.path(&key, false), DENIED);
            }
            match *method {
                Method::GET if upload => "ListParts",
                Method::GET => "GetObject",
                Method::HEAD => "HeadObject",
                Method::PUT if copy && upload => "UploadPartCopy",
                Method::PUT if copy => "CopyObject",
                Method::PUT if upload => "UploadPart",
                Method::PUT => "PutObject",
                Method::POST if query.contains_key("uploads") => "CreateMultipartUpload",
                Method::POST if upload => "CompleteMultipartUpload",
                Method::DELETE if upload => "AbortMultipartUpload",
                Method::DELETE => "DeleteObject",
                _ => return Err(DENIED.into()),
            }
        };
        if let Some(actions) = &self.actions {
            ensure!(actions.iter().any(|a| a == action), DENIED);
        } else if self.scope.as_ref().is_some_and(|s| s.ends_with("-only")) {
            ensure!(matches!(*method, Method::HEAD | Method::GET), DENIED);
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    bucket: String,
    parent_access_key_id: String,
    ttl_seconds: u64,
    actions: Option<Vec<String>>,
    permission: Option<String>,
    #[serde(default)]
    prefixes: Vec<String>,
    #[serde(default)]
    objects: Vec<String>,
}

const API: &str = "/client/v4/accounts/local/r2/temp-access-credentials";

pub(super) fn credentials(
    buckets: &BTreeSet<String>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    test_clock: bool,
) -> Result<Response> {
    use axum::{Json, response::IntoResponse};
    use serde_json::json;
    let fail = |status: u16, code: u32, message: &str| {
        Ok((
            axum::http::StatusCode::from_u16(status)?,
            Json(json!({"success":false,"result":null,
            "messages":[],"errors":[{"code":code,"message":message}]})),
        )
            .into_response())
    };
    if uri.path() != API {
        return fail(404, 10001, "Unknown resource");
    }
    if *method != Method::POST {
        return fail(405, 10001, "Method not allowed");
    }
    if headers.get_all("authorization").iter().count() != 1
        || headers
            .get("authorization")
            .is_none_or(|v| v != "Bearer tinyflare-local")
    {
        return fail(401, 10002, "Unauthorized");
    }
    if headers.contains_key("cf-r2-jurisdiction") || uri.query().is_some() {
        return fail(501, 10001, "Unsupported options");
    }
    let Some(host) = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .filter(|s| {
            !s.contains('@')
                && s.parse::<axum::http::uri::Authority>().is_ok_and(|a| {
                    matches!(a.host(), "127.0.0.1" | "localhost")
                        && a.port_u16().is_some_and(|p| p != 0)
                })
        })
    else {
        return fail(400, 10001, "Expected local endpoint");
    };
    let Ok(req) = serde_json::from_slice::<Request>(body) else {
        return fail(400, 10001, "Invalid request");
    };
    if req.parent_access_key_id != ACCESS {
        return fail(403, 10003, "AccessDenied");
    }
    if !buckets.contains(&req.bucket) {
        return fail(404, 10006, "NoSuchBucket");
    }
    if req.ttl_seconds > 604800 {
        return fail(400, 10001, "Invalid lifetime");
    }
    let now = if test_clock && headers.contains_key("x-test-time") {
        let Some(ms) = headers["x-test-time"]
            .to_str()
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
        else {
            return fail(400, 10001, "Invalid time");
        };
        ms
    } else {
        Utc::now().timestamp_millis()
    };
    let iat = now.div_euclid(1000);
    let claims = Session {
        iss: ACCESS.into(),
        sub: "local".into(),
        aud: host.into(),
        iat,
        exp: iat + req.ttl_seconds as i64,
        bucket: req.bucket,
        scope: req.permission,
        actions: req.actions,
        paths: Paths {
            prefix_paths: req.prefixes,
            object_paths: req.objects,
        },
    };
    if claims.validate().is_err() {
        return fail(400, 10001, "Invalid scope or actions");
    }
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims)?)
    );
    let jwt = format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(auth::mac(SECRET.as_bytes(), &input).finalize().into_bytes())
    );
    let result = json!({"accessKeyId":ACCESS,"secretAccessKey":hex::encode(Sha256::digest(&jwt)),"sessionToken":STANDARD.encode(format!("jwt/{jwt}"))});
    Ok((
        [("cache-control", "no-store")],
        Json(json!({"success":true,"messages":[],"errors":[],"result":result})),
    )
        .into_response())
}

// Exercise both protocols on the same origin independently of the platform
// router. The contracts suite additionally runs real standalone workerd.
#[tokio::test]
async fn local_credential_endpoint_issues_scoped_sdk_sessions() {
    use axum::{Router, body::Bytes};
    use object_store::{ObjectStore, aws::AmazonS3Builder, path::Path};
    use serde_json::{Value, json};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r2.sqlite");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TABLE objects(bucket TEXT,key TEXT,data BLOB,etag TEXT,uploaded INTEGER,metadata TEXT,PRIMARY KEY(bucket,key));").unwrap();
    crate::queues::init_r2(&db).unwrap();
    let app = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| async move {
            handle(
                &mut Connection::open(path).unwrap(),
                &BTreeSet::from(["tinyflare".to_owned()]),
                &method,
                &uri,
                &headers,
                &body,
                true,
            )
            .unwrap()
        },
    );
    let socket = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let origin = format!("http://{}", socket.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(socket, app).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let request = || client.post(format!("{origin}{API}"));
    let issue = || request().bearer_auth("tinyflare-local");
    let payload = json!({"bucket":"tinyflare","parentAccessKeyId":"tinyflare-dev","ttlSeconds":900,
        "prefixes":["data/"],"actions":["PutObject","GetObject"]});
    assert_eq!(request().json(&payload).send().await.unwrap().status(), 401);
    for (field, v, status) in [
        ("permission", json!("object-read-only"), 400),
        ("ttlSeconds", json!(604801), 400),
        ("parentAccessKeyId", json!("unknown"), 403),
        ("actions", json!(["Unknown"]), 400),
        ("bucket", json!("unknown"), 404),
    ] {
        let mut bad = payload.clone();
        bad[field] = v;
        let response = issue().json(&bad).send().await.unwrap();
        assert_eq!(response.status(), status);
        assert!(response.json::<Value>().await.unwrap()["result"].is_null());
    }
    let response = issue()
        .json(&payload)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "no-store");
    let v = response.json::<Value>().await.unwrap();
    let creds = &v["result"];
    let store = AmazonS3Builder::new()
        .with_region("auto")
        .with_bucket_name("tinyflare")
        .with_endpoint(format!("{origin}{}", ENDPOINT.trim_end_matches('/')))
        .with_access_key_id(creds["accessKeyId"].as_str().unwrap())
        .with_secret_access_key(creds["secretAccessKey"].as_str().unwrap())
        .with_token(creds["sessionToken"].as_str().unwrap())
        .with_allow_http(true)
        .build()
        .unwrap();
    let key = Path::from("data/key");
    store.put(&key, "ok".into()).await.unwrap();
    assert_eq!(store.get(&key).await.unwrap().bytes().await.unwrap(), "ok");
    assert!(matches!(
        store.delete(&key).await,
        Err(object_store::Error::PermissionDenied { .. })
    ));
    assert!(matches!(
        store.put(&Path::from("private"), "denied".into()).await,
        Err(object_store::Error::PermissionDenied { .. })
    ));
    server.abort();
    let _ = server.await;
}
