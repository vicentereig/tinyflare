use anyhow::{Context, Result, ensure};
use axum::{
    Router,
    body::Bytes,
    extract::DefaultBodyLimit,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};
use clap::Parser;
use rusqlite::Connection;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::PathBuf,
    process::Stdio,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpListener,
    process::Command,
};

mod basin;
mod binding;
mod bridge;
mod catalog;
mod control;
mod k2;
mod modules;
mod observe;
mod platform;
mod queues;
mod s3;
mod schedule;
mod transform;
mod workers;
type Db = Arc<Mutex<Connection>>;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Option<control::snapshot::Command>,
    #[arg(long, default_value = "8787")]
    port: u16,
    #[arg(long, default_value = ".state")]
    state: PathBuf,
    #[arg(long)]
    worker: Option<PathBuf>,
    #[arg(long = "module")]
    modules: Vec<PathBuf>,
    #[arg(long)]
    r2: Vec<String>,
    /// Worker Queue producer binding NAME=queue
    #[arg(long)]
    queue: Vec<String>,
    /// Queue consumer QUEUE[:BATCH_SIZE[:MAX_RETRIES[:DLQ[:RETRY_DELAY_SECONDS]]]]
    #[arg(long)]
    consumer: Vec<bridge::Consumer>,
    /// Worker Pipeline binding NAME=stream
    #[arg(long)]
    pipeline: Vec<String>,
    /// Worker text binding NAME=value
    #[arg(long)]
    var: Vec<String>,
    #[arg(long, default_value = "2026-12-01")]
    compatibility_date: String,
    #[arg(long)]
    compatibility_flag: Vec<String>,
    /// UTC cron expression to invoke the main scheduled handler
    #[arg(long)]
    cron: Vec<schedule::Cron>,
    /// Serve the local activity and resource dashboard
    #[arg(long)]
    observe: bool,
    /// Send OTLP over HTTP to a local collector (implies --observe)
    #[arg(long)]
    otlp_endpoint: Option<String>,
    #[arg(long)]
    capture: bool,
    /// Disable background ticks and enable local test time and fault controls
    #[arg(long)]
    test_clock: bool,
    #[arg(long, env = "WORKERD_BIN")]
    workerd: Option<PathBuf>,
}

fn respond(result: Result<Response>) -> Response {
    result.unwrap_or_else(|e| {
        eprintln!("Tinyflare: {e:#}");
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "Internal error",
        )
            .into_response()
    })
}

async fn listener(port: u16) -> Result<TcpListener> {
    Ok(TcpListener::bind(("127.0.0.1", port)).await?)
}

async fn r2_service(db: Db, bucket: String) -> Result<(String, tokio::task::JoinHandle<()>)> {
    let socket = listener(0).await?;
    let address = socket.local_addr()?.to_string();
    let router = Router::new()
        .fallback(move |headers: HeaderMap, body: Bytes| async move {
            // A pipeline roll can hold this connection while encoding Parquet.
            let result = tokio::task::spawn_blocking(move || {
                let mut store = db
                    .lock()
                    .map_err(|_| anyhow::anyhow!("R2 connection unavailable"))?;
                let start = std::time::Instant::now();
                let result = binding::handle(&mut store, &bucket, &headers, &body);
                crate::observe::event(
                    "r2",
                    start.elapsed(),
                    result.as_ref().is_ok_and(|r| r.status().is_success()),
                );
                result
            })
            .await;
            respond(result.unwrap_or_else(|e| Err(e.into())))
        })
        .layer(DefaultBodyLimit::max(64 << 20));
    let task = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
    Ok((address, task))
}

fn main() -> Result<()> {
    let mut args = Args::parse();
    if let Some(command) = args.command.take() {
        return command.run(&args.state);
    }
    // Hold the writer lock through runtime shutdown, including outstanding
    // spawn_blocking tasks which can outlive the HTTP server.
    let _writer = control::snapshot::writer(&args.state)?;
    if args.test_clock {
        control::load(&args.state)?;
    }
    serve(args)
}

#[tokio::main(worker_threads = 2)]
async fn serve(args: Args) -> Result<()> {
    let monitoring = args.observe || args.otlp_endpoint.is_some();
    if monitoring {
        observe::init(args.state.clone(), args.otlp_endpoint.clone())?;
    }
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let socket = listener(args.port).await?;
    let address = socket.local_addr()?;
    let origin = format!("http://{address}");
    let mut bindings = BTreeMap::from([("ARCHIVE".to_owned(), "tinyflare".to_owned())]);
    for spec in &args.r2 {
        let (name, bucket) = spec.split_once('=').context("Expected --r2 NAME=bucket")?;
        ensure!(
            !name.is_empty()
                && !name.as_bytes()[0].is_ascii_digit()
                && name.bytes().all(|x| x.is_ascii_alphanumeric() || x == b'_')
                && (3..=63).contains(&bucket.len())
                && !bucket.starts_with('-')
                && !bucket.ends_with('-')
                && bucket
                    .bytes()
                    .all(|x| x.is_ascii_lowercase() || x.is_ascii_digit() || x == b'-'),
            "Bad binding"
        );
        ensure!(
            bindings
                .insert(name.to_owned(), bucket.to_owned())
                .is_none(),
            "Duplicate binding"
        );
    }
    let buckets: BTreeSet<_> = bindings.values().cloned().collect();
    let db = Connection::open(args.state.join("r2.sqlite"))?;
    db.execute_batch("PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS objects(bucket TEXT,key TEXT,data BLOB,etag TEXT,uploaded INTEGER,metadata TEXT,PRIMARY KEY(bucket,key));")?;
    let db = Arc::new(Mutex::new(db));
    let legacy = args.state.join("streams");
    if legacy.is_dir() && fs::read_dir(legacy)?.next().is_some() {
        eprintln!(
            "Previous workerd streams detected. Rust K2 uses k2.sqlite and leaves the old streams untouched."
        );
    }
    let bin = args.workerd.clone().unwrap_or_else(|| {
        let local = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".bin/workerd");
        if local.exists() {
            local
        } else {
            "workerd".into()
        }
    });
    let platform =
        platform::Platform::open(&args, db.clone(), buckets.clone(), bin.clone(), address)?;
    let key = uuid::Uuid::new_v4().simple().to_string();
    let mut services = vec![];
    let mut names = bindings.keys().cloned().collect();
    let extra = bridge::wire(
        &args,
        platform.queues.clone(),
        db.clone(),
        &mut names,
        &mut services,
    )
    .await?;
    // CLI producer and bucket registrations are connection-local. Rebuild
    // them from validated flags on every start, including after restore.
    queues::configure_bindings(
        &platform.queues.lock().unwrap(),
        &args.queue,
        &buckets,
        control::now(),
    )?;
    let date = chrono::NaiveDate::parse_from_str(&args.compatibility_date, "%Y-%m-%d")?;
    let flags = serde_json::to_string(&args.compatibility_flag)?;
    fs::write(path.join("pipeline.mjs"), include_str!("../pipeline.mjs"))?;
    for bucket in &buckets {
        let (address, _task) = r2_service(db.clone(), bucket.clone()).await?;
        services.push(format!(
            r#"(name="r2-{bucket}",external=(address="{address}",http=()))"#
        ));
    }
    let r2 = bindings
        .iter()
        .map(|(n, b)| format!(r#"(name="{n}",r2Bucket="r2-{b}")"#))
        .chain(extra)
        .collect::<Vec<_>>()
        .join(",");
    fs::write(path.join("gateway.mjs"), include_str!("../gateway.mjs"))?;
    fs::write(path.join("worker.mjs"), include_str!("../worker.mjs"))?;
    let config = path.join("tinyflare.capnp");
    fs::write(
        &config,
        format!(
            r#"using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
 sockets=[(name="http",address="127.0.0.1:0",http=(),service="gateway")],
 services=[
  {},
  (name="deny",worker=(compatibilityDate="2026-12-01",globalOutbound="deny",modules=[(name="deny.js",esModule="export default {{fetch(){{return new Response(null,{{status:403}})}}}};")])),
  (name="gateway",worker=(compatibilityFlags=["service_binding_extra_handlers"],compatibilityDate="2026-12-01",globalOutbound="deny",
   modules=[(name="gateway.mjs",esModule=embed "gateway.mjs")],bindings=[(name="DELIVERY_KEY",text="{key}"),(name="APP",service="app"),(name="SERVICES",service="services")])),
  (name="app",worker=(compatibilityDate="{date}",compatibilityFlags={flags},globalOutbound="deny",modules=[{}],bindings=[{}])),
  (name="services",worker=(compatibilityDate="2026-12-01",globalOutbound="deny",
   modules=[(name="worker.mjs",esModule=embed "worker.mjs")],
   bindings=[(name="ARCHIVE",r2Bucket="r2-tinyflare"),(name="CAPTURE",json="{}")]))
 ]);
"#,
            services.join(","),
            modules::modules(args.worker.as_deref(), &args.modules, path)?,
            r2,
            args.capture
        ),
    )?;
    let mut child = Command::new(bin)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .args(["serve", "--experimental", "--control-fd=1"])
        .arg(config)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .context("Install workerd or set WORKERD_BIN")?;
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let line = lines
        .next_line()
        .await?
        .context("workerd failed to start")?;
    let port = serde_json::from_str::<serde_json::Value>(&line)?["port"]
        .as_u64()
        .context("No workerd port")?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let dispatch = bridge::Dispatch {
        db: platform.queues.clone(),
        fleet: platform.fleet.clone(),
        consumer: args.consumer,
        port,
        token: key,
        client: client.clone(),
    };
    platform.background(dispatch.clone());
    let router = Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap, incoming: axum::body::Body| async move {
            let path = uri.path();
            if path=="/cdn-cgi/local/observe" || path.starts_with("/cdn-cgi/local/observe/"){
                if !monitoring || !matches!(path,"/cdn-cgi/local/observe"|"/cdn-cgi/local/observe/") {
                    return axum::http::StatusCode::NOT_FOUND.into_response();
                }
                if method!=Method::GET && method!=Method::HEAD{
                    return axum::http::StatusCode::METHOD_NOT_ALLOWED.into_response();
                }
                return ([("cache-control","no-store"),("content-security-policy","default-src 'self'; connect-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'")],
                    axum::response::Html(include_str!("../dashboard.html"))).into_response()
            }
            if !control::service(path) && !path.starts_with("/__tinyflare/") {
                return respond(
                    platform
                        .fleet
                        .http(&client, port, method, uri, headers, incoming)
                        .await,
                );
            }
            let Ok(body) = axum::body::to_bytes(incoming, 64 << 20).await else {
                return axum::http::StatusCode::PAYLOAD_TOO_LARGE.into_response();
            };
            platform
                .route(&dispatch, &method, &uri, &headers, &body)
                .await
                .unwrap_or_else(|| axum::http::StatusCode::NOT_FOUND.into_response())
        },
    );
    let state = args.state;
    let test_clock = args.test_clock;
    let router = router.route(
        control::CLOCK,
        axum::routing::any(
            move |method: Method, headers: HeaderMap, body: Bytes| async move {
                if !test_clock {
                    return axum::http::StatusCode::NOT_FOUND.into_response();
                }
                respond(
                    tokio::task::spawn_blocking(move || {
                        control::clock(&state, method, headers, body)
                    })
                    .await
                    .unwrap_or_else(|e| Err(e.into())),
                )
            },
        ),
    );
    let router = if test_clock {
        router.layer(axum::middleware::from_fn(control::middleware))
    } else {
        router
    };
    let router = if monitoring {
        router.layer(axum::middleware::from_fn(observe::middleware))
    } else {
        router
    };
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    println!("Worker {origin}");
    if monitoring {
        println!("Dashboard {origin}/cdn-cgi/local/observe");
    }
    println!("K2 {origin}/k2/events");
    println!("R2 {origin}/cdn-cgi/local/r2/s3");
    tokio::select! {
        res=axum::serve(socket,router)=>res?,
        _=tokio::signal::ctrl_c()=>{},
        _=term.recv()=>{},
        status=child.wait()=>anyhow::bail!("workerd exited: {:?}",status?),
    }
    child.kill().await?;
    Ok(())
}

// Preserve backpressure and cancellation through the public Worker endpoint.
async fn proxy(
    client: &reqwest::Client,
    port: u64,
    method: Method,
    uri: Uri,
    mut headers: HeaderMap,
    incoming: axum::body::Body,
) -> Result<Response> {
    let url = format!(
        "http://127.0.0.1:{port}{}",
        uri.path_and_query().context("Expected path")?
    );
    let framed =
        headers.contains_key("transfer-encoding") || headers.contains_key("content-length");
    headers.remove("connection");
    headers.remove("transfer-encoding");
    let mut request = client.request(method, url).headers(headers);
    if framed {
        request = request.body(reqwest::Body::wrap_stream(incoming.into_data_stream()));
    }
    let mut response: axum::http::Response<reqwest::Body> = request.send().await?.into();
    response.headers_mut().remove("transfer-encoding");
    response.headers_mut().remove("connection");
    Ok(response.map(axum::body::Body::new))
}
