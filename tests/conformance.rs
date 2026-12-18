//! Offline differential protocol tests. See docs/conformance.md.
#[path = "conformance/record.rs"]
mod record;
#[path = "conformance/scenario.rs"]
mod scenario;
#[path = "conformance/server.rs"]
mod server;

use anyhow::{Context, Result, ensure};
use record::Recorder;
use serde_json::{Value, json};
use std::io::{Read, Write};

const BASELINE: &str = include_str!("conformance/local.jsonl");

fn capture() -> Result<Vec<Value>> {
    let dir = tempfile::tempdir()?;
    let mut server = server::Server::start(dir.path())?;
    let mut recorder = Recorder::default();
    let mut rows = vec![];
    for step in scenario::steps() {
        if step.restart {
            drop(server);
            server = server::Server::start(dir.path())?;
        }
        let request = recorder.request(&step).context(step.name)?;
        let (path, body) = recorder.expand(&step).context(step.name)?;
        let raw = server.send(&step, &path, body).context(step.name)?;
        let response = recorder
            .response(&step, &raw, server::EPOCH + step.offset)
            .context(step.name)?;
        rows.push(
            json!({"source":"local","request":request,"response":response,
            "restart":step.restart,"offset_ms":step.offset}),
        );
    }
    Ok(rows)
}

fn parse(data: &str) -> Result<Vec<Value>> {
    let rows = data
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(!rows.is_empty(), "empty cassette");
    Ok(rows)
}

fn save(file: &str, rows: &[Value]) -> Result<()> {
    std::fs::create_dir_all("target")?;
    let mut out = tempfile::NamedTempFile::new_in("target")?;
    for row in rows {
        writeln!(out, "{row}")?;
    }
    out.persist(format!("target/{file}"))?;
    Ok(())
}

// Keep --include-ignored noninteractive. An explicit mode is required to read
// stdin or replace any candidate. No mode issues requests to hosted services.
#[test]
#[ignore = "opt-in cassette commands"]
fn cassette_tool() -> Result<()> {
    match std::env::var("TINYFLARE_CASSETTE").as_deref() {
        Err(std::env::VarError::NotPresent) => Ok(()),
        Ok("record-local") => save("local.jsonl", &capture()?),
        Ok("sanitize-hosted") => save("hosted.jsonl", &sanitize_hosted(input()?)?),
        Ok("replay-hosted") => compare(&input()?, &capture()?, "hosted"),
        _ => anyhow::bail!("unknown TINYFLARE_CASSETTE mode"),
    }
}

#[test]
fn replay_local() -> Result<()> {
    let expected = parse(BASELINE)?;
    let actual = capture()?;
    check_public(&actual)?;
    compare(&expected, &actual, "local")
}

fn compare(expected: &[Value], actual: &[Value], source: &str) -> Result<()> {
    ensure!(!expected.is_empty(), "empty cassette");
    let mut remaining = actual.iter();
    for row in expected {
        ensure!(row["source"] == source, "wrong provenance");
        if source == "hosted" {
            ensure!(
                row["request"]["case"] != "pipelines.flush",
                "local-only control"
            );
        }
        let matches = |v: &Value| v["request"]["case"] == row["request"]["case"];
        let current = if source == "hosted" {
            remaining.find(|v| matches(v))
        } else {
            remaining.next().filter(|v| matches(v))
        }
        .context("missing or reordered case")?;
        let name = current["request"]["case"].as_str().unwrap();
        if source == "local" {
            ensure!(
                row["restart"] == current["restart"] && row["offset_ms"] == current["offset_ms"],
                "{name}: local controls differ"
            );
        }
        ensure!(
            row["request"] == current["request"],
            "{name}: request differs"
        );
        let mut response = row["response"].clone();
        if source == "hosted" && matches!(name, "k2.first" | "k2.again") {
            let elapsed = row["elapsed_ms"].as_u64().context("missing elapsed_ms")?;
            account_for_latency(&mut response, elapsed)?;
        }
        ensure!(
            response == current["response"],
            "{name}: response differs, sanitized local observation {}",
            current["response"]
        );
    }
    ensure!(
        source == "hosted" || remaining.next().is_none(),
        "unexpected extra exchange"
    );
    Ok(())
}

// A lease starts between sending a poll and receiving the reply. Keep the
// measured delta in the cassette. Give local virtual time no tolerance.
fn account_for_latency(response: &mut Value, elapsed: u64) -> Result<()> {
    ensure!(elapsed <= 20_000, "poll exceeded capture timeout");
    if let Some(duration) = response["effect"]["lease_ms"].as_u64()
        && (300_000..=300_000 + elapsed).contains(&duration)
    {
        response["effect"]["lease_ms"] = json!(300_000);
    }
    Ok(())
}

fn input() -> Result<Vec<Value>> {
    let mut data = String::new();
    std::io::stdin().take(8_388_609).read_to_string(&mut data)?;
    ensure!(data.len() <= 8_388_608, "cassette too large");
    parse(&data)
}

fn sanitize_hosted(input: Vec<Value>) -> Result<Vec<Value>> {
    let mut recorder = Recorder::default();
    let mut steps = scenario::steps().into_iter();
    let mut rows = vec![];
    ensure!(!input.is_empty(), "empty capture");
    for raw in input {
        ensure!(
            raw["source"] == "hosted" && raw["response"].get("body").is_some(),
            "expected raw hosted response"
        );
        let step = steps
            .find(|s| raw["request"]["case"] == s.name && s.name != "pipelines.flush")
            .context("unknown, local-only or out-of-order case")?;
        let request = recorder.request(&step).context(step.name)?;
        ensure!(
            raw["request"] == request,
            "{}: wrong request descriptor",
            step.name
        );
        let now = raw["observed_ms"].as_u64().context("missing observed_ms")?;
        let response = recorder.response(&step, &raw["response"], now)?;
        let mut row = json!({"source":"hosted","request":request,"response":response});
        if matches!(step.name, "k2.first" | "k2.again") {
            let elapsed = raw["elapsed_ms"]
                .as_u64()
                .filter(|v| *v <= 20_000)
                .context("poll needs a measured elapsed_ms within 20s")?;
            row["elapsed_ms"] = json!(elapsed);
        }
        rows.push(row);
    }
    Ok(rows)
}

fn check_public(rows: &[Value]) -> Result<()> {
    for rule in parse(include_str!("conformance/public.jsonl"))? {
        ensure!(
            rule["source"] == "public"
                && rule["url"]
                    .as_str()
                    .is_some_and(|url| url.starts_with("https://developers.cloudflare.com/")),
            "missing public reference"
        );
        let row = rows
            .iter()
            .find(|row| row["request"]["case"] == rule["case"])
            .context("unknown public case")?;
        let expected = rule["expect"]
            .as_object()
            .filter(|v| !v.is_empty())
            .context("no public assertions")?;
        for (path, value) in expected {
            ensure!(
                row["response"].pointer(path) == Some(value),
                "{} {path} differs from {}",
                rule["case"],
                rule["url"]
            );
        }
    }
    Ok(())
}

#[test]
fn detects_drift_and_missing_or_reordered_exchanges() -> Result<()> {
    let rows = parse(BASELINE)?;
    for (name, path, value) in [
        ("workers.invalid", "/response/status", json!(200)),
        ("r2.read", "/response/etag", json!("etag#2")),
        ("queues.ack", "/request/refs/lease_id", json!("lease_id#2")),
        ("k2.again", "/response/effect/batch", json!("batch_id#1")),
        ("k2.first", "/response/effect/lease_ms", json!(1)),
        (
            "pipelines.lookup",
            "/response/effect/sink",
            json!("sink_id#2"),
        ),
        ("catalog.after", "/response/effect/snapshots", json!(0)),
        ("sql.invalid", "/response/error/code", json!(40003)),
        ("sql.read", "/response/effect/ordered_values", json!(false)),
    ] {
        let mut changed = rows.clone();
        let row = changed
            .iter_mut()
            .find(|row| row["request"]["case"] == name)
            .unwrap();
        *row.pointer_mut(path).unwrap() = value;
        let error = compare(&rows, &changed, "local").unwrap_err();
        assert!(error.to_string().contains(name));
        if name == "sql.invalid" {
            assert!(check_public(&changed).is_err());
        }
    }
    assert!(compare(&rows, &rows[1..], "local").is_err());
    let mut reordered = rows.clone();
    reordered.swap(0, 1);
    assert!(compare(&rows, &reordered, "local").is_err());
    assert!(compare(&rows, &rows, "hosted").is_err());
    assert!(sanitize_hosted(rows).is_err());
    Ok(())
}

#[test]
fn recording_drops_untrusted_strings_and_preserves_equivalence() -> Result<()> {
    let secret = "SHOULD-NEVER-APPEAR";
    let mut recorder = Recorder::default();
    let mut data = String::new();
    for step in scenario::steps() {
        let request = recorder.request(&step)?;
        data.push_str(&request.to_string());
        let raw = json!({"status":200,
            "headers":{"content-type":format!("text/plain; {secret}"),"authorization":secret,
                "set-cookie":secret,"etag":secret,"location":format!("https://invalid/?X-Amz-Signature={secret}")},
            "body":{"result":{"id":secret,"queue_id":secret,"version_id":secret,
                "config":{"token":secret,"credentials":{"secret_access_key":secret}},
                "records":[{"content":secret,"headers":{"x-token":secret}}],
                "messages":[{"lease_id":secret,"body":secret}],"rows":[{"milli":secret}],
                "batch_id":if step.name=="k2.again" {"changed"} else {secret}},
                "metadata":{"table-uuid":secret},secret:secret}});
        let actual = recorder.response(&step, &raw, 0)?;
        if step.name == "k2.again" {
            assert_eq!(actual["effect"]["batch"], "batch_id#2");
        }
        if step.name == "k2.repeat" {
            assert_eq!(actual["effect"]["subscription"], "subscription_id#1");
        }
        data.push_str(&actual.to_string());
        let error = json!({"status":400,"body":{"error":{"code":secret,"message":secret,"retryable":secret}}});
        data.push_str(&recorder.response(&step, &error, 0)?.to_string());
    }
    for value in [
        secret,
        "tinyflare-local",
        "dummy-local-credential",
        "payload-A",
        "Yg==",
        "Bearer ",
        "127.0.0.1",
    ] {
        assert!(!data.contains(value));
        assert!(!BASELINE.contains(value));
    }
    Ok(())
}

#[test]
fn bounds_lease_tolerance_and_rejects_path_injection() -> Result<()> {
    for (duration, expected) in [(299_999, 299_999), (300_010, 300_000), (300_011, 300_011)] {
        let mut response = json!({"effect":{"lease_ms":duration}});
        account_for_latency(&mut response, 10)?;
        assert_eq!(response["effect"]["lease_ms"], expected);
    }
    let mut recorder = Recorder::default();
    let mut steps = scenario::steps().into_iter();
    let create = steps.find(|s| s.name == "queues.create").unwrap();
    let lookup = steps.find(|s| s.name == "queues.lookup").unwrap();
    let raw = json!({"status":200,"body":{"result":{"queue_id":"//host/?signature=secret"}}});
    recorder.response(&create, &raw, 0)?;
    assert!(recorder.expand(&lookup).is_err());
    Ok(())
}
