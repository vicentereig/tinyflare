"""Run an offline incident triage agent against a temporary Tinyflare server."""
import base64
import json
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/debug"
API = "/client/v4/accounts/local"
PIPE = API + "/pipelines/v1/"
CONTROL = "/cdn-cgi/local/"
STREAM = "/k2/incidents"


def run(origin):
    def call(path, data=None, method=None):
        body = json.dumps(data).encode() if data is not None else None
        req = Request(origin + path, body, {
            "Authorization": "Bearer tinyflare-local", "Content-Type": "application/json",
        }, method=method)
        with urlopen(req, timeout=15) as response:
            result = json.load(response)
            assert result.get("success", True), result
            return result.get("result", result)

    now = int(time.time() * 1000)
    call(CONTROL + "clock", {"time_ms": now}, "PUT")
    schema = {"fields": [{"name": field, "type": "string", "required": True}
                         for field in ("run_id", "tool", "revision")]}
    call(API + "/basin-catalog/tinyflare/enable", {})
    call(PIPE + "streams", {"name": "decisions", "schema": schema, "worker_binding": {"enabled": True}})
    call(PIPE + "sinks", {
        "name": "archive", "type": "basin_catalog", "schema": schema,
        "format": {"type": "parquet", "compression": "snappy"},
        "config": {"account_id": "local", "bucket": "tinyflare", "namespace": "agent",
                   "token": "dummy", "table_name": "runs", "rolling_policy": {"interval_seconds": 60}},
    })
    call(PIPE + "pipelines", {"name": "publish", "sql": "INSERT INTO archive SELECT * FROM decisions"})
    url = subprocess.check_output([
        BIN / "tinyflare-provision", "apply", "--origin", origin,
        "--config", ROOT / "tests/fixtures/triage/wrangler.jsonc",
    ], text=True).strip()
    worker = url.removeprefix(origin)
    call(worker, {"revision": "v42"}, "PUT")

    # K2 supplies the incidents. A subscription keeps our place in the stream.
    jobs = [{"run_id": "a", "latency_ms": 850}, {"run_id": "b", "latency_ms": 120}]
    call(STREAM + "/produce", {"records": [
        {"content": base64.b64encode(json.dumps(job).encode()).decode()} for job in jobs
    ]})
    sub = call(STREAM + "/subscriptions", {"name": "triage", "start_at": {"type": "earliest"}})
    cursor = STREAM + "/subscriptions/" + sub["id"]
    poll = {"worker_id": "harness", "max_records": 2}
    batch = call(cursor + "/consume", poll)
    for record in batch["records"]:
        job = json.loads(base64.b64decode(record["content"]))
        accepted = call(worker, job)
        assert accepted["accepted"] == job["run_id"]

    # Dispatch one job per batch and roll the sink without a real minute of sleep.
    for _ in jobs:
        call(CONTROL + "queues/dispatch", {})
    call(CONTROL + "clock", {"time_ms": now + 61000}, "PUT")
    call(CONTROL + "pipelines/flush", {})
    query = "SELECT run_id, tool, revision FROM agent.runs ORDER BY run_id"
    rows = call("/api/v1/accounts/local/basin-sql/query/tinyflare", {"query": query})["rows"]
    assert rows == [
        {"run_id": "a", "tool": "inspect_deploy", "revision": "v42"},
        {"run_id": "b", "tool": "monitor", "revision": "none"},
    ], rows
    for row in rows:
        report = call(worker + "?id=" + row["run_id"])
        assert report == row, report
        print(row["run_id"], row["tool"], row["revision"])

    call(cursor + "/batches/" + batch["batch_id"] + "/ack", {"worker_id": poll["worker_id"]})
    remaining = call(cursor + "/consume", poll)
    assert remaining["records"] == [], remaining


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as state:
        server = subprocess.Popen([BIN / "tinyflare", "--port", "0", "--test-clock", "--state", state],
                                  cwd=ROOT, stdout=subprocess.PIPE, text=True)
        try:
            origin = server.stdout.readline().strip().removeprefix("Worker ")
            assert origin.startswith("http://127.0.0.1:"), origin
            run(origin)
        finally:
            server.terminate()
            server.wait(timeout=10)
            server.stdout.close()
