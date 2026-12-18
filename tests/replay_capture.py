"""Verify station rows after Worker → Queue → Pipeline → Iceberg SQL."""
import json
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.request import Request, urlopen

BASE = "/client/v4/accounts/local"
PIPE = BASE + "/pipelines/v1/"
SQL = "/api/v1/accounts/local/basin-sql/query/tinyflare"
CONTROL = "/cdn-cgi/local/"
SOURCE = b"""
export default {
  async fetch(req, env) {
    await env.JOBS.send(await req.json(), {contentType:"json"});
    return Response.json({accepted:true});
  },
  async queue(batch, env) {
    await env.PRICES.send(batch.messages.flatMap(m => m.body));
    batch.ackAll();
  }
};
"""


def post(path, value, now=0, method="POST", mime="application/json"):
    payload = value if isinstance(value, bytes) else json.dumps(value).encode()
    req = Request(origin + path, payload, {
        "Authorization": "Bearer tinyflare-local", "Content-Type": mime,
        "x-test-time": str(now or int(time.time()*1000)),
    }, method=method)
    with urlopen(req, timeout=60) as response:
        body = json.load(response)
        assert body.get("success", True), body
        return body.get("result", body)


def provision():
    schema = {"fields": [{"name": "station", "type": "string", "required": True},
                         {"name": "milli", "type": "int64"}]}
    post(BASE + "/basin-catalog/tinyflare/enable", {})
    post(PIPE + "streams", {"name": "measured", "schema": schema, "worker_binding": {"enabled": True}})
    post(PIPE + "sinks", {
        "name": "archive", "type": "basin_catalog", "schema": schema,
        "format": {"type": "parquet", "compression": "snappy"},
        "config": {"account_id": "local", "bucket": "tinyflare", "namespace": "fuel",
                   "token": "dummy", "table_name": "prices", "rolling_policy": {"interval_seconds": 60}},
    })
    post(PIPE + "pipelines", {"name": "publish", "sql": "INSERT INTO archive SELECT * FROM measured"})
    queue = post(BASE + "/queues", {"queue_name": "captures"})
    meta = {"main_module": "app.js", "bindings": [
        {"type": "queue", "queue_name": "captures", "name": "JOBS"},
        {"type": "pipelines", "pipeline": "measured", "name": "PRICES"},
    ]}
    body = (b'--probe\r\nContent-Disposition: form-data; name="metadata"\r\n\r\n'
            + json.dumps(meta).encode()
            + b'\r\n--probe\r\nContent-Disposition: form-data; name="app.js"\r\n'
            + b'Content-Type: application/javascript+module\r\n\r\n' + SOURCE + b'\r\n--probe--\r\n')
    post(BASE + "/workers/scripts/replay", body, method="PUT", mime="multipart/form-data; boundary=probe")
    post(BASE + "/queues/" + queue["queue_id"] + "/consumers", {
        "type": "worker", "script_name": "replay", "settings": {"batch_size": 5, "max_wait_time_ms": 0}
    })


def stations(source=None):
    """Read a JSON array of station/milli rows or generate a paginated workload."""
    if source is not None:
        return json.loads(source.read_bytes())
    # Include nulls, a partial batch and a second SQL page.
    return [{"station": f"{i:05d}", "milli": None if i % 17 == 0 else 1000 + i % 900}
            for i in reversed(range(11508))]


if __name__ == "__main__":
    args = sys.argv[1:]
    source = Path(args.pop(0)) if args and not args[0].startswith("-") else None
    rows = sorted(stations(source), key=lambda r: r["station"])
    assert len(rows) == len(set(r["station"] for r in rows)) > 10000
    with tempfile.TemporaryDirectory() as state:
        start = time.monotonic()
        for phase in ("produce", "deliver", "query"):
            command = [str(Path("target/debug/tinyflare").resolve()), "--port", "0",
                       "--test-clock", "--state", state, *args]
            server = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
            try:
                origin = server.stdout.readline().strip().removeprefix("Worker ")
                assert origin.startswith("http://127.0.0.1:")
                if phase == "produce":
                    provision()
                    for i in range(0, len(rows), 500):
                        assert post(CONTROL + "workers/replay", rows[i:i+500])["accepted"]
                elif phase == "deliver":
                    count = 0
                    for _ in range(len(rows)//500 + 2):
                        n = post(CONTROL + "queues/dispatch", {})["dispatched"]
                        if not n:
                            break
                        count += n
                    assert count == (len(rows)+499)//500, count
                else:
                    when = int(time.time()*1000)+61000
                    post(CONTROL + "pipelines/flush", {}, when)
                    assert post(CONTROL + "queues/dispatch", {}, when)["dispatched"] == 0
                    actual = []
                    for offset in range(0, len(rows)+1, 10000):
                        query = f"SELECT * FROM fuel.prices ORDER BY station LIMIT 10000 OFFSET {offset}"
                        actual.extend(post(SQL, {"query": query})["rows"])
                    assert len(actual) == len(rows), (len(actual), len(rows))
                    for got, expected in zip(actual, rows):
                        assert got == expected, (got, expected)
                    print(len(actual), "station IDs and prices match")
                print(phase, round(time.monotonic()-start, 3), "elapsed seconds")
            finally:
                server.terminate()
                server.wait(timeout=10)
                server.stdout.close()
