#!/bin/sh
# Use a separate client container so its CPU and memory do not count toward
# the server's one-CPU, 512 MiB budget. Only loopback networking is available.
set -eu
cd "$(dirname "$0")"
image=${1:-tinyflare:local}
file=${2:-}
set --
if [ -n "$file" ]; then
    test -f "$file"
    set -- -v "$(cd "$(dirname "$file")" && pwd)/$(basename "$file"):/probe/capture.json:ro"
fi
server=$(docker run --network none --cpus=1 --memory=512m --rm -d "$image" --observe --test-clock)
trap 'docker stop -t 3 "$server" >/dev/null' EXIT
sleep 1
docker run --rm -i --network "container:$server" \
  -v "$PWD/replay_capture.py:/probe/replay_capture.py:ro" \
  "$@" \
  -w /probe python:3.11-slim python -B - <<'PY'
import json
import time
from pathlib import Path
from urllib.request import urlopen
import replay_capture as r

r.origin = "http://127.0.0.1:8787"
source = Path("capture.json")
rows = sorted(r.stations(source if source.exists() else None), key=lambda row: row["station"])
r.provision()
start = time.monotonic()
for i in range(0, len(rows), 500):
    assert r.post(r.CONTROL + "workers/replay", rows[i:i+500])["accepted"]
for _ in range(len(rows)//500 + 2):
    if not r.post(r.CONTROL + "queues/dispatch", {})["dispatched"]:
        break
r.post(r.CONTROL + "pipelines/flush", {}, int(time.time()*1000)+61000)
got = []
for i in range(0, len(rows), 10000):
    query = f"SELECT * FROM fuel.prices ORDER BY station LIMIT 10000 OFFSET {i}"
    got.extend(r.post(r.SQL, {"query":query})["rows"])
assert got == rows and rows
print(len(got), "rows verified in", round(time.monotonic()-start,3), "s after provisioning")
time.sleep(5)
with urlopen(r.origin + r.CONTROL + "observe/data", timeout=10) as response:
    monitor = json.load(response)
assert not monitor["errors"], monitor["services"]
for name in ("cpu_percent","rss_bytes","disk_bytes"):
    measurements = [s[name] for s in monitor["samples"] if s[name] is not None]
    print(name, "sample maximum", max(measurements))
last=monitor["samples"][-1]
if last.get("cgroup_peak_bytes") is not None:
    assert last["cgroup_limit_bytes"] == 512*1024**2
    print("Cgroup measured peak", last["cgroup_peak_bytes"], "bytes")
print("Service operations", {s["name"]:s["requests"] for s in monitor["services"]})
PY
docker exec "$server" sh -ec '
  if test -r /sys/fs/cgroup/memory.peak; then
    echo "Container peak bytes $(cat /sys/fs/cgroup/memory.peak)"
    grep "^usage_usec" /sys/fs/cgroup/cpu.stat
  fi'
