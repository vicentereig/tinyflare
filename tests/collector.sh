#!/bin/sh
# Verify actual OTLP decoding with the collector and server sharing only loopback.
set -eu
cd "$(dirname "$0")"
image=${1:-tinyflare:local}
collector=
server=
cleanup() {
  if [ -n "$server" ]; then docker stop -t 3 "$server" >/dev/null; fi
  if [ -n "$collector" ]; then docker stop -t 3 "$collector" >/dev/null; fi
}
trap cleanup EXIT
collector=$(docker run --rm --network none -d \
  -v "$PWD/otel-collector.yaml:/etc/otelcol/config.yaml:ro" \
  otel/opentelemetry-collector:0.167.0)
server=$(docker run --rm --network "container:$collector" --memory=512m --cpus=1 -d \
  "$image" --queue JOBS=jobs --otlp-endpoint http://127.0.0.1:4318)
sleep 1
docker exec "$server" bash -ec '
  exec 3<>/dev/tcp/127.0.0.1/8787
  printf "GET /client/v4/accounts/local/queues?name=private-canary HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer tinyflare-local\r\nConnection: close\r\n\r\n" >&3
  cat <&3' | grep -q '200 OK'
for i in 1 2 3 4 5 6 7 8; do
  sleep 1
  logs=$(docker logs "$collector" 2>&1)
  if printf '%s\n' "$logs" | grep -E 'private-canary|tinyflare-local' >/dev/null; then
    echo "Unexpected request details in OTLP data" >&2
    exit 1
  fi
  if printf '%s\n' "$logs" | grep -F 'Trace ID' >/dev/null && printf '%s\n' "$logs" | grep -F 'tinyflare.rss' >/dev/null && printf '%s\n' "$logs" | grep -F 'http.server.request.duration' >/dev/null; then
    echo "Collector decoded spans, request duration and memory metrics."
    exit 0
  fi
done
docker logs "$server" >&2
echo "Missing telemetry in collector output" >&2
exit 1
