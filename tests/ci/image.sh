#!/usr/bin/env bash
set -euo pipefail

server=$(docker run --pull=never --detach --network none "${1:?local image required}" \
    --port 0 --state /data/ci --test-clock)
trap 'docker rm -f "$server" >/dev/null' EXIT

# docker logs includes previous starts. Wait for this boot's ephemeral port.
probe() {
    local boot=$1 port
    for ((i=0; i<100; i++)); do
        port=$(docker logs "$server" 2>&1 |
            sed -n 's|^Worker http://127\.0\.0\.1:\([0-9][0-9]*\)$|\1|p' |
            sed -n "${boot}p")
        if [[ -n $port ]]; then break; fi
        sleep 0.1
    done
    if [[ ! $port =~ ^[1-9][0-9]*$ ]]; then
        docker logs "$server" >&2
        exit 1
    fi

    # Both the client and listener are inside the network-disabled container.
    docker exec -i "$server" bash -euo pipefail -s -- "$port" "$boot" <<'PROBE'
port=$1
boot=$2
test "$(id -u)" -ne 0
"$WORKERD_BIN" --version
test -s /data/ci/r2.sqlite
request() {
    local response
    exec 3<>"/dev/tcp/127.0.0.1/$port"
    printf '%s %s HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n\r\n' "$1" "$2" >&3
    response=$(timeout 10 cat <&3)
    exec 3>&-
    echo "Boot $boot $1 $2 ${response%%$'\r'*}"
    [[ $response == "HTTP/1.1 $3 "* && $response == *"${4:-}"* ]]
}

route=/cdn-cgi/local/workers/check/
if [[ $boot == 1 ]]; then
    request GET / 404
    request POST / 405
    cat > wrangler.jsonc <<'JSON'
{"name":"check","main":"write.mjs","compatibility_date":"2026-12-01",
 "r2_buckets":[{"binding":"STORE","bucket_name":"tinyflare"}]}
JSON
    cat > write.mjs <<'JS'
export default {
  async fetch(request, env) {
    const key = "public/index.html";
    if (request.method === "POST") await env.STORE.put(key, "persisted-edition");
    return new Response(await (await env.STORE.get(key)).text());
  }
};
JS
    flags=$(tinyflare-provision flags)
    test -z "$flags"
    tinyflare-provision apply --origin "http://127.0.0.1:$port"
    request POST "$route" 200 persisted-edition
else
    # No reapply. Both the deployed Worker and the default Worker must read R2.
    request GET "$route" 200 persisted-edition
fi
request GET / 200 persisted-edition
PROBE
}

probe 1
docker restart --timeout 10 "$server" >/dev/null
probe 2
