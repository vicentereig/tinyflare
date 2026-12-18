FROM rust:1.95-slim-bookworm AS compile
WORKDIR /probe
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates
RUN rustup target add wasm32-unknown-unknown
RUN case "$(uname -m)" in \
    aarch64) hash=99ffc93ce80081b91632e2b539b782821a8f3439ab0fddc645287462b2f55d3d ;; \
    x86_64) hash=9687f3bb551b9f66f37ed32a40d7913a00f7962db653054e56857bc306c3227f ;; \
    *) exit 1 ;; esac && \
    curl -fsSL "https://github.com/wasm-bindgen/wasm-bindgen/releases/download/0.2.130/wasm-bindgen-0.2.130-$(uname -m)-unknown-linux-musl.tar.gz" -o bindgen.tar.gz && \
    echo "$hash  bindgen.tar.gz" | sha256sum -c - && tar xf bindgen.tar.gz --strip-components=1
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --locked --release --target wasm32-unknown-unknown && \
    ./wasm-bindgen --target web --no-typescript --out-dir /out target/wasm32-unknown-unknown/release/tinyflare_probe.wasm
FROM scratch
COPY --from=compile /out /
COPY entry.mjs /entry.mjs
