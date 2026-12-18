FROM rust:1.95-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /build
COPY install-workerd.sh .
RUN sh install-workerd.sh
COPY Cargo.toml Cargo.lock ./
RUN mkdir src && touch src/main.rs && cargo fetch --locked
COPY *.mjs dashboard.html ./
COPY src src
COPY tests tests
COPY docs/rest-inventory.csv docs/
RUN --network=none --mount=type=cache,target=/build/target,sharing=locked \
    find src tests -type f -exec touch {} + && touch *.mjs dashboard.html && \
    cargo test --offline --locked --release -- --test-threads=2 && \
    cargo build --offline --release --locked --bins && \
    cp target/release/tinyflare target/release/tinyflare-provision /build/

FROM debian:bookworm-slim
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /build/.bin/workerd /usr/local/bin/workerd
COPY --from=build /build/tinyflare /build/tinyflare-provision /usr/local/bin/
WORKDIR /data
RUN chown 65534:65534 /data
ENV WORKERD_BIN=/usr/local/bin/workerd
USER 65534:65534
ENTRYPOINT ["tinyflare"]
