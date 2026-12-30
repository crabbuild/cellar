# syntax=docker/dockerfile:1
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

ARG RUST_IMAGE=rust:1.98.1-bookworm
ARG NODE_IMAGE=node:24-bookworm-slim
ARG RUNTIME_IMAGE=debian:bookworm-slim
# `prebuilt-browser` copies an existing packages/console/dist instead of running npm.
ARG CONSOLE_STAGE=browser
# `vendored` builds offline from `cargo vendor` output supplied as the `vendor`
# build context.
ARG CARGO_SOURCE=registry

FROM scratch AS vendor

FROM ${RUST_IMAGE} AS rust-registry

FROM ${RUST_IMAGE} AS rust-vendored
COPY --from=vendor . /cargo-vendor
RUN printf '%s\n' '[source.crates-io]' 'replace-with = "vendored-sources"' \
      '[source.vendored-sources]' 'directory = "/cargo-vendor"' '[net]' 'offline = true' \
      > /usr/local/cargo/config.toml

FROM rust-${CARGO_SOURCE} AS build
ARG TARGET_CACHE_ID
ARG BUILD_JOBS=2
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
# Archived source can predate cached artifacts; force Cargo to check this snapshot.
RUN --mount=type=cache,id=cellule-console-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=${TARGET_CACHE_ID},target=/src/target \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    cargo build --release --locked --jobs ${BUILD_JOBS} -p fleetcare --bin fleetcare-daemon --bin fleetcare-load --bin fleetcare-publish --bin fleetcare-raft -p cellule-admin --bin cellule-dashboard -p cellule --bin cellule && \
    mkdir /out && cp target/release/fleetcare-* target/release/cellule-dashboard target/release/cellule /out/ && \
    rm -f /out/*.d

FROM ${NODE_IMAGE} AS browser
WORKDIR /app
COPY packages/console/package.json ./
RUN npm install --no-audit --no-fund
COPY packages/console ./
RUN npm run build

FROM scratch AS prebuilt-browser
COPY packages/console/dist/ /app/dist/

FROM ${CONSOLE_STAGE} AS console

FROM ${RUNTIME_IMAGE}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates python3 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY --from=console /app/dist/ /opt/cellule/console/
COPY tools/perf/fleetcare-simulator.py /usr/local/bin/
# Development-only Raft transport certificates for the quorum lab.
COPY crates/cellule/transport/tcp/fixtures/ /opt/cellule/tls/
COPY LICENSE NOTICE /usr/share/doc/cellule/
WORKDIR /data
STOPSIGNAL SIGINT
ENTRYPOINT ["fleetcare-daemon"]
