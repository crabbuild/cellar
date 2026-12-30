# syntax=docker/dockerfile:1
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

FROM rust:1.98.1-bookworm AS build
ARG TARGET_CACHE_ID=cellule-embedded-perf-target
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools/perf ./tools/perf
COPY tools/xtask ./tools/xtask
# Archived source can predate cached artifacts; force Cargo to check this snapshot.
RUN --mount=type=cache,id=cellule-perf-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=${TARGET_CACHE_ID},target=/src/target \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    cargo build --release --locked -p cellule --bin cellule-perf-cells --bin cellule-perf-load --bin cellule-perf-fault-cells && \
    mkdir /out && cp target/release/cellule-perf-cells target/release/cellule-perf-load target/release/cellule-perf-fault-cells /out/
FROM debian:bookworm-slim
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/cellule/
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellule-perf-cells"]
