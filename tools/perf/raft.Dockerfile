# syntax=docker/dockerfile:1
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

FROM rust:1.98.1-bookworm AS build
ARG BUILD_JOBS=2
ARG TARGET_CACHE_ID=cellule-ios-7da4ddb5-raft-target
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
# Archived source can predate cached artifacts; force Cargo to check this snapshot.
RUN --mount=type=cache,id=cellule-perf-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=${TARGET_CACHE_ID},target=/src/target \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    cargo build -j ${BUILD_JOBS} --profile lab --locked -p cellule --bin cellule-perf-raft --bin cellule-perf-baseline && \
    mkdir /out && cp target/lab/cellule-perf-raft target/lab/cellule-perf-baseline /out/ && \
    rustc -Vv > /out/raft-rustc.txt && \
    printf '%s\n' 'cargo build --profile lab --locked -p cellule --bin cellule-perf-raft --bin cellule-perf-baseline (default features)' > /out/raft-build-command.txt
# Include embedded SQL, protobuf, C, assets and build recipes as well as Rust.
# Match source_manifest() and the context's node_modules/.cellule exclusions.
RUN find Cargo.toml Cargo.lock crates vendor examples tools \
    \( -name .git -o -name .cellule -o -name node_modules -o -name __pycache__ \) -prune -o \
    \( -type f -o -type l \) ! -name '*.pyc' ! -name .DS_Store -print0 | \
    LC_ALL=C sort -z | xargs -0 sha256sum > /out/raft-source.sha256
FROM debian:bookworm-slim
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/cellule/
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellule-perf-raft"]
