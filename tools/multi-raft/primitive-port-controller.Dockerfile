# syntax=docker/dockerfile:1
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

FROM rust:1.98.1-bookworm AS build
ARG BUILD_JOBS=1
ARG SOURCE_REVISION
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
COPY packages/cellule-sdk ./packages/cellule-sdk
RUN test "${#SOURCE_REVISION}" -eq 40 && case "$SOURCE_REVISION" in *[!0-9a-f]*) exit 1;; esac
RUN --mount=type=cache,id=cellule-port-controller-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellule-port-controller-target,target=/src/target \
    find Cargo.toml Cargo.lock crates vendor examples tools packages/cellule-sdk -type f -exec touch {} + && \
    CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 cargo build --locked -j "$BUILD_JOBS" \
        -p cellule-primitive-coverage --features port-controller --bin cellule-primitive-port-controller && \
    install -Dm755 target/debug/cellule-primitive-port-controller /out/cellule-primitive-port-controller
RUN find Cargo.toml Cargo.lock crates vendor examples tools packages/cellule-sdk \
      \( -name .git -o -name .cellule -o -name node_modules -o -name __pycache__ \) -prune -o \
      \( -type f -o -type l \) ! -name '*.pyc' ! -name .DS_Store -print0 | \
    LC_ALL=C sort -z | xargs -0 sha256sum > /out/port-controller-source.sha256

FROM debian:bookworm-slim
ARG SOURCE_REVISION
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
COPY --from=build /out/ /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/cellule/
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellule-primitive-port-controller"]
