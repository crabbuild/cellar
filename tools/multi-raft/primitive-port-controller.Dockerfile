# syntax=docker/dockerfile:1
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

FROM rust:1.100.1-bookworm AS build
ARG BUILD_JOBS=1
ARG SOURCE_REVISION
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
COPY packages/cellar-sdk ./packages/cellar-sdk
RUN test "${#SOURCE_REVISION}" -eq 40 && case "$SOURCE_REVISION" in *[!0-9a-f]*) exit 1;; esac
RUN --mount=type=cache,id=cellar-port-controller-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-port-controller-target,target=/src/target \
    find Cargo.toml Cargo.lock crates vendor examples tools packages/cellar-sdk -type f -exec touch {} + && \
    CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 cargo build --locked -j "$BUILD_JOBS" \
        -p cellar-primitive-coverage --features port-controller --bin cellar-primitive-port-controller && \
    install -Dm755 target/debug/cellar-primitive-port-controller /out/cellar-primitive-port-controller
RUN find Cargo.toml Cargo.lock crates vendor examples tools packages/cellar-sdk \
      \( -name .git -o -name .cellar -o -name node_modules -o -name __pycache__ \) -prune -o \
      \( -type f -o -type l \) ! -name '*.pyc' ! -name .DS_Store -print0 | \
    LC_ALL=C sort -z | xargs -0 sha256sum > /out/port-controller-source.sha256

FROM debian:bookworm-slim
ARG SOURCE_REVISION
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
COPY --from=build /out/ /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/cellar/
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellar-primitive-port-controller"]
