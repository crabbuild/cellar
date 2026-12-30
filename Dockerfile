# syntax=docker/dockerfile:1.7
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.


ARG RUST_VERSION=1.98.1
ARG CELLULE_COMMIT=unknown

FROM rust:${RUST_VERSION}-bookworm AS build
ARG TARGETARCH
# `release` for shipped artifacts; a fast-loop caller passes `lab` to skip
# the fat-LTO relink and keep incremental state in the target cache.
ARG CELLULE_PROFILE=release
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
RUN --mount=type=cache,id=cellule-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cellule-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=cellule-target-${TARGETARCH},target=/src/target,sharing=locked \
    mkdir -p /out && \
    cargo build -p cellule --bin cellule --profile "${CELLULE_PROFILE}" --locked && \
    install -m 755 "target/${CELLULE_PROFILE}/cellule" /out/cellule

# Run the full containerized checks explicitly with --target test.
FROM build AS test
ARG TARGETARCH
RUN rustup component add clippy
# The ltx fault-injection oracle diffs databases with the sqlite3 CLI.
RUN apt-get update && \
    apt-get install -y --no-install-recommends sqlite3 && \
    rm -rf /var/lib/apt/lists/*
RUN --mount=type=cache,id=cellule-cargo-registry,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,id=cellule-cargo-git,target=/usr/local/cargo/git,sharing=locked \
    --mount=type=cache,id=cellule-target-${TARGETARCH},target=/src/target,sharing=locked \
    cargo test --profile "${CELLULE_PROFILE}" --locked && \
    cargo clippy --profile "${CELLULE_PROFILE}" --all-targets --locked -- -D warnings

FROM debian:bookworm-slim
RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates && \
    rm -rf /var/lib/apt/lists/*
ARG CELLULE_COMMIT
ARG CELLULE_VERSION=unknown
LABEL org.opencontainers.image.title="cellule" \
      org.opencontainers.image.revision="${CELLULE_COMMIT}" \
      org.opencontainers.image.version="${CELLULE_VERSION}"
COPY LICENSE NOTICE /usr/share/doc/cellule/
COPY --from=build /out/cellule /usr/local/bin/cellule
ENTRYPOINT ["/usr/local/bin/cellule"]
