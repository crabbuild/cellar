# syntax=docker/dockerfile:1
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

FROM ghcr.io/astral-sh/uv:0.11.19 AS uv
FROM rust:1.98.1-bookworm AS build
ARG TARGET_CACHE_ID=cellule-python-fleet-target
ARG PYTHON_RUNTIME=3.14.5
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/cellule-python PYTHONDONTWRITEBYTECODE=1 CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
RUN uv python install "$PYTHON_RUNTIME" --install-dir /opt/cellule-python --no-bin
RUN uv python find --managed-python "$PYTHON_RUNTIME" > /python-executable
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
# Archived source timestamps must not reuse another revision's executables.
RUN --mount=type=cache,id=cellule-python-fleet-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=${TARGET_CACHE_ID},target=/src/target \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    cargo build --release --locked -p cellule --bin cellule-perf-cells --bin cellule-perf-load && \
    mkdir /out && cp target/release/cellule-perf-cells target/release/cellule-perf-load /out/ && \
    PYO3_PYTHON="$(uv python find --managed-python "$PYTHON_RUNTIME")" \
    cargo build --release --locked -p cellule-python --example python-fleet --features embed && \
    cp target/release/examples/python-fleet /out/
FROM debian:bookworm-slim
ARG SOURCE_REVISION=unspecified
ARG PYTHON_RUNTIME=3.14.5
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
LABEL cellule.python.runtime=${PYTHON_RUNTIME}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /opt/cellule-python /opt/cellule-python
COPY --from=build /python-executable /usr/local/share/cellule/python-executable
# PyO3 links libpython by soname. Its managed prefix is not a default loader
# directory, so provisioning the files alone is insufficient for the host.
RUN find /opt/cellule-python -name 'libpython3.14*.so.1.0' -printf '%h\n' | sort -u > /etc/ld.so.conf.d/cellule-python.conf
RUN test -s /etc/ld.so.conf.d/cellule-python.conf && ldconfig && \
    "$(cat /usr/local/share/cellule/python-executable)" -I -S -B -c 'import ssl, sqlite3, sys; assert sys.version_info[:2] == (3, 14)'
COPY --from=build /out/ /usr/local/bin/
RUN ldd /usr/local/bin/python-fleet > /tmp/cellule-linkage && \
    cat /tmp/cellule-linkage && ! grep -q 'not found' /tmp/cellule-linkage && rm /tmp/cellule-linkage
COPY LICENSE NOTICE /usr/share/doc/cellule/
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/python-fleet"]
