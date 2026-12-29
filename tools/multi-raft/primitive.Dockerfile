# syntax=docker/dockerfile:1
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

# The CG-17 primitive coverage image: the representative application's voter,
# the compiled CLI and the primitive test executable, built from one committed
# source. Build it from `git archive` of that revision; the runner checks the
# revision label, the embedded source manifest and every executable's digest.
ARG NODE_IMAGE=node:24.13.1-bookworm-slim@sha256:a81a03dd965b4052269a57fac857004022b522a4bf06e7a739e25e18bce45af2
ARG PYTHON_IMAGE=python:3.14.5-slim-bookworm@sha256:a9bee15510a364124aa24692899d269835683b883de42f7ebec8c293cf679ccb
ARG QUALIFICATION_SQL_REPLY_LOSS=0
ARG QUEUE_FEATURE=native
FROM rust:1.100.1-bookworm AS sources
ARG BUILD_JOBS=1
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
# The test executable compiles in tools/multi-raft/release/primitive-inventory.json.
COPY tools ./tools
COPY packages/cellar-sdk ./packages/cellar-sdk
RUN find Cargo.toml Cargo.lock crates vendor examples tools packages/cellar-sdk \
    \( -name .git -o -name .cellar -o -name node_modules -o -name __pycache__ \) -prune -o \
    \( -type f -o -type l \) ! -name '*.pyc' ! -name .DS_Store -print0 | \
    LC_ALL=C sort -z | xargs -0 sha256sum > /primitive-source.sha256

FROM sources AS build
ARG QUEUE_FEATURE
ARG QUALIFICATION_SQL_REPLY_LOSS
SHELL ["/bin/bash", "-o", "pipefail", "-c"]
# A reply-loss build compiles the native voter's outbox append cut in. One
# cargo build links both binaries, so the CLI then carries the unarmed probe.
RUN --mount=type=cache,id=cellar-primitive-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target,sharing=locked \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    export CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never \
      CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 \
      CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_TEST_OPT_LEVEL=1 && \
    case "${QUALIFICATION_SQL_REPLY_LOSS}" in \
      0) features=() ;; \
      1) features=(--features cellar-primitive-coverage/qualification-sql-reply-loss) ;; \
      *) echo 'QUALIFICATION_SQL_REPLY_LOSS must be 0 or 1' >&2; exit 1 ;; \
    esac && \
    case "${QUEUE_FEATURE}" in \
      native) defaults=() ;; \
      native-no-default) defaults=(--no-default-features) ;; \
      mixed) test "${QUALIFICATION_SQL_REPLY_LOSS}" = 1 || exit 1; defaults=(--all-features) ;; \
      *) exit 1 ;; \
    esac && \
    cargo build -j "${BUILD_JOBS}" --locked "${defaults[@]}" -p cellar-main -p cellar-primitive-coverage \
        --bin cellar --bin cellar-primitive-coverage "${features[@]}" && \
    cargo test -j "${BUILD_JOBS}" --locked "${defaults[@]}" -p cellar-main --test native_cell_groups_primitives --test native_node --no-run \
        2>&1 | tee /tmp/build.log && \
    test_executable=$(sed -n 's/^ *Executable tests\/native_cell_groups_primitives.rs (\(.*\))$/\1/p' /tmp/build.log) && \
    node_executable=$(sed -n 's/^ *Executable tests\/native_node.rs (\(.*\))$/\1/p' /tmp/build.log) && \
    test -x "$test_executable" && test -x "$node_executable" && mkdir /out && \
    cp "$node_executable" /out/native_node && \
    cp target/debug/cellar target/debug/cellar-primitive-coverage /out/ && \
    cp "$test_executable" /out/native_cell_groups_primitives && \
    cp /primitive-source.sha256 /out/

RUN cc -std=c11 -Wall -Wextra -Werror -O2 -fPIC -shared \
    tools/multi-raft/primitive_realtime.c -o /cellar-primitive-clock.so -ldl -pthread

FROM ${NODE_IMAGE} AS node-runtime
FROM sources AS guest-qualification
ARG QUALIFICATION_SQL_REPLY_LOSS
RUN case "${QUALIFICATION_SQL_REPLY_LOSS}" in \
      0) : ;; \
      1) printf '%s' ',cellar-primitive-coverage/qualification-sql-reply-loss' ;; \
      *) echo 'QUALIFICATION_SQL_REPLY_LOSS must be 0 or 1' >&2; exit 1 ;; \
    esac > /guest-qualification-features

FROM guest-qualification AS node-build
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
COPY --from=node-runtime /usr/local/bin/node /opt/cellar/primitive-node/bin/node
RUN --mount=type=cache,id=cellar-primitive-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target,sharing=locked \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    export CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 && \
    mkdir /out && \
    python3 -B tools/multi-raft/primitive_node_inventory.py /opt/cellar/primitive-node > /out/node-inventory.json && \
    CELLAR_NODE_INVENTORY=/out/node-inventory.json cargo build -j "${BUILD_JOBS}" --locked \
        -p cellar-javascript --features "node$(cat /guest-qualification-features)" \
        --example cellar-primitive-node-storage && \
    cp target/debug/examples/cellar-primitive-node-storage /out/ && \
    install -m 755 tools/multi-raft/primitive_node_storage_test.sh /out/primitive_node_storage_test && \
    cp /primitive-source.sha256 /out/

FROM node-runtime AS primitive-node
ARG SOURCE_REVISION=unspecified
ARG QUALIFICATION_SQL_REPLY_LOSS
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
LABEL io.cellar.primitive.qualification-sql-reply-loss=${QUALIFICATION_SQL_REPLY_LOSS}
COPY --from=node-build /out/ /usr/local/bin/
COPY --from=build /out/cellar /out/native_cell_groups_primitives /usr/local/bin/
COPY --from=node-build /opt/cellar/primitive-node/bin/node /opt/cellar/primitive-node/bin/node
COPY LICENSE NOTICE /usr/share/doc/cellar/
RUN mkdir -p /opt/cellar/primitive-node/app
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellar-primitive-node-storage"]

FROM node-runtime AS v8-bundle
WORKDIR /src
COPY --from=sources /src/tools/javascript ./tools/javascript
COPY --from=sources /src/examples/primitive-guest-storage ./examples/primitive-guest-storage
COPY --from=sources /src/packages/cellar-sdk ./packages/cellar-sdk
RUN find tools/javascript examples/primitive-guest-storage packages/cellar-sdk \
    \( -type f -o -type l \) -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > /v8-source.sha256 && \
    npm ci --prefix tools/javascript --ignore-scripts --no-audit --no-fund && \
    npm ci --prefix examples/primitive-guest-storage --ignore-scripts --no-audit --no-fund && \
    npm run --prefix examples/primitive-guest-storage build

FROM guest-qualification AS v8-build
COPY --from=v8-bundle /src/examples/primitive-guest-storage/app.bundle.js \
    /src/examples/primitive-guest-storage/app.bundle.js.json /v8-source.sha256 /out/v8-package/
RUN --mount=type=cache,id=cellar-primitive-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target,sharing=locked \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    export CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 && \
    bundle_sha256=$(sha256sum /out/v8-package/app.bundle.js | cut -d ' ' -f 1) && \
    CELLAR_PRIMITIVE_V8_BUNDLE_SHA256="$bundle_sha256" cargo build -j "${BUILD_JOBS}" --locked \
        -p cellar-javascript --features "embed$(cat /guest-qualification-features)" \
        --example cellar-primitive-v8-storage && \
    cp target/debug/examples/cellar-primitive-v8-storage /out/ && \
    install -m 755 tools/multi-raft/primitive_node_storage_test.sh /out/primitive_node_storage_test && \
    cp /primitive-source.sha256 /out/

FROM debian:bookworm-slim AS primitive-v8
ARG SOURCE_REVISION=unspecified
ARG QUALIFICATION_SQL_REPLY_LOSS
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
LABEL io.cellar.primitive.qualification-sql-reply-loss=${QUALIFICATION_SQL_REPLY_LOSS}
COPY --from=v8-build /out/ /usr/local/bin/
COPY --from=build /out/cellar /out/native_cell_groups_primitives /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/cellar/
RUN mkdir -p /opt/cellar/primitive-v8/app
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellar-primitive-v8-storage"]

FROM ${PYTHON_IMAGE} AS python-runtime
# Both stages use this OS layer so every native dependency captured for the
# voter has the same identity at runtime. Keep CPython's /usr/local pristine.
# The pinned CPython includes _tkinter, which the inventory also checks.
RUN apt-get update && apt-get install -y --no-install-recommends build-essential libtk8.6 pkg-config \
    && rm -rf /var/lib/apt/lists/*

FROM python-runtime AS python-build
ARG BUILD_JOBS=1
ENV RUSTUP_HOME=/opt/cellar-build/rustup \
    CARGO_HOME=/opt/cellar-build/cargo \
    PATH=/opt/cellar-build/cargo/bin:$PATH \
    PYO3_PYTHON=/usr/local/bin/python3.14 \
    PYTHONDONTWRITEBYTECODE=1
COPY --from=sources /usr/local/rustup /opt/cellar-build/rustup
COPY --from=sources /usr/local/cargo /opt/cellar-build/cargo
COPY --from=sources /src /src
COPY --from=sources /primitive-source.sha256 /primitive-source.sha256
COPY --from=guest-qualification /guest-qualification-features /guest-qualification-features
WORKDIR /src
RUN --mount=type=cache,id=cellar-primitive-registry,target=/opt/cellar-build/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target,sharing=locked \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    export CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 && \
    mkdir -p /out/python-package && \
    guest_features="embed$(cat /guest-qualification-features)" && \
    cargo build -j "${BUILD_JOBS}" --locked -p cellar-python --features "$guest_features" \
        --example cellar-primitive-python-storage && \
    python3.14 -B tools/python/environment.py capture --python /usr/local/bin/python3.14 \
        --native-host target/debug/examples/cellar-primitive-python-storage \
        --source examples/primitive-guest-storage/app.py --filename app.py \
        --descriptor examples/primitive-guest-storage/python_descriptor.json \
        --target "$(rustc -vV | sed -n 's/^host: //p')" --output /out/python-package/python-inventory.json && \
    CELLAR_PYTHON_INVENTORY=/out/python-package/python-inventory.json \
        cargo build -j "${BUILD_JOBS}" --locked -p cellar-python --features "$guest_features" \
        --example cellar-primitive-python-storage && \
    cp examples/primitive-guest-storage/app.py examples/primitive-guest-storage/python_descriptor.json \
        examples/primitive-guest-storage/schema.sql /out/python-package/ && \
    cp target/debug/examples/cellar-primitive-python-storage /out/ && \
    install -m 755 tools/multi-raft/primitive_node_storage_test.sh /out/primitive_node_storage_test && \
    cp /primitive-source.sha256 /out/

FROM python-runtime AS primitive-python
ARG SOURCE_REVISION=unspecified
ARG QUALIFICATION_SQL_REPLY_LOSS
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
LABEL io.cellar.primitive.qualification-sql-reply-loss=${QUALIFICATION_SQL_REPLY_LOSS}
COPY --from=python-build /out/ /opt/cellar/primitive-python/bin/
COPY --from=build /out/cellar /out/native_cell_groups_primitives /opt/cellar/primitive-python/bin/
COPY LICENSE NOTICE /usr/share/doc/cellar/
RUN mkdir -p /opt/cellar/primitive-python/app
WORKDIR /data
ENTRYPOINT ["/opt/cellar/primitive-python/bin/cellar-primitive-python-storage"]

# Ordinary Fleet/Bucket compatibility uses the same node fixture on each
# backend. Only the SDK request handler and its runtime change.
FROM build AS cell-queue-adapters
COPY --from=python-runtime /usr/local/ /usr/local/
RUN --mount=type=cache,id=cellar-primitive-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target,sharing=locked \
    ldconfig && \
    export PYO3_PYTHON=/usr/local/bin/python3.14 CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never \
      CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 && \
    cargo build -j "${BUILD_JOBS}" --locked -p cellar-javascript -p cellar-python \
      --features cellar-javascript/node,cellar-python/embed \
      --example cellar-primitive-node-cell-queue --example cellar-primitive-python-cell-queue && \
    cp target/debug/examples/cellar-primitive-{node,python}-cell-queue /out/

FROM node-runtime AS cell-queue-javascript
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
LABEL io.cellar.primitive.qualification-sql-reply-loss=0
LABEL io.cellar.primitive.queue-feature=javascript
COPY --from=build /out/cellar /out/native_cell_groups_primitives /out/primitive-source.sha256 /usr/local/bin/
COPY --from=cell-queue-adapters /out/cellar-primitive-node-cell-queue /usr/local/bin/native_node
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/native_node"]

FROM python-runtime AS cell-queue-python
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
LABEL io.cellar.primitive.qualification-sql-reply-loss=0
LABEL io.cellar.primitive.queue-feature=python
COPY --from=build /out/cellar /out/native_cell_groups_primitives /out/primitive-source.sha256 /usr/local/bin/
COPY --from=cell-queue-adapters /out/cellar-primitive-python-cell-queue /usr/local/bin/native_node
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/native_node"]

FROM sources AS port-build
RUN --mount=type=cache,id=cellar-primitive-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target,sharing=locked \
    find Cargo.toml Cargo.lock crates examples tools vendor -type f -exec touch {} + && \
    export CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 && \
    cargo build -j "${BUILD_JOBS}" --locked -p cellar-primitive-coverage --features port-controller \
        --bin cellar-primitive-coverage --bin cellar-primitive-port-controller && \
    mkdir /out && cp target/debug/cellar-primitive-coverage target/debug/cellar-primitive-port-controller \
        /primitive-source.sha256 /out/

FROM debian:bookworm-slim AS native-runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY LICENSE NOTICE /usr/share/doc/cellar/
WORKDIR /data

FROM native-runtime AS primitive-port-voter
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
COPY --from=port-build /out/cellar-primitive-coverage /out/primitive-source.sha256 /usr/local/bin/
ENTRYPOINT ["/usr/local/bin/cellar-primitive-coverage"]

FROM native-runtime AS primitive-port-controller
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
COPY --from=port-build /out/cellar-primitive-port-controller /usr/local/bin/
COPY --from=port-build /out/primitive-source.sha256 /usr/local/bin/port-controller-source.sha256
ENTRYPOINT ["/usr/local/bin/cellar-primitive-port-controller"]

FROM sources AS port-egress-build
RUN --mount=type=cache,id=cellar-primitive-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target,sharing=locked \
    find Cargo.toml Cargo.lock crates vendor -type f -exec touch {} + && \
    export CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 && \
    cargo build -j "${BUILD_JOBS}" --locked -p cellar-egress --features helper --bin cellar-egress && \
    install -Dm755 target/debug/cellar-egress /out/cellar-egress

FROM native-runtime AS primitive-port-egress
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
RUN apt-get update && apt-get install -y --no-install-recommends nftables && rm -rf /var/lib/apt/lists/*
COPY --from=port-egress-build /out/cellar-egress /opt/cellar-egress/bin/cellar-egress

FROM native-runtime AS primitive-port-curl
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*

FROM native-runtime
ARG QUEUE_FEATURE
LABEL io.cellar.primitive.queue-feature=${QUEUE_FEATURE}
ARG SOURCE_REVISION=unspecified
ARG QUALIFICATION_SQL_REPLY_LOSS
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
LABEL io.cellar.primitive.qualification-sql-reply-loss=${QUALIFICATION_SQL_REPLY_LOSS}
COPY --from=build /out/ /usr/local/bin/
COPY --from=build /cellar-primitive-clock.so /usr/local/lib/
ENTRYPOINT ["/usr/local/bin/cellar-primitive-coverage"]
