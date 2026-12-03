# syntax=docker/dockerfile:1
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

# The CG-17 primitive coverage image: the representative application's voter,
# the compiled CLI and the primitive test executable, built from one committed
# source. Build it from `git archive` of that revision; the runner checks the
# revision label, the embedded source manifest and every executable's digest.
ARG NODE_IMAGE=node:24.13.1-bookworm-slim@sha256:a81a03dd965b4052269a57fac857004022b522a4bf06e7a739e25e18bce45af2
FROM rust:1.98.1-bookworm AS sources
ARG BUILD_JOBS=1
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
# The test executable compiles the reviewed inventory in.
COPY docs/design/multi-raft/cell-groups/primitive-inventory.json ./docs/design/multi-raft/cell-groups/
COPY packages/cellar-sdk ./packages/cellar-sdk
RUN find Cargo.toml Cargo.lock crates vendor examples tools packages/cellar-sdk \
    \( -name .git -o -name .cellar -o -name node_modules -o -name __pycache__ \) -prune -o \
    \( -type f -o -type l \) ! -name '*.pyc' ! -name .DS_Store -print0 | \
    LC_ALL=C sort -z | xargs -0 sha256sum > /primitive-source.sha256

FROM sources AS build
RUN --mount=type=cache,id=cellar-primitive-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target \
    find Cargo.toml Cargo.lock crates docs examples tools vendor -type f -exec touch {} + && \
    export CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never \
      CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 \
      CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_TEST_OPT_LEVEL=1 && \
    (cargo build -j "${BUILD_JOBS}" --locked -p cellar-main -p cellar-primitive-coverage \
        --bin cellar --bin cellar-primitive-coverage >/tmp/build.log 2>&1 && \
      cargo test -j "${BUILD_JOBS}" --locked -p cellar-main --test native_cell_groups_primitives --no-run \
        >>/tmp/build.log 2>&1 \
      || (cat /tmp/build.log && exit 1)) && \
    test_executable=$(sed -n 's/^ *Executable tests\/native_cell_groups_primitives.rs (\(.*\))$/\1/p' /tmp/build.log) && \
    test -x "$test_executable" && mkdir /out && \
    cp target/debug/cellar target/debug/cellar-primitive-coverage /out/ && \
    cp "$test_executable" /out/native_cell_groups_primitives && \
    cp /primitive-source.sha256 /out/

RUN cc -std=c11 -Wall -Wextra -Werror -O2 -fPIC -shared \
    tools/multi-raft/primitive_realtime.c -o /cellar-primitive-clock.so -ldl -pthread

FROM ${NODE_IMAGE} AS node-runtime
FROM sources AS node-build
RUN apt-get update && apt-get install -y --no-install-recommends python3 && rm -rf /var/lib/apt/lists/*
COPY --from=node-runtime /usr/local/bin/node /opt/cellar/primitive-node/bin/node
RUN --mount=type=cache,id=cellar-primitive-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=cellar-primitive-target,target=/src/target \
    find Cargo.toml Cargo.lock crates docs examples tools vendor -type f -exec touch {} + && \
    export CARGO_INCREMENTAL=0 CARGO_TERM_COLOR=never CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_OPT_LEVEL=1 && \
    mkdir /out && \
    python3 -B tools/multi-raft/primitive_node_inventory.py /opt/cellar/primitive-node > /out/node-inventory.json && \
    cargo build -j "${BUILD_JOBS}" --locked -p cellar-main --bin cellar && \
    CELLAR_NODE_INVENTORY=/out/node-inventory.json cargo build -j "${BUILD_JOBS}" --locked \
        -p cellar-javascript --features node --example cellar-primitive-node-storage && \
    cp target/debug/cellar target/debug/examples/cellar-primitive-node-storage /out/ && \
    install -m 755 tools/multi-raft/primitive_node_storage_test.sh /out/primitive_node_storage_test && \
    cp /primitive-source.sha256 /out/

FROM node-runtime AS primitive-node
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
COPY --from=node-build /out/ /usr/local/bin/
COPY --from=node-build /opt/cellar/primitive-node/bin/node /opt/cellar/primitive-node/bin/node
COPY LICENSE NOTICE /usr/share/doc/cellar/
RUN mkdir -p /opt/cellar/primitive-node/app
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellar-primitive-node-storage"]

FROM debian:bookworm-slim
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY --from=build /cellar-primitive-clock.so /usr/local/lib/
COPY LICENSE NOTICE /usr/share/doc/cellar/
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellar-primitive-coverage"]
