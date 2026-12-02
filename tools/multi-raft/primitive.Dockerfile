# syntax=docker/dockerfile:1
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

# The CG-17 primitive coverage image: the representative application's voter,
# the compiled CLI and the primitive test executable, built from one committed
# source. Build it from `git archive` of that revision; the runner checks the
# revision label, the embedded source manifest and every executable's digest.
FROM rust:1.98.1-bookworm AS build
ARG BUILD_JOBS=1
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
# The test executable compiles the reviewed inventory in.
COPY docs/design/multi-raft/cell-groups/primitive-inventory.json ./docs/design/multi-raft/cell-groups/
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
    cp "$test_executable" /out/native_cell_groups_primitives
# Coverage binds the public guest SDK sources even when a native run uses
# only the Rust driver. Python's facade is already under crates/.
COPY packages/cellar-sdk ./packages/cellar-sdk
RUN find Cargo.toml Cargo.lock crates vendor examples tools packages/cellar-sdk \
    \( -name .git -o -name .cellar -o -name node_modules -o -name __pycache__ \) -prune -o \
    \( -type f -o -type l \) ! -name '*.pyc' ! -name .DS_Store -print0 | \
    LC_ALL=C sort -z | xargs -0 sha256sum > /out/primitive-source.sha256

FROM debian:bookworm-slim
ARG SOURCE_REVISION=unspecified
LABEL org.opencontainers.image.revision=${SOURCE_REVISION}
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY LICENSE NOTICE /usr/share/doc/cellar/
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/cellar-primitive-coverage"]
