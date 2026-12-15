# syntax=docker/dockerfile:1
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

# Use the same interpreters as the primitive lab.
FROM node:24.13.1-bookworm-slim@sha256:a81a03dd965b4052269a57fac857004022b522a4bf06e7a739e25e18bce45af2 AS node
FROM python:3.14.5-slim-bookworm@sha256:a9bee15510a364124aa24692899d269835683b883de42f7ebec8c293cf679ccb AS python
FROM rust:1.98.1-bookworm AS build
ARG BUILD_JOBS=3
COPY --from=python /usr/local/ /usr/local/
RUN ldconfig
ENV PYO3_PYTHON=/usr/local/bin/python3.14
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY vendor ./vendor
COPY examples ./examples
COPY tools ./tools
COPY packages/cellar-sdk ./packages/cellar-sdk
COPY docs/design/multi-raft/cell-groups/primitive-inventory.json ./docs/design/multi-raft/cell-groups/
RUN --mount=type=cache,id=facet-registry,target=/usr/local/cargo/registry \
    --mount=type=cache,id=facet-target,target=/src/target \
    find crates vendor examples tools packages -type f -exec touch {} + && \
    cargo test -j "${BUILD_JOBS}" --locked -p cellar-rpc-qualification --features full \
      --test mixed_facets --no-run --message-format=json-render-diagnostics >/build.jsonl && \
    python3 -c 'import json, shutil; exe, = [r["executable"] for r in map(json.loads,open("/build.jsonl")) if r["reason"]=="compiler-artifact" and r["target"]["name"]=="mixed_facets" and r.get("executable")]; shutil.copy(exe, "/mixed_facets")'

FROM python
COPY --from=node /usr/local/bin/node /usr/local/bin/node
COPY --from=node /usr/lib/*/libstdc++.so.6* /usr/local/lib/
COPY --from=build /mixed_facets /usr/local/bin/mixed_facets
RUN ldconfig && node --version && mixed_facets --list
WORKDIR /data
ENTRYPOINT ["/usr/local/bin/mixed_facets"]
