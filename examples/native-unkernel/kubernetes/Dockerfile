# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
# Use an isolated build context with just the Linux executable and pinned kernel.
FROM debian:trixie-slim
COPY --chmod=0555 unkernel-sandbox /usr/local/bin/unkernel-sandbox
COPY --chmod=0444 unkernel.wasm /opt/unkernel.wasm
ENV CELLULE_SANDBOX_KERNEL=/opt/unkernel.wasm CELLULE_SANDBOX_PORT=8787
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/unkernel-sandbox", "/data/cells"]
