# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends poppler-utils \
    && rm -rf /var/lib/apt/lists/*
USER nobody:nogroup
ENTRYPOINT ["/bin/sh", "-ec", "test \"$(id -u)\" = 65534 && test \"$(id -g)\" = 65534 || exit 77; exec /usr/bin/pdftotext -enc UTF-8 -nopgbrk \"$@\"", "pdf-worker"]
CMD ["/tmp/document.pdf", "-"]
