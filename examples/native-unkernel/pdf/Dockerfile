# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

FROM debian:bookworm-slim
RUN apt-get update \
    && apt-get install -y --no-install-recommends poppler-utils \
    && rm -rf /var/lib/apt/lists/*
ENTRYPOINT ["/usr/bin/pdftotext", "-enc", "UTF-8", "-nopgbrk"]
CMD ["/tmp/document.pdf", "-"]
