// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Local path-style S3 only. Retain dimensions, never URLs, bodies or headers.
import { once } from "node:events";
import { createServer, request } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";

const loopback = "127.0.0.1";
const hop = new Set([
  "connection",
  "keep-alive",
  "proxy-connection",
  "transfer-encoding",
  "trailer",
  "upgrade",
  "te",
  "expect",
]);

function forward(headers) {
  const excluded = new Set(headers.connection?.toLowerCase().split(/\s*,\s*/));
  return Object.fromEntries(
    Object.entries(headers).filter(
      ([key]) => !hop.has(key) && !excluded.has(key),
    ),
  );
}

function family(key) {
  if (/(^|\/)cells\/[^/]+\/own\.json$/.test(key)) return "ownership";
  if (/(^|\/)cells\/[^/]+\/ltx(\/|$)/.test(key)) return "ltx";
  if (/(^|\/)cells(\/|$)/.test(key)) return "cells";
  if (/(^|\/)log(\/|$)/.test(key)) return "log";
  if (/(^|\/)raft\/[^/]+\/nodes\//.test(key)) return "directory";
  if (/(^|\/)nodes\//.test(key)) return "nodes";
  if (/(^|\/)namespaces\//.test(key)) return "catalog";
  if (key.includes("/cell-payloads-")) return "payload";
  if (key.includes("/cell-group-archives/")) {
    if (key.includes("/chunks/")) return "checkpoint";
    if (key.includes("/entries/")) return "tail";
    return "registry";
  }
  return "other";
}

function dimensions(method, target) {
  const [path, query] = target.split("?", 2);
  const params = new URLSearchParams(query);
  const list =
    method === "GET" && (params.has("list-type") || params.has("prefix"));
  let group = "other";
  try {
    const key = list
      ? params.get("prefix") || ""
      : decodeURIComponent(path.split("/").slice(2).join("/"));
    group = family(key);
  } catch {
    // An unparseable key still goes to the store exactly as received.
  }
  return { method, operation: list ? "LIST" : method, family: group };
}

// Count each admitted HTTP attempt once, including early disconnects. The
// upstream sees the original signed Host and request target, without retries.
export async function proxy(port, delayMs) {
  const rows = [];
  const server = createServer(async (req, res) => {
    const start = performance.now();
    const row = { ...dimensions(req.method, req.url), sent: 0, received: 0 };
    let upstream;
    let reply;
    res.once("close", () => {
      if (!res.writableFinished) {
        upstream?.destroy();
        reply?.destroy();
      }
      row.status =
        res.writableFinished && reply?.complete
          ? reply.statusCode
          : "transport";
      row.ms = performance.now() - start;
      rows.push(row);
    });
    const fail = () => {
      if (res.headersSent) res.destroy();
      else if (!res.destroyed) res.writeHead(502).end();
    };
    req.on("error", fail);
    if (delayMs) await sleep(delayMs);
    if (res.destroyed) return;
    upstream = request(
      {
        hostname: loopback,
        port,
        path: req.url,
        method: req.method,
        headers: forward(req.headers),
      },
      (response) => {
        reply = response;
        res.writeHead(response.statusCode, forward(response.headers));
        response.on("data", (chunk) => (row.received += chunk.length));
        response.on("error", fail);
        response.pipe(res);
      },
    );
    upstream.setTimeout(30000, () =>
      upstream.destroy(new Error("store timeout")),
    );
    upstream.on("error", fail);
    req.on("data", (chunk) => (row.sent += chunk.length));
    req.pipe(upstream);
  });
  server.listen(0, loopback);
  await once(server, "listening");
  return {
    endpoint: "http://" + loopback + ":" + server.address().port,
    async close() {
      const closed = once(server, "close");
      server.close();
      server.closeAllConnections();
      await closed;
      await new Promise((resolve) => setImmediate(resolve));
      return rows;
    },
  };
}

function percentile(values) {
  if (!values.length) return null;
  return values.toSorted((a, b) => a - b)[Math.ceil(0.99 * values.length) - 1];
}

function totals(rows) {
  const status = {};
  let sent = 0,
    received = 0;
  for (const row of rows) {
    status[row.status] = (status[row.status] ?? 0) + 1;
    sent += row.sent;
    received += row.received;
  }
  return {
    attempts: rows.length,
    status,
    upload_bytes: sent,
    download_bytes: received,
    request_p99_ms: percentile(rows.map((r) => r.ms)),
  };
}

export function summarize(rows, writes) {
  const total = totals(rows);
  const groups = Map.groupBy(rows, (row) =>
    [row.method, row.operation, row.family].join("/"),
  );
  return {
    ...total,
    acknowledged_writes: writes.length,
    write_p99_ms: percentile(writes),
    per_ack: writes.length
      ? {
          attempts: rows.length / writes.length,
          upload_bytes: total.upload_bytes / writes.length,
          download_bytes: total.download_bytes / writes.length,
        }
      : null,
    by_method_operation_family: Object.fromEntries(
      [...groups].map(([key, list]) => [key, totals(list)]),
    ),
  };
}
