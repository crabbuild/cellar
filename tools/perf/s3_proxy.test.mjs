// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import assert from "node:assert/strict";
import { once } from "node:events";
import { createServer, request } from "node:http";
import test from "node:test";
import { proxy, summarize } from "./s3_proxy.mjs";

async function fixture(t, handler, delay = 0) {
  const store = createServer(handler).listen(0, "127.0.0.1");
  await once(store, "listening");
  t.after(() => {
    store.close();
    store.closeAllConnections();
  });
  return proxy(store.address().port, delay);
}

test("signed requests, retries, pagination, range and HEAD count actual bodies", async (t) => {
  const seen = [];
  const relay = await fixture(
    t,
    async (req, res) => {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      seen.push([
        req.method,
        req.url,
        req.headers.host,
        req.headers.authorization,
        req.headers.range,
        Buffer.concat(chunks).toString(),
      ]);
      if (req.method === "HEAD")
        res.writeHead(200, { "Content-Length": 500 }).end();
      else if (req.method === "PUT")
        res.writeHead(seen.length === 1 ? 503 : 200).end();
      else if (req.headers.range) res.writeHead(206).end("xy");
      else res.writeHead(200).end("page");
    },
    10,
  );
  const key = "/bench/tenant/cells/private%3A1/own.json";
  const list = "/bench?list-type=2&prefix=tenant%2Fcells%2Fprivate%2Fltx%2F";
  const send = (path, opts) =>
    fetch(relay.endpoint + path, opts).then(async (r) => {
      await r.arrayBuffer();
      return r.status;
    });
  const put = {
    method: "PUT",
    headers: { Authorization: "private" },
    body: "雪",
  };
  assert.equal(await send(key, put), 503);
  assert.equal(await send(key, put), 200);
  await send(key, { method: "HEAD" });
  await send(list);
  await send(list + "&continuation-token=private%2B%3D");
  assert.equal(await send(key, { headers: { Range: "bytes=1-2" } }), 206);
  const rows = await relay.close();
  assert.equal(seen.length, 6);
  assert.deepEqual(seen[0], [
    "PUT",
    key,
    new URL(relay.endpoint).host,
    "private",
    undefined,
    "雪",
  ]);
  assert.equal(seen[4][1], list + "&continuation-token=private%2B%3D");
  assert.equal(seen[5][4], "bytes=1-2");
  assert(!JSON.stringify(rows).includes("private"));
  const report = summarize(rows, [5, 27]);
  assert.equal(report.by_method_operation_family["GET/LIST/ltx"].attempts, 2);
  assert.equal(
    report.by_method_operation_family["PUT/PUT/ownership"].status[503],
    1,
  );
  assert.deepEqual(report.per_ack, {
    attempts: 3,
    upload_bytes: 3,
    download_bytes: 5,
  });
  assert.equal(report.write_p99_ms, 27);
  assert(report.request_p99_ms >= 9);
});

test("no mutation retry on lost reply and no invented recovery denominator", async (t) => {
  let attempts = 0;
  const relay = await fixture(t, (req, res) => {
    attempts++;
    req.resume();
    req.on("end", () => res.destroy());
  });
  const response = await new Promise((resolve, reject) => {
    const req = request(
      relay.endpoint + "/bench/cells/id/ltx/e1/x",
      { method: "PUT" },
      resolve,
    );
    req.on("error", reject);
    req.write("abc");
    req.end("123");
  });
  response.resume();
  assert.equal(response.statusCode, 502);
  const report = summarize(await relay.close(), []);
  assert.equal(attempts, 1);
  assert.equal(report.status.transport, 1);
  assert.equal(report.upload_bytes, 6);
  assert.equal(report.write_p99_ms, null);
  assert.equal(report.per_ack, null);
});

test("p99 uses nearest rank", () => {
  const values = Array.from({ length: 100 }, (_, i) => 100 - i);
  assert.equal(summarize([], values).write_p99_ms, 99);
});
