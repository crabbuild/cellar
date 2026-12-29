// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

const pathFor = (url) => url.replace(/^https?:\/\/[^/]+/, "");
const requestFor = (path, method = "GET") => ({
  url: "http://probe" + path,
  method,
  headers: [],
  body: "",
});
const json = (ctx, value) => ({
  status: 200,
  headers: [["content-type", "application/json"]],
  body: ctx._encode(JSON.stringify(value)),
});

class BindingProbe {
  async fetch(request, ctx) {
    const path = pathFor(request.url);
    const db = ctx.sql("DB");
    if (path === "/value") return json(ctx, { value: 7 });
    if (path === "/chunk") {
      return { status: 200, headers: [], body: ctx._encode("chunk") };
    }
    if (path === "/setup" || path === "/setup/writes" || path === "/setup/deliveries") {
      if (path !== "/setup/deliveries") {
        await db.query("CREATE TABLE writes (id TEXT PRIMARY KEY)");
      }
      if (path !== "/setup/writes") {
        await db.query("CREATE TABLE deliveries (id TEXT NOT NULL)");
      }
      return json(ctx, { ready: true });
    }
    if (path === "/setup/warm-kv") {
      await ctx.kv("CACHE").put("warmup", { value: "warmup" });
      return json(ctx, { ready: true });
    }
    if (path === "/children") {
      const child = ctx.cell("PROBES", "child");
      const buffered = await child.fetch(requestFor("/value"));
      const stream = await child.fetchStream(requestFor("/chunk"));
      if (buffered.status !== 200 || stream.status !== 200) throw new Error("child response refused");
      let streamed = "";
      for await (const chunk of stream.chunks()) {
        for (const byte of chunk) streamed += String.fromCharCode(byte);
      }
      return json(ctx, { buffered: buffered.json().value, streamed });
    }
    const key = path.split("/").pop();
    if (path.startsWith("/cron/")) {
      return json(ctx, { event: (await ctx.kv("CACHE").get(`cron/${key}`)) ?? null });
    }
    if (path.startsWith("/only-queue/")) {
      await ctx.queue("JOBS").send({ key });
      return json(ctx, { queued: key });
    }
    if (path.startsWith("/delivery-count/")) {
      const deliveries = await db.query("SELECT count(*) AS count FROM deliveries WHERE id = ?", [key]);
      return json(ctx, { delivered: deliveries.results[0].count });
    }
    if (path.startsWith("/write/")) {
      await db.query("INSERT INTO writes VALUES (?)", [key]);
      await ctx.kv("CACHE").put(key, { value: key });
      await ctx.queue("JOBS").send({ key });
      return json(ctx, { queued: key });
    }
    if (path.startsWith("/state/")) {
      const writes = await db.query("SELECT count(*) AS count FROM writes WHERE id = ?", [key]);
      const deliveries = await db.query("SELECT count(*) AS count FROM deliveries WHERE id = ?", [key]);
      return json(ctx, {
        writes: writes.results[0].count,
        kv: await ctx.kv("CACHE").get(key),
        delivered: deliveries.results[0].count,
      });
    }
    throw new Error("unexpected probe path");
  }
}

var CelluleApp = {
  cells: { BindingProbe },
  async fetch(request, ctx) {
    const response = await ctx.cell("PROBES", "source").fetch(requestFor(pathFor(request.url), request.method));
    return { status: response.status, headers: response.headers, body: ctx._encode(response.body) };
  },
  async queue(batch, ctx) {
    for (const message of batch.messages) {
      await ctx.sql("DB").query("INSERT INTO deliveries VALUES (?)", [message.body.key]);
      await ctx.settle({ id: message.id, retry: false });
    }
  },
  async scheduled(event, ctx) {
    await ctx.kv("CACHE").put(`cron/${event.scheduled_ms}`, {
      expression: event.cron,
      scheduled_ms: event.scheduled_ms,
    });
  },
};
