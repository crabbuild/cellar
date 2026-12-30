// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { WorkflowEntrypoint } from "cloudflare:workers";

export class Echo extends WorkflowEntrypoint {
  async run(event, step) {
    return step.do("echo", async () => event.payload);
  }
}

async function values(request) {
  const rows = await request.json();
  if (!Array.isArray(rows) || rows.length < 1 || rows.length > 64 ||
      rows.some(s => typeof s !== "string" || s.length > 320)) throw Error("invalid batch");
  return rows;
}

export class Entity {
  constructor(ctx, env) {
    this.storage = ctx.storage;
    this.node = env.CELLO_NODE;
  }

  async fetch(request) {
    const op = request.headers.get("x-operation");
    const count = Number(request.headers.get("x-count") ?? 1);
    if (!Number.isInteger(count) || count < 1 || count > 64) throw Error("invalid width");
    const storage = this.storage;
    let result;
    if (request.method === "POST") {
      const data = await values(request);
      if (op === "deliver") {
        await storage.transaction(async tx => {
          for (const message of data) {
            const split = message.indexOf(":");
            if (split < 0) throw Error("missing message identity");
            const id = message.slice(0, split);
            const previous = await tx.get(id);
            if (previous === undefined) await tx.put(id, message);
            else if (previous !== message) throw Error("changed message");
          }
        });
        result = data.length;
      } else if (op === "receipts") {
        result = [];
        for (const id of data) result.push((await storage.get(id)) ?? null);
      } else {
        if (data.length !== count || data.some(s => s.length !== 256)) throw Error("invalid values");
        if (op === "kv") {
          await storage.transaction(async tx => {
            for (const [i, value] of data.entries()) await tx.put("k" + i, value);
          });
        } else if (op === "sql" || op === "sql-init") {
          if (op === "sql-init") {
            storage.sql.exec("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT NOT NULL)").toArray();
          }
          storage.transactionSync(() => {
            for (const [i, value] of data.entries()) {
              storage.sql.exec(
                "INSERT INTO items VALUES(?,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value",
                i, value,
              ).toArray();
            }
          });
        } else throw Error("invalid write");
        result = data.length;
      }
    } else if (request.method === "GET") {
      result = [];
      for (let i = 0; i < count; i++) {
        if (op === "kv") result.push(await storage.get("k" + i));
        else if (op === "sql") {
          result.push(storage.sql.exec("SELECT value FROM items WHERE id=?", i).one().value);
        } else throw Error("invalid read");
      }
    } else throw Error("invalid method");
    return Response.json({op, node: this.node, result});
  }
}

export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path.startsWith("/cells/")) {
      return env.ENTITIES.getByName(path.slice(7)).fetch(request);
    }
    if (path === "/queue" && request.method === "POST") {
      const rows = await values(request);
      if (rows.length !== 8) throw Error("expected eight messages");
      await env.JOBS.sendBatch(rows.map(body => ({body, contentType: "text"})));
      return Response.json({queued: 8});
    }
    if (path.startsWith("/workflow/")) {
      const id = path.slice("/workflow/".length);
      if (request.method === "POST") {
        const rows = await values(request);
        if (rows.length !== 1) throw Error("one workflow input");
        const instance = await env.FLOW.create({id, params: {value: rows[0]}});
        return Response.json({created: instance.id});
      }
      if (request.method === "GET") {
        const instance = await env.FLOW.get(id);
        const status = await instance.status();
        return Response.json({state: status.status, output: status.output});
      }
    }
    return new Response(null, {status: 404});
  },

  async queue(batch, env) {
    const values = batch.messages.map(m => m.body);
    const res = await env.ENTITIES.getByName("receipts").fetch("http://bench/cells/receipts", {
      method: "POST", headers: {"x-operation": "deliver"}, body: JSON.stringify(values),
    });
    if (res.status !== 200) throw Error("receipt failed");
    for (const message of batch.messages) message.ack();
  },
};
