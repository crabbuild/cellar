// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// The same module runs on workerd and through Cellule's Workers facade.
import { DurableObject } from "cloudflare:workers";

export class Counter extends DurableObject {
  async storageCase(name) {
    const storage = this.ctx.storage;
    switch (name) {
      case "kv-roundtrip": {
        const read = async () => (await storage.get("probe")) ?? "missing";
        const before = await read();
        await storage.put("probe", { version: 1, values: [false, null, "雪"] });
        const saved = await read();
        await storage.put("probe", 0);
        const replaced = await read();
        await storage.delete("probe");
        return [before, saved, replaced, await read()];
      }
      case "sql-order": {
        const sql = storage.sql;
        sql
          .exec("CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)")
          .toArray();
        for (const [id, value] of [
          [2, null],
          [1, "a'b"],
        ])
          sql.exec("INSERT INTO items VALUES (?, ?)", id, value).toArray();
        return sql
          .exec("SELECT id, value FROM items ORDER BY id")
          .toArray()
          .map(({ id, value }) => [id, value]);
      }
      case "transaction-nesting": {
        const kv = storage.kv;
        kv.put("state", 1);
        const trace = [];
        storage.transactionSync(() => {
          kv.put("state", 2);
          storage.transactionSync(() => kv.put("state", 3));
          trace.push(kv.get("state"));
          try {
            storage.transactionSync(() => {
              kv.put("state", 4);
              throw new Error("rollback");
            });
          } catch (error) {
            if (error.message !== "rollback") throw error;
          }
          trace.push(kv.get("state"));
          kv.put("state", 5);
        });
        trace.push(kv.get("state"));
        return trace;
      }
      default:
        throw new Error("unknown storage case");
    }
  }

  handles() {
    return { add: (a, b) => a + b };
  }
}

export async function runCase(name, counters) {
  switch (name) {
    case "socket-close": {
      const [sender, receiver] = Object.values(new WebSocketPair());
      const trace = [];
      const closed = new Promise((resolve, reject) => {
        receiver.addEventListener("message", (event) =>
          trace.push(["message", event.data]),
        );
        receiver.addEventListener("error", () =>
          reject(new Error("socket failed")),
        );
        receiver.addEventListener("close", (event) => {
          trace.push(["close", event.code, event.reason]);
          receiver.close(event.code, event.reason);
          resolve(trace);
        });
      });
      receiver.accept();
      sender.accept();
      sender.send("last");
      sender.close(1000, "complete");
      return closed;
    }
    case "stream-cancel": {
      const trace = [];
      const stream = new ReadableStream({
        start(controller) {
          controller.enqueue(new Uint8Array([7]));
        },
        cancel(reason) {
          trace.push(["cancel", reason]);
        },
      });
      const reader = stream.getReader();
      trace.push(["read", ...(await reader.read()).value]);
      await reader.cancel("stop");
      trace.push(["done", (await reader.read()).done]);
      reader.releaseLock();
      trace.push(["locked", stream.locked]);
      return trace;
    }
    case "rpc-disposal": {
      const result = await counters.getByName(name).handles();
      const duplicate = result.add.dup();
      const before = await result.add(1, 2);
      result[Symbol.dispose]();
      let refused = false;
      try {
        await result.add(3, 4);
      } catch {
        refused = true;
      }
      const after = await duplicate(4, 5);
      duplicate[Symbol.dispose]();
      return [before, refused, after];
    }
    default:
      return counters.getByName(name).storageCase(name);
  }
}

export default {
  async fetch(request, env) {
    return Response.json(
      await runCase(new URL(request.url).pathname.slice(1), env.COUNTERS),
    );
  },
};
