// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

function reply(ctx, value) {
  return { status: 200, headers: [], body: ctx._encode(JSON.stringify(value)) };
}

var CelluleApp = {
  async fetch(request, ctx) {
    try {
      const name = request.url.split("/").pop() || "alice";
      const response = await ctx.cell("PARENTS", name).fetch({
        url: "http://parent/",
        method: request.method,
        headers: [],
        body: "",
      });
      return {
        status: response.status,
        headers: response.headers,
        body: ctx._encode(response.body),
      };
    } catch (error) {
      return {
        ...reply(ctx, { code: error.code, outcome: error.outcome }),
        status: 502,
      };
    }
  },
  cells: {
    Parent: class {
      async fetch(request, ctx) {
        const before = { class: "RustLedger" },
          after = { class: "PyLedger" };
        if (request.method === "POST") {
          let old = ctx.facets.get("ledger", before);
          const nested = await old.rpc("seed", 41, "PyLedger");
          let rolledBack = false;
          try {
            await old.rpc("rollback");
          } catch {
            rolledBack = true;
          }
          old = ctx.facets.get("ledger", before);
          const previous = await old.rpc("inspect");
          if (
            !rolledBack ||
            previous[1] !== 41 ||
            previous[2] !== null ||
            previous[3] !== true
          )
            throw new Error("Rust rollback failed");
          await ctx.facets.upgrade("ledger", before, after);
          try {
            await old.rpc("inspect");
            throw new Error("old Rust handle still callable");
          } catch (error) {
            if (error.code !== "FacetAborted") throw error;
          }
          return reply(ctx, nested);
        }
        if (request.method === "PUT") {
          await ctx.facets.upgrade("ledger", after, before);
          return reply(
            ctx,
            await ctx.facets.get("ledger", before).rpc("inspect"),
          );
        }
        const upgraded = ctx.facets.get("ledger", after);
        const response = await upgraded.fetch({
          url: "http://child/",
          method: "GET",
          headers: [],
          body: "",
        });
        if ((await response.json()) !== "python")
          throw new Error("wrong replacement");
        return reply(ctx, await upgraded.rpc("inspect"));
      }
    },
    JsLedger: class {
      async fetch(request, ctx) {
        return reply(ctx, "javascript");
      }
      async facet_rpc({ method, args }, ctx) {
        if (method === "seed") {
          const due = (await ctx.now()) + 5000;
          await ctx.storage.apply({
            puts: { n: args[0] },
            alarm_at_ms: due,
          });
          const nested = ctx.facets.get("nested", { class: args[1] });
          const response = await nested.fetch({
            url: "http://nested/",
            method: "GET",
            headers: [],
            body: "",
          });
          return ["javascript", await response.json(), due];
        }
        if (method === "rollback") {
          await ctx.storage.apply({ puts: { n: 999 }, delete_alarm: true });
          throw new Error("rollback probe");
        }
        if (method !== "inspect") throw new Error("unknown method");
        const alarm = await ctx.storage.read("alarm");
        return [
          "javascript",
          (await ctx.storage.read("n")).value,
          alarm.present ? alarm.value : null,
          (await ctx.storage.getAlarm()) !== null,
        ];
      }
      async alarm(event, ctx) {
        if ((await ctx.storage.read("alarm")).present)
          throw new Error("duplicate alarm");
        await ctx.storage.apply({ puts: { alarm: "javascript" } });
      }
    },
  },
};
