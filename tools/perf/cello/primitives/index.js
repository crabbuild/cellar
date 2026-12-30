// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// The routes, tables, statements and transactions of `cell_primitives.rs`.
import {WorkflowEntrypoint} from "cloudflare:workers";

const LEDGER = `CREATE TABLE IF NOT EXISTS orders(id TEXT PRIMARY KEY, account TEXT NOT NULL, amount INTEGER NOT NULL, note TEXT NOT NULL); CREATE INDEX IF NOT EXISTS orders_account ON orders(account); CREATE TABLE IF NOT EXISTS accounts(account TEXT PRIMARY KEY, orders INTEGER NOT NULL, total INTEGER NOT NULL)`;
const ORDER = "INSERT INTO orders VALUES(?,?,?,?)";
const ACCOUNT = "INSERT INTO accounts VALUES(?,1,?) ON CONFLICT(account) DO UPDATE SET orders=orders+1,total=total+excluded.total RETURNING orders,total";
const FIND_ORDER = "SELECT o.account,o.amount,o.note,a.orders,a.total FROM orders o JOIN accounts a ON a.account=o.account WHERE o.id=?";
const ITEMS = "CREATE TABLE IF NOT EXISTS items(id TEXT PRIMARY KEY, value TEXT NOT NULL)";
const PUT_ITEM = "INSERT INTO items VALUES(?,?) ON CONFLICT(id) DO UPDATE SET value=excluded.value";
const GET_ITEM = "SELECT value FROM items WHERE id=?";

// The `/{family}/{name}/{key}` parts of a request path.
const route = request => new URL(request.url).pathname.slice(1).split("/");

// The counter of `../app/index.js`, copied because Cello bundles one folder only.
export class Entity {
  constructor(ctx, env) {
    this.storage = ctx.storage;
    this.node = env.CELLO_NODE;
  }
  async fetch(request) {
    let state;
    if (request.method === "POST") {
      const payload = await request.text();
      state = await this.storage.transaction(async txn => {
        const previous = await txn.get("state");
        const next = {writes: (previous?.writes ?? 0) + 1, payload};
        await txn.put("state", next);
        return next;
      });
    } else state = (await this.storage.get("state")) ?? {writes: 0, payload: ""};
    const result = {writes: state.writes, payload_bytes: new TextEncoder().encode(state.payload).length, node: this.node};
    return Response.json(result, {headers: {"x-cellule-owner": this.node}});
  }
}

// Values by key in the cell's own storage.
export class Shelf {
  constructor(ctx) {
    this.storage = ctx.storage;
  }
  async fetch(request) {
    const [, , key] = route(request);
    if (request.method === "POST") {
      await this.storage.put(key, await request.text());
      return Response.json({ok: true});
    }
    return Response.json({value: (await this.storage.get(key)) ?? null});
  }
}

// Orders and account totals that change in one transaction.
export class Ledger {
  constructor(ctx) {
    this.storage = ctx.storage;
    this.sql = ctx.storage.sql;
    this.sql.exec(LEDGER);
  }
  async fetch(request) {
    const [, , key] = route(request);
    if (request.method === "POST") {
      const {account, amount, note} = await request.json();
      const row = this.storage.transactionSync(() => {
        this.sql.exec(ORDER, key, account, amount, note);
        return this.sql.exec(ACCOUNT, account, amount).one();
      });
      return Response.json(row);
    }
    return Response.json(this.sql.exec(FIND_ORDER, key).one());
  }
}

// A chain of alarms: each firing records itself and arms the next one.
export class Timer {
  constructor(ctx) {
    this.storage = ctx.storage;
  }
  async fetch(request) {
    if (request.method === "POST") {
      const left = Number(await request.text());
      const state = await this.storage.transaction(async txn => {
        const next = {fired: (await txn.get("state"))?.fired ?? 0, left};
        await txn.put("state", next);
        await txn.setAlarm(Date.now());
        return next;
      });
      return Response.json(state);
    }
    return Response.json((await this.storage.get("state")) ?? {fired: 0, left: 0});
  }
  async alarm() {
    await this.storage.transaction(async txn => {
      const state = await txn.get("state");
      const next = {fired: state.fired + 1, left: Math.max(0, state.left - 1)};
      await txn.put("state", next);
      if (next.left > 0) await txn.setAlarm(Date.now());
    });
  }
}

// The queue consumer's effect: each message counts once.
export class Tally {
  constructor(ctx) {
    this.storage = ctx.storage;
    this.sql = ctx.storage.sql;
    this.sql.exec("CREATE TABLE IF NOT EXISTS seen(id TEXT PRIMARY KEY)");
  }
  async fetch(request) {
    if (request.method === "POST") {
      const ids = await request.json();
      this.storage.transactionSync(() => {
        for (const id of ids) this.sql.exec("INSERT OR IGNORE INTO seen VALUES(?)", id);
      });
      return Response.json({ok: true});
    }
    return Response.json({seen: this.sql.exec("SELECT count(*) AS n FROM seen").one().n});
  }
}

// Two durable steps. The second one uses the result of the first.
export class Flow extends WorkflowEntrypoint {
  async run(event, step) {
    const {value} = event.payload;
    const first = await step.do("reserve", async () => ({value, reserved: true}));
    return await step.do("confirm", async () => ({value: first.value, confirmed: true}));
  }
}

const CELLS = {entities: "ENTITIES", shelves: "SHELVES", ledgers: "LEDGERS", timers: "TIMERS", tallies: "TALLIES"};

async function handle(request, env) {
  const [family, name, key] = route(request);
  if (!name) return new Response(null, {status: 404});
  if (CELLS[family]) return env[CELLS[family]].getByName(name).fetch(request);
  const write = request.method === "POST";
  let value;
  switch (family) {
    case "kv":
      if (write) {
        await env[name].put(key, await request.text());
        value = {ok: true};
      } else value = {value: await env[name].get(key)};
      break;
    case "setup":
      await env[name].exec(`${ITEMS}; ${LEDGER}`);
      value = {ok: true};
      break;
    case "sql":
      if (write) {
        const result = await env[name].prepare(PUT_ITEM).bind(key, await request.text()).run();
        value = {changes: result.meta.changes};
      } else value = {value: await env[name].prepare(GET_ITEM).bind(key).first("value")};
      break;
    case "orders":
      if (write) {
        const {account, amount, note} = await request.json();
        const db = env[name];
        const results = await db.batch([
          db.prepare(ORDER).bind(key, account, amount, note),
          db.prepare(ACCOUNT).bind(account, amount)
        ]);
        value = results[1].results[0];
      } else value = await env[name].prepare(FIND_ORDER).bind(key).first();
      break;
    case "queues":
      await env[name].send(await request.text(), {contentType: "text"});
      value = {ok: true};
      break;
    case "flows":
      if (write) {
        const instance = await env.FLOWS.create({id: name, params: {value: await request.text()}});
        value = {id: instance.id};
      } else {
        const {status, output} = await (await env.FLOWS.get(name)).status();
        value = {status, output: output ?? null};
      }
      break;
    case "blobs":
      if (write) {
        await env.BLOBS.put(name, await request.text());
        value = {ok: true};
      } else {
        const object = await env.BLOBS.get(name);
        value = {value: object ? await object.text() : null};
      }
      break;
    default:
      return new Response(null, {status: 404});
  }
  return Response.json(value);
}

export default {
  fetch: handle,
  async queue(batch, env) {
    const ids = batch.messages.map(message => message.body.split(" ")[0]);
    const tally = env.TALLIES.getByName(batch.queue);
    const response = await tally.fetch("https://tally/tallies/seen", {method: "POST", body: JSON.stringify(ids)});
    if (response.status !== 200) throw new Error("tally refused a batch");
    batch.ackAll();
  }
};
