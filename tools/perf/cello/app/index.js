// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

export class Entity {
  constructor(ctx, env) {
    this.storage = ctx.storage;
    this.node = env.CELLO_NODE;
  }
  async fetch(request) {
    let state;
    const primitive = request.headers.get("x-cellule-primitive");
    if (primitive === "sql" || primitive === "sql-init") {
      const sql = this.storage.sql;
      if (request.method === "POST") {
        if (primitive === "sql-init") {
          sql.exec("CREATE TABLE counter(id INTEGER PRIMARY KEY, writes INTEGER NOT NULL, payload TEXT NOT NULL)").toArray();
        }
        const payload = await request.text();
        state = sql.exec(
          "INSERT INTO counter VALUES(1,1,?) ON CONFLICT(id) DO UPDATE SET writes=writes+1,payload=excluded.payload RETURNING writes,payload",
          payload,
        ).one();
      } else if (request.method === "GET" && primitive === "sql") {
        state = sql.exec("SELECT writes,payload FROM counter WHERE id=1").one();
      } else return new Response(null, {status:405});
    } else if (primitive !== null) {
      return new Response(null, {status:400});
    } else if (request.method === "POST") {
      const payload = await request.text();
      state = await this.storage.transaction(async txn => {
        const previous = await txn.get("state");
        const next = {writes: (previous?.writes ?? 0) + 1, payload};
        await txn.put("state", next);
        return next;
      });
    } else if (request.method === "GET") {
      state = (await this.storage.get("state")) ?? {writes: 0, payload: ""};
    } else return new Response(null, {status:405});
    const result = {writes: state.writes, payload_bytes: new TextEncoder().encode(state.payload).length, node: this.node};
    if (primitive !== null) result.primitive = "sql";
    if (request.headers.get("x-cellule-verify-payload") === "sha256") {
      const digest = await crypto.subtle.digest("SHA-256",new TextEncoder().encode(state.payload));
      result.payload_sha256 = Array.from(new Uint8Array(digest), x => x.toString(16).padStart(2,"0")).join("");
    }
    return Response.json(result, {headers: {"x-cellule-owner":this.node}});
  }
}
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (!path.startsWith("/cells/") || path.length === 7) return new Response(null,{status:404});
    return env.ENTITIES.getByName(path.slice(7)).fetch(request);
  }
};
