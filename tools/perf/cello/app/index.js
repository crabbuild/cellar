// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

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
    } else if (request.method === "GET") {
      state = (await this.storage.get("state")) ?? {writes: 0, payload: ""};
    } else return new Response(null, {status:405});
    const result = {writes: state.writes, payload_bytes: new TextEncoder().encode(state.payload).length, node: this.node};
    if (request.headers.get("x-cellar-verify-payload") === "sha256") {
      const digest = await crypto.subtle.digest("SHA-256",new TextEncoder().encode(state.payload));
      result.payload_sha256 = Array.from(new Uint8Array(digest), x => x.toString(16).padStart(2,"0")).join("");
    }
    return Response.json(result, {headers: {"x-cellar-owner":this.node}});
  }
}
export default {
  async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (!path.startsWith("/cells/") || path.length === 7) return new Response(null,{status:404});
    return env.ENTITIES.getByName(path.slice(7)).fetch(request);
  }
};
