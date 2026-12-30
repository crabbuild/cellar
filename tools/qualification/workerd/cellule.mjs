// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import {
  activateDurableObject,
  durableObjectNamespace,
} from "../../../packages/cellule-cloudflare/index.js";
import { installSocketGlobals } from "../../../packages/cellule-cloudflare/websocket-pair.js";
import { Counter, runCase } from "./cases.mjs";

export const cells = {
  Counter: class {
    async cell_rpc({ method, args }, ctx) {
      this.activation ??= activateDurableObject(Counter, ctx);
      return this.activation.rpc(method, args);
    }
  },
};

export async function fetch(request, ctx) {
  const name = request.url.split("/").pop();
  if (name === "socket-close") installSocketGlobals(ctx._current);
  const result = await runCase(name, durableObjectNamespace(ctx, "COUNTERS"));
  return {
    status: 200,
    headers: [],
    body: ctx._encode(JSON.stringify(result)),
  };
}
