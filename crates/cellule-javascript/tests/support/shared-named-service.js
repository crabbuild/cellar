// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

const service = {
  entered: 0,
  cancelled: 0,
  exited: 0,
  recovered: 0,
};

const CelluleApp = {
  async fetch(incoming, ctx) {
    if (incoming.url.endsWith("/state")) {
      return jsonResponse(service);
    }
    if (incoming.url.endsWith("/hold")) {
      if (incoming.method !== "POST") throw new Error("expected POST");
      const origin = await ctx.variable("NAMED_SERVICE_ORIGIN");
      if (!origin) throw new Error("missing held origin");
      service.entered++;
      try {
        await ctx.fetchStream(request(origin));
        service.unexpectedSuccess = true;
      } catch (error) {
        if (error.code === "ContextExpired" && error.outcome === "unknown") {
          service.cancelled++;
        } else {
          service.failure = {
            code: error.code ?? null,
            outcome: error.outcome ?? null,
          };
        }
      } finally {
        service.exited++;
      }
      return response("held handler returned", { status: 500 });
    }
    if (incoming.url.endsWith("/recover")) {
      if (
        incoming.method !== "PATCH" ||
        !incoming.headers.some(
          ([name, value]) => name === "x-service" && value === "ordinary",
        ) ||
        incoming.body.length !== 4 ||
        ![0, 255, 128, 42].every((byte, index) => incoming.body[index] === byte)
      ) {
        throw new Error("invalid recovered request");
      }
      service.recovered++;
      return response(incoming.body, {
        status: 201,
        headers: [["x-provider", "javascript"]],
      });
    }
    return response("", { status: 404 });
  },
};
