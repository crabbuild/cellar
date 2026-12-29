// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { workersApplication } from "../../../../packages/cellule-cloudflare/index.js";

class Counter {
  constructor(ctx) {
    this.ctx = ctx;
  }

  async fetch(request) {
    const { storage, container } = this.ctx;
    const action = new URL(request.url).pathname.split("/").at(-1);
    const count = (await storage.get("count")) ?? 0;
    if (action === "status") return Response.json([count, container.running]);
    if (action === "destroy") {
      const monitor = container.monitor();
      await container.destroy();
      await monitor;
      return Response.json([count, container.running]);
    }
    if (action === "port") {
      // This BusyBox image has nc but no httpd. The request must travel through
      // the guest's loopback socket, without enabling outbound networking.
      const server = String.raw`(while ! grep -q 'GET /ping' /tmp/request; do sleep 0.02; done
        printf 'HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\npong'
        sleep 0.1) | nc -l -p 8080 127.0.0.1 >/tmp/request`;
      const process = await container.exec(["sh", "-c", server]);
      const check = await container.exec([
        "sh",
        "-c",
        "until grep -q ':1F90 .* 0A ' /proc/net/tcp; do sleep 0.02; done",
      ]);
      await check.output();
      const reply = await container.getTcpPort(8080).fetch("http://guest/ping");
      const body = await reply.text();
      await process.output();
      return Response.json([reply.status, body]);
    }
    await storage.put("count", count + 1);
    if (!container.running) container.start({ env: { MARKER: "guest" } });
    const child = await container.exec([
      "sh",
      "-c",
      'printf "%s:" "$MARKER"; if test -e /tmp/ran; then printf warm; else printf fresh; fi; touch /tmp/ran; printf err >&2; exit 7',
    ]);
    const result = await child.output();
    const decode = (bytes) => new TextDecoder().decode(bytes);
    return Response.json([
      count + 1,
      container.running,
      decode(result.stdout),
      decode(result.stderr),
      result.exitCode,
    ]);
  }
}

export default workersApplication(
  {
    Counter,
    default: {
      fetch(request, env) {
        const name = new URL(request.url).pathname.split("/")[1];
        return env.COUNTERS.getByName(name).fetch(request);
      },
    },
  },
  { namespaces: { COUNTERS: "Counter" }, containers: ["Counter"] },
);
