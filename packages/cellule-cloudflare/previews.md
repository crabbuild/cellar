<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Sandbox preview URLs

Give a service inside a Cloudflare Sandbox its own URL, with the published
Sandbox SDK and no changes to its preview helper.

```mermaid
sequenceDiagram
    participant B as Browser
    participant W as Your Worker
    participant S as Sandbox object
    participant P as Container port
    B->>W: GET on the preview hostname
    W->>S: proxyToSandbox(request, env)
    Note over S: Check the token and the running container
    S->>P: Forward HTTP or WebSocket
    P-->>W: Response or frames
    W-->>B: Response or frames
```

**Experimental.** Previews need the Node.js backend, the native Docker or Podman
provider, and the Sandbox SDK version that the
[compatibility harness](../../tools/sandbox/compat/package.json) pins.

## Expose a port

Call `proxyToSandbox` before your own routes, so that preview hostnames reach the
sandbox:

```js
import { getSandbox, proxyToSandbox, Sandbox } from "@cloudflare/sandbox";
import { workersApplication } from "@cellule/cloudflare";

const worker = {
  async fetch(request, env) {
    const preview = await proxyToSandbox(request, env);
    if (preview) return preview;

    const url = new URL(request.url);
    if (url.pathname !== "/preview") return new Response("Not found", { status: 404 });
    const sandbox = getSandbox(env.Sandbox, "demo");
    // Any server in the image that listens on 0.0.0.0:8080
    const server = await sandbox.startProcess("bun run /workspace/server.ts");
    await server.waitForPort(8080, { mode: "tcp" });
    return Response.json(await sandbox.exposePort(8080, { hostname: url.host }));
  },
};

export default workersApplication(
  { Sandbox, default: worker },
  { namespaces: { Sandbox: "Sandbox" }, containers: ["Sandbox"] },
);
```

The response contains the preview URL. Route your domain and its wildcard
subdomains to the Cellule host, because each preview has its own hostname. The
[test fixture](../../tools/sandbox/compat/fixtures/sandbox-preview.mjs) is a
complete module.

## Make the port reachable

On Linux, Cellule reaches any port of the container. On other systems it needs a
published port. Name the port in the project file when the image has no `EXPOSE`
instruction for it:

```json
{
  "containers": [
    {
      "class_name": "Sandbox",
      "image": "your-sandbox-image",
      "instance_type": "basic",
      "max_instances": 4,
      "exposed_ports": [8080]
    }
  ]
}
```

`exposed_ports` makes a port reachable from the host and opens no public address.
The sandbox code cannot add to it, and the SDK still checks every preview token.

## What a preview URL does

| Situation | Result |
| --- | --- |
| The token matches and the port is exposed | Cellule forwards the request or WebSocket |
| The token is wrong, or the port was unexposed | 404 |
| The container stopped or was replaced | 410. The request does not start a container |
| You call `exposePort` again after a restart | The preview works again |
| You call `unexposePort` or `destroy` | The URL stops working |

## Limits

- Anyone who has the URL can open the preview until you unexpose the port.
- Tunnels, bucket mounts and hibernating WebSockets are not supported.
- The Sandbox 1.x SDK has no preview support here. See its
  [profile](../../tools/sandbox/cloudflare-v1/README.md).
