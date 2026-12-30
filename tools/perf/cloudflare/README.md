<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cloudflare peer relay

Lets Cellule nodes in separate Cloudflare Containers talk to each other. It carries
their peer connections over authenticated WebSockets, through a Worker that you
write. Use it to benchmark a small fleet there.

```mermaid
sequenceDiagram
    participant A as Cellule node 0
    participant R as Relay in container 0
    participant W as Your Worker
    participant B as Cellule node 1
    A->>R: TCP bytes
    R->>W: Binary WebSocket message
    W->>B: TCP bytes
    W-->>R: Credit for the bytes written
    B-->>A: Reply on the same path
```

## Use it

Import [peer.mjs](peer.mjs) in the Node.js process that supervises each container, and
point the Cellule node at the local port:

```js
import net from "node:net";
import { tunnel } from "./peer.mjs";

net.createServer((tcp) => tunnel(tcp, destinationIndex, {
  index: localIndex,
  origin: process.env.PEER_ORIGIN,
  token: process.env.PEER_TOKEN,
})).listen(localPeerPort, "127.0.0.1");
```

| Value | Meaning |
| --- | --- |
| `destinationIndex`, `localIndex` | Node numbers. When they are equal, the relay connects to the local node directly |
| `PEER_ORIGIN` | HTTPS address of your Worker. The relay opens `/peer/node<index>` on it |
| `PEER_TOKEN` | Bearer token that your Worker must check |

Your Worker forwards binary messages to the peer port of that container. After each
completed TCP write it returns credit as a text message, `a:<bytes>`.

| Guarantee | Detail |
| --- | --- |
| Bytes are unchanged | The relay does not read or alter Cellule's protocol |
| A slow receiver stops the sender | Each direction sends only as much as it has credit for |
| Bad credit closes the connection | Cellule then sees a closed peer connection |
| Credit is not durability | It says nothing about whether an application write was saved |

## Test and measure

```sh
npm ci --ignore-scripts --prefix tools/perf/cloudflare
npm test --prefix tools/perf/cloudflare
npm run bench --prefix tools/perf/cloudflare
```

`bench` times small split replies through the relay and prints one JSON line:

```text
{"diagnostic":"split-response relay","samples":…,"warmup":…,"p50_ms":…,"p99_ms":…}
```

Compare two revisions on the same machine. The numbers describe neither Cloudflare
latency nor Cellule throughput.

## Limits

The Worker, its deployment configuration and its credentials are yours to write. Keep
them out of this directory. The
[Cloudflare counter](../../../examples/cloudflare-counter/README.md) shows a deployable
single-node Worker and container.
