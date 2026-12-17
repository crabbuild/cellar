<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cellar Cloudflare sandbox gateway

This Worker exposes the private control plane used by
[`cellar_container::cloudflare`](../../crates/cellar-container/cloudflare.md).
A Durable Object manages each generation's Container, deadline and retirement
record. It also holds that generation's interactive processes and response
streams. The bundled Linux image includes Python 3 for the portable file API.

## Routes

Every route requires the bearer secret, the deployment's `X-Cellar-Profile` and
the binding's `X-Cellar-Proof`. All paths start with `/v1/sandboxes/{name}`.

| Path | Method | Purpose |
| --- | --- | --- |
| (none) | `POST` / `GET` / `DELETE` | Start (from the image or a snapshot), inspect, destroy |
| `/exec` | `POST` | Bounded command with optional terminal |
| `/processes` | `POST` | Open an interactive process or terminal |
| `/processes/{handle}/{action}` | `POST` | `read_stdout`, `read_stderr`, `write`, `close_stdin`, `wait`, `kill`, `resize`, `info`, `release` |
| `/ports/{port}/{action}` | `POST` | `wait` for a listening socket, or `fetch` (buffered or streamed) |
| `/responses/{handle}/{action}` | `POST` | `read` the next chunk or `cancel` |
| `/snapshots` | `POST` | Snapshot the running container's filesystem |

Reads and waits are long polls of up to 10 seconds. A reply with no bytes and
no end of stream asks the client to poll again.

## Deploy

Use a Cloudflare account with Workers and Containers enabled and an active
Wrangler login. Review `wrangler.jsonc` for the instance type, image and network
policy. Pick a new profile and endpoint when changing the image or policy, and
keep the original available while it has active Cellar bindings. Snapshots are
tied to the image they were taken from, so a new image cannot restore them.

```sh
cd examples/cloudflare-sandbox-gateway
npx wrangler@4.170.0 deploy --dry-run
npx wrangler@4.170.0 secret put CELLAR_GATEWAY_TOKEN
npx wrangler@4.170.0 deploy
```

Use a high-entropy bearer secret and store it in the Cellar host's secret
configuration. Set the host endpoint to the HTTPS Worker URL with a trailing
slash and use the same `CELLAR_PROFILE` value. The Worker rejects traffic
until the secret is installed. Container network access defaults to blocked.
Cloudflare's bot filtering may refuse clients that announce a scripting
library's default user agent; the Cellar host's client is accepted.

For local development use Docker and `wrangler dev`. Supply a local-only
`CELLAR_GATEWAY_TOKEN` in `.dev.vars` and configure the adapter with the
loopback URL printed by Wrangler. With the same local token in the shell
environment, run `python3 smoke.py --port 8787` against the development server
to exercise binary I/O, limits, explicit teardown and alarm expiry.

To qualify a deployed gateway end to end through a Cellar node, run the
[live provider test](../../crates/cellar-container/cloudflare.md#live-qualification).

See the [Cloudflare Containers deployment guide](https://developers.cloudflare.com/containers/guides/deploy/).
