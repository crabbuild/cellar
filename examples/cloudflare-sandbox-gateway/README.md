<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cellar Cloudflare sandbox gateway

This Worker exposes the private control plane used by
[`cellar_container::cloudflare`](../../crates/cellar-container/cloudflare.md).
A Durable Object manages each generation's Container, deadline and retirement
record. The bundled Linux image includes Python 3 for the portable file API.

## Deploy

Use a Cloudflare account with Workers and Containers enabled and an active
Wrangler login. Review `wrangler.jsonc` for the instance type, image and network
policy. Pick a new profile and endpoint when changing the image or policy, and
keep the original available while it has active Cellar bindings.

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

For local development use Docker and `wrangler dev`. Supply a local-only
`CELLAR_GATEWAY_TOKEN` in `.dev.vars` and configure the adapter with the
loopback URL printed by Wrangler. With the same local token in the shell
environment, run `python3 smoke.py --port 8787` against the development server
to exercise binary I/O, limits, explicit teardown and alarm expiry.

See the [Cloudflare Containers deployment guide](https://developers.cloudflare.com/containers/guides/deploy/).
