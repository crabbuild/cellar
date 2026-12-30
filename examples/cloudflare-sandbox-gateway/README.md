<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Cloudflare sandbox gateway

The Worker that lets Cellule start sandboxes as Cloudflare Containers. Deploy it once,
then point the [Cloudflare provider](../../crates/cellule-container/cloudflare.md) at
its URL.

```mermaid
flowchart LR
    Host["Cellule host"] -->|"HTTPS and bearer secret"| Worker["Gateway Worker"]
    Worker --> Object["Durable Object, one per sandbox"]
    Object --> Container["Linux container"]
    Object --> Alarm["Alarm that destroys it at its deadline"]
```

It shows how to keep the gateway's credential out of the sandbox, and how to make sure
that a lost reply never creates a second container.

## Run it locally

You need Docker, Node.js and Python 3. The secret stays in `.dev.vars`, which Git
ignores.

```sh
cd examples/cloudflare-sandbox-gateway
echo "CELLULE_GATEWAY_TOKEN=$(openssl rand -hex 32)" > .dev.vars
npx wrangler@4.170.0 dev
```

## Try it

In a second terminal, run the smoke test with the same secret:

```sh
cd examples/cloudflare-sandbox-gateway
env $(cat .dev.vars) python3 smoke.py --port 8787
# Cloudflare gateway smoke passed against http://localhost:8787
```

It starts a container, sends binary input through a command, writes and reads a file,
checks that limits are enforced, and waits for the deadline to remove a second
container.

## Deploy it

This creates billable resources. You need an account with Workers and Containers, and a
Wrangler login.

1. Review [wrangler.jsonc](wrangler.jsonc): the profile name, the instance type and
   the internet policy, which blocks access by default. The image comes from the
   [Dockerfile](Dockerfile).
2. Deploy, with a long random secret when Wrangler asks for it:

   ```sh
   cd examples/cloudflare-sandbox-gateway
   npx wrangler@4.170.0 deploy --dry-run
   npx wrangler@4.170.0 secret put CELLULE_GATEWAY_TOKEN
   npx wrangler@4.170.0 deploy
   ```

3. Give your Cellule host the Worker URL with a trailing slash, the same secret and the
   same profile. The
   [provider guide](../../crates/cellule-container/cloudflare.md#configure-it) has the
   Rust code.

The Worker refuses every request until the secret is installed.

## How it works

- One Durable Object owns each sandbox. It saves the reservation and an alarm before it
  starts the container, so a restart cannot lose track of one.
- A sandbox name works once. A second start gets `name_already_reserved`, even after
  the first sandbox is gone.
- The alarm destroys the container at its deadline and tries again if that fails.
- Processes, terminals and streams live in that Durable Object's memory. They end with
  the container, and idle ones are closed.

## Routes

Paths start with `/v1/sandboxes/<name>`. Every request carries the bearer secret,
`X-Cellule-Profile`, and `X-Cellule-Proof`, which ties the sandbox to one Cellule binding.

| Path | Method | Purpose |
| --- | --- | --- |
| (none) | `POST`, `GET`, `DELETE` | Start, inspect or destroy |
| `/exec` | `POST` | Run a command and collect its output |
| `/processes` | `POST` | Open a process or a terminal |
| `/processes/<handle>/<action>` | `POST` | Read, write, wait, signal, resize or release it |
| `/ports/<port>/wait`, `/ports/<port>/fetch` | `POST` | Wait for a listener, or send it an HTTP request |
| `/responses/<handle>/read`, `/cancel` | `POST` | Read a streamed response |
| `/snapshots` | `POST` | Save the container's filesystem |

Reads and waits are long polls. An empty answer with `"eof": false` means ask again.

| Status | Meaning |
| --- | --- |
| 400, 401, 404, 409 | Refused. Nothing ran |
| 429 `handle_limit` | Too many open processes and streams |
| 502 `provider_outcome_unknown` | Cloudflare may have done the work. Inspect the sandbox before you repeat anything |

## Change the image or policy

- Deploy a separate Worker with a new `CELLULE_PROFILE`. Keep the old one until every
  sandbox that uses it is destroyed.
- A snapshot restores only onto the image that it came from.
- Redeploy the gateway from the same Cellule revision when you upgrade the host.
- Give your own scripts a custom `User-Agent`. Cloudflare's bot filter can refuse the
  default one of a scripting library.

Cloudflare documents [container deployment](https://developers.cloudflare.com/containers/guides/deploy/).
