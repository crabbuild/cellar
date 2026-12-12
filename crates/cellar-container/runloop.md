<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Runloop Devbox provider

`runloop::Runloop` uses the Runloop Devbox management and command APIs. It
supports lifecycle, durable reconciliation, bounded binary exec output and
absolute-path file read, write, stat and direct-child listing.

## Configure the host

Select a Linux blueprint with Python 3, a POSIX shell and `/bin/sleep`.
Create a dedicated deny-all network policy with empty hostname and CIDR
allowlists and the gateway, tunnel and mirror permissions disabled.
Set a stable Cellar installation namespace and an account API token.

```rust,no_run
use cellar_container::{runloop::{Config, Runloop}, Bindings, Ownership};
use std::sync::Arc;

fn configure(key: String, blueprint: &str, policy: &str) -> anyhow::Result<Bindings> {
    let config = Config::new("build-fleet", key, blueprint, policy, Ownership::LocalChecksAndExpiry)?
        .binding("builds")?;
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(Runloop::new(config)))?;
    Ok(bindings)
}
```

Enable host SDK fetch access to `https://api.runloop.ai/`. Runloop applies the
configured deny-all policy at creation. Cellar checks its rules again before
command and file operations. Keep the dedicated policy unchanged while the
Devboxes use it.

## Operation and lifetime limits

- Cellar fixes the Devbox entrypoint and specifies a provider keep-alive limit.
  Both default to five minutes. Use a blueprint without idle overrides or
  preview tunnels.
- Commands run as the blueprint user. The image helper preserves binary I/O
  through the API's text output. Its shell request is limited to 96 KiB including
  framing and quoting. File reads and command results are capped at 1 MiB or the
  caller's lower budget.
- Cellar uses the known Devbox ID for inspection and shutdown. After an uncertain
  create, it looks for matching name and binding metadata within 32 pages of 16
  results. An incomplete or ambiguous scan keeps the original reservation.
- The profile requires `LocalChecksAndExpiry` ownership. Accepted Devbox work
  can outlive a Cellar ownership change. The provider exposes a
  [maintenance backend](supervision.md) for supervised cleanup.

See the [Runloop Devbox operations](https://runloopai.github.io/api-client-ts/stable/classes/resources.devboxes.Devboxes.html)
and [Runloop network policies](https://runloop.ai/blog/network-policies-release).
