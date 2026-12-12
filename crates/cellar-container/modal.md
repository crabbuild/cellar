<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Modal sandbox provider

`modal::Modal` runs portable Linux sandbox operations through an authenticated
[Modal gateway](../../examples/modal-sandbox-gateway/README.md). It supports
lifecycle, durable reconciliation, bounded binary stdout and stderr, and file
read, write, stat and direct-child listing.

```rust,no_run
use cellar_container::{modal::{Config, Modal}, Bindings, Ownership};
use std::sync::Arc;

fn configure(endpoint: &str, secret: String) -> anyhow::Result<Bindings> {
    let config = Config::new(endpoint, "build-fleet", secret, "cellar-modal-python-v1",
        Ownership::LocalChecksAndExpiry)?
        .binding("builds")?;
    let mut bindings = Bindings::default();
    bindings.insert("builds", Arc::new(Modal::new(config)))?;
    Ok(bindings)
}
```

Enable host SDK fetch access to the HTTPS gateway URL. Keep the gateway
profile and deployment available while its Cellar bindings remain active.
The image needs Python 3 for file operations. Each operation has a 1 MiB
payload limit in addition to the host's byte limit.

Modal Sandboxes use blocked outbound networking by default in this profile.
Internet access requires opt-in in the host configuration, the gateway and the
start request. Modal enforces the sandbox lifetime, which defaults to five minutes.
Each command has its own execution deadline. If output exceeds the limit the
gateway stops collecting it and the Modal execution deadline still applies.

The gateway reserves each generated name in a Modal Dict before creating the
sandbox. It uses the original sandbox ID and binding tags for subsequent
operations. After a lost create reply, a surviving sandbox can be recovered
by name and tags. If neither the gateway record nor Modal can provide identity
evidence, Cellar retains the unresolved journal entry. Reconciliation never
re-creates a missing sandbox.

The profile requires `LocalChecksAndExpiry` ownership. Work already accepted by
Modal can outlive a Cellar ownership change. The provider exposes a
[maintenance backend](supervision.md) for supervised cleanup.

See [Modal Sandboxes](https://modal.com/docs/guide/sandboxes) and the
[provider matrix](compatibility.md).
