<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Local Fleet discovery trials

The [ordinary Fleet controller](../discovery_local.py) starts one [agent](main.rs)
per process. Choose a new output file outside the checkout on a private scratch volume.

```sh
cargo build --locked -p cellule --example discovery-agent
python3 tools/multi-raft/discovery_local.py --nodes 4 --callers 2 --output "$HOME/Workspace/fleet-local.json"
python3 tools/multi-raft/discovery_evidence.py "$HOME/Workspace/fleet-local.json"
```

Active Foca and targeted-only trials share a generated RPC schedule. The
[verifier](../discovery_evidence.py) reconciles caller results with handler receipts
across drain, gossip suspension, directory refusal, crash and replacement.
Loopback TLS and the shared development store exercise one machine. Adapter
counts include background work and cannot establish provider cost.
