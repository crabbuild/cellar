<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Local Fleet discovery trials

The [ordinary Fleet controller](../discovery_local.py) starts one [agent](main.rs)
per process. Choose a new output file outside the checkout on a private scratch volume.

## Compare ordinary Fleet modes

```sh
cargo build --locked -p cellule --example discovery-agent
python3 tools/multi-raft/discovery_local.py --nodes 4 --callers 2 --output "$HOME/Workspace/fleet-local.json"
python3 tools/multi-raft/discovery_evidence.py "$HOME/Workspace/fleet-local.json"
```

Active Foca and targeted-only trials share a generated RPC schedule. Repeat with
`--targeted-first` to reverse their order. The seed controls caller scheduling.
TLS keys, sessions and SDK rotation offsets are fresh in every run.

The [verifier](../discovery_evidence.py) matches handler receipts across drain,
gossip suspension, one-caller and whole-directory refusal, a hot provider,
a process pause and same-name replacement. A separate request loses its
reply after handler entry and must remain ambiguous without replay.

- Add `--calls 64 --burst 16` with one caller to compare the serial `hot`
  window with four waves of concurrent calls to the same provider. Compare
  `reads_per_success` and `latency_us` in both windows. Use a divisor of
  the call count with at most 16 calls per caller and 32 across all callers.

- Use `--network-faults` to delay, drop and resume inbound gossip connections
  at one provider through a [loopback relay](../discovery_relay.py). It passes
  opaque TLS bytes. Application sockets stay connected directly.

- Use `--rustfs` with RustFS on PATH for a fresh loopback server per mode.
  The [HTTP meter](../discovery_store.py) checks directory reads against adapter
  attempts and successful publication writes against retained versions and bytes.
  Totals include background work. Process RSS and TCP descriptors (with
  `lsof`) are point samples.

## Check managed recovery

Run the [managed controls](../discovery_managed.py) with the same external
output convention and RustFS installed. They check catalog connections and
generated RPC across scale changes, RF3 repair and storage faults.

```sh
python3 tools/multi-raft/discovery_managed.py --output "$HOME/Workspace/managed-local.json"
```

Use `--hybrid-load` separately on a dedicated host with the
[optimized workflow profile](../../../.github/workflows/discovery-scale.yml).
It applies the [existing gates](../discovery_scale.py) to the full matrix of
shared reads and batched heartbeats. Local results cover one machine.
