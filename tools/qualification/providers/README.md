<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Provider request contracts

These manifests describe the requests that Cellar actually sends to the
local HTTP and Unix socket peers used by the provider tests. Each line is
one distinct normalized request. A missing shape, new shape, unknown route or
changed policy fails qualification. No capture hook runs in production.

| Profile | Scenario |
| --- | --- |
| `docker-controller` | Start a bounded scaffold, checkpoint its workspace, fence and resume it, then delete the resource and volume |
| `docker-native` | Native ownership, image loading, container setup, exec, terminal, port and cleanup operations |
| `engine-inventory` | Owner-filtered container and volume discovery |
| `cloudflare` | Gateway lifecycle, bounded execution, port readiness and snapshot creation |
| `modal`, `daytona`, `runloop` | Hosted lifecycle, files, bounded execution and recovery |
| `e2b`, `vercel` | Control and session APIs, files, process I/O and recovery |

The recorder replaces resource IDs with route parameters. It keeps method,
query names, header names, JSON field types and selected policy values, such as
privilege flags, resource limits and network access. It omits header values,
command text, payload strings and environment values. The peers validate the
actual credentials, ownership proofs and protocol framing in memory. Use
synthetic inputs only. Review field names and policy values before committing.

The set comparison ignores order, timing and identical repeats. The individual
tests still check operation counts and reconciliation. A lost create or delete
reply leaves the outcome unknown until the provider state is observed. Never
use these manifests as a list of mutations to replay.

## Run locally

From the repository root, with the normal SDK test prerequisites installed,
run the scenarios serially. They require no hosted provider accounts.

```sh
cargo nextest run --locked -p cellar-main --test native_containers --test-threads=1 native_containers_preserve_ownership_proofs_exec_streams_and_ports
cargo nextest run --locked -p cellar-container --lib --test-threads=1 -E 'test(custody_volume_checkpoint_holds_the_binding_until_release) | test(engine_inventory_contract)'
cargo nextest run --locked -p cellar-container --test hosted_providers --test e2b --test vercel --test-threads=1
```

## Check an Engine socket

The [Linux qualification workflow](../../../.github/workflows/container-runtime.yml)
also checks the two controller inventory reads against Docker. To exercise a
disposable Docker or Podman compatibility endpoint locally, set its explicit
Unix socket for this one test.

```sh
CELLAR_PROVIDER_ENGINE_SOCKET=/var/run/docker.sock \
  cargo nextest run --locked -p cellar-container --lib --test-threads=1 engine_inventory_contract
```

The optional check accepts only two bounded GETs with the fixture owner label
and requires empty inventories. It never discovers a daemon or forwards a
mutation. It tests inventory compatibility only. The remaining observations
come from synthetic peers. Production image, runtime, network and hosted API
compatibility require their own live qualification.

## Review a protocol change

Set `CELLAR_PROVIDER_RECORD_DIR` to a new empty scratch directory and rerun
the affected scenarios with `--no-fail-fast`. Each writes its observed JSONL
there exactly once and still compares against the checked-in file. Review the diff and the
owning behavior test. For an intentional new endpoint, extend the explicit
route templates in [the normalizer](../provider_contract.rs) first. Replace
only reviewed files, unset the variable and rerun the scenarios.
