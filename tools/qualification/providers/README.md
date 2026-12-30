<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Provider request contracts

Every request that Cellule sends to a container provider, one per line, so that a protocol
change shows up in review.

[Providers](../../../crates/cellule-container/README.md#choose-a-provider) · [Recorder](../provider_contract.rs) · [Operation matrix](../../../crates/cellule-container/compatibility.md)

```mermaid
flowchart LR
    T["Provider test"] --> C["Cellule provider"]
    C --> P["Local stand-in for the service"]
    P --> R["Recorder removes IDs and values"]
    R --> D["Compare with the .jsonl file"]
```

The tests need no cloud account. They fail on a request that is missing, new or changed,
and on any route that the recorder does not know.

One line looks like this:

```json
{"body": null, "headers": ["accept", "authorization", "content-type"], "method": "GET", "path": "/v1/devboxes/:id", "query": []}
```

## Run the checks

```sh
cargo nextest run --locked -p cellule --test native_containers --test-threads=1 \
  native_containers_preserve_ownership_proofs_exec_streams_and_ports
cargo nextest run --locked -p cellule-container --lib --test-threads=1 \
  -E 'test(custody_volume_checkpoint_holds_the_binding_until_release) | test(engine_inventory_contract)'
cargo nextest run --locked -p cellule-container \
  --test hosted_providers --test e2b --test vercel --test-threads=1
```

| File | Covers |
| --- | --- |
| `docker-native.jsonl` | The local engine: images, containers, commands, terminals, ports and cleanup |
| `docker-controller.jsonl` | The fenced controller: start, workspace checkpoint, cleanup |
| `engine-inventory.jsonl` | How the controller finds its own containers and volumes |
| `cloudflare.jsonl`, `modal.jsonl` | Calls to your gateways |
| `daytona.jsonl`, `e2b.jsonl`, `runloop.jsonl`, `vercel.jsonl` | Calls to the vendor APIs |

To run the two inventory reads against a real Docker or Podman socket, name it. The test
sends no other request, and expects no Cellule test containers on that engine:

```sh
CELLULE_PROVIDER_ENGINE_SOCKET=/var/run/docker.sock \
  cargo nextest run --locked -p cellule-container --lib --test-threads=1 engine_inventory_contract
```

## Change a request

1. For a new endpoint, add its route to the list in
   [provider_contract.rs](../provider_contract.rs).
2. Create an empty directory, and set `CELLULE_PROVIDER_RECORD_DIR` to its absolute path.
3. Run the checks again with `--no-fail-fast`. Each one writes what it saw there.
4. Review the difference, and copy only the files that you meant to change.
5. Unset the variable, and run the checks once more.

Use made-up inputs only. The recorder drops header values, command text, payloads and
environment values, but it keeps field names and policy values such as resource limits.

## What a match does not prove

- The stand-ins are written by Cellule. A match does not prove that the real service
  accepts the request.
- Order, timing and repeats are ignored.
- These files are not a script to replay. After a lost reply, the outcome stays unknown
  until Cellule checks the provider.
