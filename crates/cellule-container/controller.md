<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Fenced controller

Run containers for cells in a [shared Raft group](../../docs/design/multi-raft/primitives.md),
behind a controller that rejects every owner that lost the group.

Status: **Experimental** · [Operation matrix](compatibility.md) · [Controller](../cellule/application/container_controller/mod.rs) · [Docker backend](controller/docker/mod.rs) · [Tests](../../tools/multi-raft/README.md)

```mermaid
sequenceDiagram
    participant O as Old leader
    participant N as New leader
    participant C as Controller
    participant D as Docker Engine
    N->>C: Claim 8
    Note over C: Save the claim
    C->>D: Close the old leader's sessions
    C-->>N: Active
    O->>C: Command under claim 7
    C-->>O: Refused
    N->>C: Command under claim 8
    Note over C: Save the operation
    C->>D: Run it once
    C-->>N: Saved result
```

"Experimental" means that Cellule ships this as a library. There is no packaged daemon,
and you must test host loss and recovery in your own environment.

## When to choose it

| Your cells | Use |
| --- | --- |
| Each cell has one owner node (the default) | The [local engine](docker.md) |
| Cells share a Raft group, through `RaftClass` | This controller |

A shared group can change leaders while the container keeps running. The controller runs
outside the group and decides which leader may use the container.

## Set it up

1. Create the controller once, on a trusted host that has the Docker socket:

   ```rust
   use cellule::{
       asyncrt::ExecutionDomain,
       sdk::containers::{
           ExecutionController, ExecutionControllerBackend as _, ExecutionControllerLimits,
           ExecutionControllerOptions,
       },
   };
   use cellule_container::controller::docker::{DockerBackend, DockerHistoryFence, DockerOptions};
   use std::sync::Arc;

   async fn create(
       domain: Arc<ExecutionDomain>,
       docker: DockerOptions,
       fence: Arc<dyn DockerHistoryFence>,
       recovery_secret: [u8; 32],
   ) -> anyhow::Result<Arc<ExecutionController>> {
       let backend = DockerBackend::create(domain.clone(), docker, fence).await?;
       let options = ExecutionControllerOptions {
           directory: "/srv/cellule-controller".into(),
           controller_id: [0; 16], // `create` generates the ID.
           backend: backend.identity(),
           limits: ExecutionControllerLimits::default(),
       };
       ExecutionController::create(domain, options, backend, recovery_secret).await
   }
   ```

2. Save `controller.options()` outside that directory. After a restart, pass it to
   `DockerBackend::open` and `ExecutionController::open`.
3. Register the class. Cell code then calls `context.container()` as usual:

   ```rust,ignore
   let provider = Arc::new(ControllerProvider::new(controller)?);
   let limits = Limits { max_body_bytes: 4096 };
   let adapter = Arc::new(NativeContainerAdapter::new(provider, limits)?);
   let class = RaftClass::new("Worker", 1, schema_digest)?
       .json_cell_rpc("Run", method_digest)?
       .container_adapter(adapter)?;
   ```

4. Pass the same provider to `Supervision::register_fenced` for
   [scheduled cleanup](supervision.md).

> Never create a new store to clear an error. The old store is the only record of what
> may still be running.

## Docker options

| Option | Meaning |
| --- | --- |
| `directory`, `socket` | Absolute paths of the backend's journal and the Docker socket |
| `binding`, `owner` | The slot name, and a unique ID of 32 hex digits |
| `image` | The `sha256:` ID of an image that is already on the engine. Cellule never pulls it. |
| `memory_bytes`, `nano_cpus`, `pids` | Limits for each container |
| `max_resources`, `max_operations`, `max_inflight`, `max_sessions` | Admission limits. A full controller refuses new work. |
| `max_body_bytes`, `max_operation_ms` | Up to 64 KiB and 60 seconds for each call |
| `outbound` | Optional HTTP and HTTPS [interception](streams.md#intercept-outbound-http) |
| `custody` | Optional [volume checkpoints](#checkpoint-a-workspace) |

## How it differs from the local engine

- The container idles, and your commands run with `exec`. There is no custom entrypoint
  and no inactivity timeout.
- It has no network, apart from the routes that you intercept.
- Its root filesystem is read-only. Write to `/workspace`, a volume on that engine.
- A new leader closes the old leader's streams, and processes keep running. Replacing
  the container or reopening the controller stops them.

## When something fails

| Situation | Result |
| --- | --- |
| An old leader calls | Refused, before Docker sees anything |
| A reply is lost | The saved result is returned for the same operation. Nothing runs twice. |
| An outcome stays unknown | Changes to that container are refused until reconciliation settles it |
| The store is missing or damaged, or the Docker daemon changed | The controller refuses to open |
| Limits are reached | New work is refused. Cellule never deletes old receipts to make room. |

`OperationRefused` proves that nothing happened. Treat any other error as unknown.

## Put it on another host

`controller::remote` carries the same protocol over TLS 1.3 with client certificates.

| Side | Call |
| --- | --- |
| Controller host | `ControllerServer::bind(domain, controller, options, tls)` |
| Cellule node | `RemoteController::new(domain, options, identity, limits, tls)`, then `ControllerProvider::from_endpoint` |

- Each `Permission` lets one client certificate use one cluster and namespace.
- The client pins the server's certificate and the controller's identity.
- A broken connection means an unknown outcome. The client never retries on its own.

## Protect the data

- Keep both stores on disks that Raft voters do not use.
- Raft does not replicate `/workspace`. If the engine is lost, so is the volume, unless
  you checkpointed it.
- After a disaster, `recover_history` moves cells to a restored group. Your
  `DockerHistoryFence` must first prove that the old hosts can never act again. There is
  no default.

### Checkpoint a workspace

Run `controller::volume::CustodyServer` as a separate process, and set `custody`. While
the controller is offline, Docker then refuses to attach these volumes.

| `DockerBackend` method | Use |
| --- | --- |
| `checkpoint_volume` | Stop the cell's processes and save the volume to object storage |
| `release_volume`, `abandon_volume_checkpoint` | Let work continue after a saved or failed checkpoint |
| `restore_volume` | Install a checkpoint for a cell that has not started a container |
| `activate_restored_volume`, `abandon_volume_restore` | Allow the first start, or discard the restore |

Retry with the same operation ID until the status is final. A checkpoint is not tied to
the cell's own recovery point, so files and SQLite can come from different moments.

## Sandboxes in shared groups

Call `sandbox_catalog()` on the parent class. Register a second class with the adapter
and `sandbox_execution()`. [Named sandboxes](allocations.md) then work as usual, except
that `request_erasure` is refused.
