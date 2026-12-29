<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Mounted cell filesystem

Purpose: Let ordinary programs in a cell's container open the cell's files through an operating system mount.

Status: **Proposed** · Builds on the [cell filesystem](filesystem.md) and [containers](containers.md)

None of this exists. Cellule has no FUSE code, and a container has no option that
attaches the cell's files.

## The problem

`context.fs()` is an SDK call, so `python analyze.py` in a container cannot use it.
The application has to copy files in, run the program, and copy the results out.
Those copies are outside the cell's transaction, and a crash can leave them half
done.

## The idea

A service on the host mounts one cell's filesystem at `/workspace` in that cell's
container. Each file operation of a program becomes a fresh, checked operation on
the cell:

```mermaid
sequenceDiagram
    participant P as Program
    participant K as Linux kernel
    participant M as Mount service
    participant C as Owning cell
    participant D as Durability proof
    P->>K: Write /workspace/report.md
    K->>M: FUSE request
    Note over M: Check the session, owner and activation
    M->>C: File change and receipt in one transaction
    C->>D: Wait
    D-->>C: Proven
    C-->>M: Result
    M-->>K: Reply once
    K-->>P: Write succeeded
```

- The service calls the cell filesystem. It never opens the SQLite file, which
  stays outside the mount.
- A program's write returns only after the durability proof, like a reply from the
  cell.
- A container sees the files of its own cell and no other.
- `context.fs()` never depends on the mount, and enabling one does not enable the
  other.

After a crash or a move to another node the files return. The container, its
processes and its open files do not.

## Risks

| Risk | Proposed answer |
| --- | --- |
| **Deadlock.** A handler waits for a command, while the command's file request waits for the same cell. | Refuse to start a command inside a transaction, and reserve capacity for mount requests. |
| **Stale authority.** A program keeps writing after its cell moves. | Tie each session to one ownership epoch and activation. Refuse its requests when either ends, and stop the container. |
| **Lost replies.** A repeated request applies a change twice. | Save a receipt for each session and request number. Refuse any request that has lost its receipt. |
| **Slow programs.** Each small write waits for a proof. | Measure real tools first. Publish a command's output in one step if it is too slow. |
| **Stale reads.** The kernel caches data that the cell has replaced. | Start without kernel caching or shared memory maps. |
| **Privileges.** A mount needs rights that a container must not have. | Keep the FUSE device and mount rights in the host service. Mount with `nodev`, `nosuid` and `noexec`. |
| **Interrupted commands.** A killed program leaves partial files. | Record the command as interrupted. Never rerun it without a decision from the application. |

## Open questions

1. How does an application attach the filesystem: a field in the container's start
   options, or a separate execution API?
2. Which user and group IDs does a program see, and how do they map to the cell's
   single logical owner?
3. How long may a mount keep its cell in memory, and who renews that?
4. How long must request receipts last?
5. Does the mount service run inside the node, or as a helper process with fewer
   rights?
6. Which FUSE library fits? [fuser](https://github.com/cberner/fuser) is the first
   candidate.
7. Which hosts qualify? The service and the container engine must share one Linux
   host, so macOS needs a virtual machine.

## Use these instead

| You want to | Use |
| --- | --- |
| Read and write files from a handler | The [cell filesystem](../../crates/cellule/application/filesystem/README.md) |
| Give an agent safe file tools without a shell | The [filesystem agent example](../../examples/filesystem-agent/README.md) |
| Move files in and out of a container | [Container files](../../crates/cellule-container/files.md) |
