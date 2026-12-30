<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Sandbox

Run a tool inside a cell's container, and return its exit code and output.

[Processes, ports and streams](../../crates/cellule-container/streams.md) · [Files](../../crates/cellule-container/files.md) · [Local engine guide](../../crates/cellule-container/docker.md)

```mermaid
sequenceDiagram
    participant U as curl
    participant S as Sandbox cell
    participant C as Container
    U->>S: POST /sandboxes/alice/exec
    S->>C: Run /app/server --tool
    C-->>S: Output and exit code
    S-->>U: JSON result
```

## Run it

This example uses the [native-container](../native-container/README.md) project. Its
page covers Docker setup:

```sh
cargo run -p cellule --bin cellule --locked -- \
  dev examples/native-container/project.json
```

## Try it

When it prints `ready`, run the tool from a second terminal. The order of the JSON keys
can differ:

```sh
curl -sS -w '\n' -X POST http://127.0.0.1:9876/sandboxes/alice/exec
# {"exit_code":0,"stdout":"{\"tool\":\"native-rust\",\"ok\":true}\n","stderr":""}

# Only POST runs it.
curl -sS -w '\n%{http_code}\n' http://127.0.0.1:9876/sandboxes/alice/exec
# use POST
# 405
```

## The key code

The cell starts one process and collects its output, from
[main.rs](../native-container/main.rs):

```rust
let output = container
    .exec(
        &context,
        ExecOptions {
            cmd: vec!["/app/server".into(), "--tool".into()],
            ..Default::default()
        },
    )
    .await?
    .output(&context, 4096)
    .await?;
```

## How it works

- `cmd` is a list of arguments, not a shell line. The command is fixed, so a caller
  cannot choose what runs.
- `output` collects at most 4096 bytes, and fails if the tool writes more.
- A nonzero `exit_code` is a normal result. An error means that Cellule does not know how
  the command ended, and it never runs the command again.

## Adapt it

| To | Use |
| --- | --- |
| Follow a long command as it runs | `read_stdout` and `write` on the process, as [streams](../../crates/cellule-container/streams.md) shows |
| Pass files in and out | `write_file` and `read_file`, from the [files guide](../../crates/cellule-container/files.md) |
| Run code that you do not trust | The `runsc` runtime, and no internet access. Read the [security notes](../../crates/cellule-container/docker.md#security) first. |
| Give each job its own sandbox | [Named sandboxes](../../crates/cellule-container/allocations.md) |
| Write the cell in Python or TypeScript | `exec_output` or `execOutput`, from the [container guide](../../crates/cellule-container/README.md#use-it) |
