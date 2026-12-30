<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Write a provider

Add a container backend that Cellule does not ship. Rust, Python and TypeScript code
then uses it through the same API.

[Container guide](README.md) · [Named slots and recovery](bindings.md) · [Scheduled cleanup](supervision.md) · [Code](lib.rs)

```mermaid
sequenceDiagram
    participant A as Application
    participant S as Session
    participant P as Your provider
    participant R as Remote service
    A->>S: exec_output
    Note over S: Check input, limits and ownership
    Note over S: Wait until earlier writes are durable
    S->>P: execute
    P->>R: Bounded request
    R-->>P: Reply
    P-->>S: JSON value
    Note over S: Check ownership and the result again
    S-->>A: Output
```

Cellule's `Session` does the checks around every call. Your provider does the work
between them.

## Implement two traits

`Provider` describes the backend. `ProviderSession` runs operations for one event:

```rust
use cellule::sdk::Context;
use cellule_container::{
    Adapter, Environment, Fencing, Limits, Operation, Provider, ProviderFuture, ProviderSession,
    Validation,
};
use serde_json::{json, Value};
use std::sync::Arc;

struct Status;
struct StatusSession;

impl Provider for Status {
    fn name(&self) -> &str { "status" }
    fn environment(&self) -> Environment { Environment::Linux }
    fn fencing(&self) -> Fencing { Fencing::LocalChecksAndExpiry }
    fn operations(&self) -> &[Operation] { &[Operation::Running] }
    fn open(&self) -> Box<dyn ProviderSession> { Box::new(StatusSession) }
}

impl ProviderSession for StatusSession {
    fn execute<'a>(
        &'a self,
        _context: &'a Context,
        operation: Operation,
        _input: Value,
        _limits: &'a Limits,
    ) -> ProviderFuture<'a> {
        Box::pin(async move {
            match operation {
                Operation::Running => Ok(json!(false)),
                _ => Err(Validation.into()),
            }
        })
    }
}

let adapter = Adapter::new(Arc::new(Status));
```

Override the optional methods that apply to your backend:

| Method | Purpose |
| --- | --- |
| `binding_name` | The slot name. Cellule then locks the slot around `start`, `destroy` and `reconcile`. |
| `maintenance_backend` | Support for [scheduled cleanup](supervision.md) |
| `max_resources`, `max_body_bytes`, `exec_pty` | Limits that `capabilities()` reports |
| `synchronous_running`, `running_snapshot` | An immediate running state, without I/O |
| `queued_lifecycle`, `preflight` | Accept a control call first and run it later |

`open` and all descriptive methods must not do I/O.

## Responsibilities

| Concern | Your provider must |
| --- | --- |
| Capabilities | Advertise only operations that work completely |
| Ownership | Tag each resource with its cell, slot and request. Check the tags before every call. |
| Recovery | Save its intent in the [journal](bindings.md#use-the-journal-in-your-own-provider) before a create. Never repeat a create with an unknown outcome. |
| Isolation | Take the image, limits and network policy from the host. Refuse an unsupported security option before it allocates anything. |
| Bounds | Apply `Limits` to every body and listing. Drain stdout and stderr together. |
| Ports | Reach only the requested port. Return redirects without following them. |
| Cancellation | Stop I/O and close streams when its future or session is dropped |
| Errors | Return `Validation` only when the backend had no effect. Any other error means that the outcome is unknown. |
| Retention | Call `BindingJournal::check_retention` before work and `activity` after a successful command or file call |

Cellule's checks cannot stop a request that a remote service has accepted. If the
service cannot reject an old owner itself, report `LocalChecksAndExpiry` and make the
host accept that explicitly.

## Wire reference

Language facades send each operation to `Session` as a name, a JSON object and limits.
Use this reference to build a facade or to test a provider.

| Convention | Encoding |
| --- | --- |
| Binary data | Padded base64 |
| `env`, `labels`, `headers` | Arrays of string pairs |
| IDs and generations | Opaque strings |
| No result | `null` |
| Ports, signals, timeouts | 1 to 65535, 1 to 64, and up to 86,400,000 milliseconds |
| Slot | Optional `binding` in a guest's input. The host removes it before your provider runs. |

### Lifecycle

| Operation | Input | Result |
| --- | --- | --- |
| `container.start` | `{options: {entrypoint, env, enable_internet, labels, snapshot}}` | Run ID |
| `container.running`, `.monitor`, `.destroy` | `{}` | Boolean, exit code, `null` |
| `container.reconcile` | `{}` | `{state, generation}` |
| `container.signal` | `{signal}` | `null` |
| `container.set_inactivity_timeout` | `{timeout_ms}` | `null` |
| `container.snapshot` | `{name}`, optional | `{id, size, name}` |
| `container.intercept_outbound_http` | `{target, service}` | `null` |
| `container.intercept_outbound_https` | The same, with a required target | `null` |

### Processes and files

| Operation | Input | Result |
| --- | --- | --- |
| `container.exec_output` | `{options, max_bytes}` | `{exit_code, stdout, stderr}` |
| `container.exec` | `{options: {cmd, env, cwd, user, combined, pty}}` | Process ID |
| `container.exec.read_stdout`, `.read_stderr` | `{id}` | Chunk. An empty chunk is the end. |
| `container.exec.write`, `.close_stdin` | `{id, data}`, `{id}` | `null` |
| `container.exec.wait`, `.info` | `{id}` | Exit code, `{pid, is_pty}` |
| `container.exec.kill`, `.resize` | `{id, signal}`, `{id, cols, rows}` | `null` |
| `container.file.read` | `{path, max_bytes}` | Bytes |
| `container.file.write` | `{path, data, mode}` | `null` |
| `container.file.stat` | `{path}` | `{name, kind, size, mode, modified_ms, link_target}` |
| `container.file.list` | `{path, max_bytes, max_entries}` | Array of the same objects |

### Ports and sockets

| Operation | Input | Result |
| --- | --- | --- |
| `container.port.wait_ready` | `{port, timeout_ms}` | `null` |
| `container.port.fetch` | `{port, request: {url, method, headers, body}}` | `{status, headers, body}` |
| `container.port.fetch_stream` | The same | Also `stream`: a response ID, or `null` when the body is complete |
| `container.response.read`, `.cancel` | `{id}` | `{done, body}`, `null` |
| `container.port.connect` | `{port}` | Socket ID |
| `container.socket.read`, `.write` | `{id}`, `{id, data}` | Chunk, where empty is the end. `null`. |
| `container.socket.close_write`, `.close` | `{id}` | `null` |
| `container.port.connect_websocket` | `{port, url, headers}` | `{upgraded: true, id, protocol, headers}` or `{upgraded: false, response}` |
| `container.websocket.receive` | `{id}` | An object whose `type` is `open`, `text`, `binary` or `close` |
| `container.websocket.send_text`, `.send_binary` | `{id, text}`, `{id, data}` | `null` |
| `container.websocket.close` | `{id, code, reason}` | `null` |
| `container.release` | `{id}` | `null`. Releases a handle. |
