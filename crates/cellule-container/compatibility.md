<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Operation matrix

Find out which container operations each provider supports, what it needs in your
image, and how strongly it enforces ownership.

[Container guide](README.md) · [Choose a provider](README.md#choose-a-provider) · [Design](../../docs/design/containers.md)

## Check at run time

Language facades have every method, even when the provider does not support it. Ask
before you depend on an operation:

```python
from cellule import Response

async def support(ctx):
    found = await ctx.container.capabilities()
    return Response.json({
        "provider": found.provider,
        "terminals": found.exec_pty,
        "ports": "container.port.fetch" in found.operations,
    })
```

An unsupported call fails before the provider receives anything. Cellule never emulates
an operation or switches to another provider.

## Operations

| Operation | Local | unkernel | Cloudflare | Modal | Daytona | E2B | Runloop | Vercel | Controller |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Start, inspect, reconcile, destroy | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Bounded commands | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| [Files](files.md) | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| [Live processes](streams.md), terminals | Yes | Yes | Yes | No | No | No | No | No | Yes |
| [HTTP to a port](streams.md) | Yes | Bounded | Yes | No | No | No | No | No | Yes |
| Raw TCP, WebSockets | Yes | No | No | No | No | No | No | No | Yes |
| Signal, wait for exit | Yes | Yes | No | No | No | No | No | No | Yes |
| Inactivity timeout | Yes | No | No | No | No | No | No | No | No |
| Filesystem snapshots | No | No | Yes | No | No | No | No | No | No |
| [Outbound interception](streams.md#intercept-outbound-http) | Opt-in | No | No | No | No | No | No | No | Rust only |

"Local" is the [Docker and Podman engine](docker.md). "Controller" is the
[fenced controller](controller.md) with its Docker backend.

No provider offers GPUs, attached volumes, S3 mounts or Worker isolates.

## Options

| Option | Local | unkernel | Cloudflare | Modal | Daytona | E2B | Runloop | Vercel | Controller |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Custom entrypoint | Yes | Yes | Yes | Yes | No | No | No | No | No |
| `enable_internet` | Yes | No | Yes | Yes | Yes | Yes | No | Yes | No |
| `user` for a command | Yes | Name or UID | Yes | No | No | Name only | No | No | Yes |

A hosted provider also needs the host's `allow_internet` before `enable_internet` has
any effect.

## Ownership

`capabilities()` reports how the provider treats an owner that lost its cell:

| `fencing` | Provider | What happens to the old owner |
| --- | --- | --- |
| `native_cell` | Local | Its container is on its own node and is destroyed when ownership moves. |
| `local_checks_and_expiry` | Hosted providers and [unkernel](unkernel.md) | Cellule refuses its next call. The service may still finish a call that it already accepted. |
| `provider_enforced` | Controller | The controller rejects every call from it. |

Hosted providers need an explicit `Ownership::LocalChecksAndExpiry`. The stricter
`Ownership::RequireProviderFence` makes their constructors fail, so a host never gets
weaker ownership by accident.

## Limits

| Provider | Open handles per event | Lifetime |
| --- | --- | --- |
| Local | 64 | Until it is idle for too long, or ownership moves |
| unkernel | 32 per guest | Hard lifetime up to 1 hour |
| Cloudflare | 32 | Fixed at start, up to 6 hours |
| Modal | None | Fixed at start, up to 24 hours |
| Daytona | None | Fixed at start, within your organization's limit |
| E2B | None | Fixed at start, up to 1 hour |
| Runloop | None | Fixed at start, up to 48 hours |
| Vercel | None | Fixed at start, up to 45 minutes |
| Controller | `max_sessions` | Until the cell destroys it |

A handle is a process, socket, WebSocket or response stream that your event holds open.

## What the image needs

| Provider | Required in the image |
| --- | --- |
| Local | `/bin/sh`, only to signal a running process |
| unkernel | Built-in BusyBox guest |
| Cloudflare | Python 3 for files, `cat` for port readiness, `/bin/sh` for terminals |
| Modal | Python 3 for files |
| Daytona | Python 3 and a POSIX shell |
| E2B | envd 0.5.2 or later, below 1.0. Writes need `/usr/bin/tee` and `/bin/chmod`. |
| Runloop | Python 3, a POSIX shell and `/bin/sleep` |
| Vercel | Python 3 |
| Controller | `/bin/sleep`, `/bin/sh` for process signals, `/bin/busybox` for ports |
