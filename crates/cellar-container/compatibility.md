<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Provider operation matrix

[Container guide](README.md) · [E2B profile](e2b.md) · [Vercel profile](vercel.md) · [Cloudflare profile](cloudflare.md) · [Daytona profile](daytona.md) · [Modal profile](modal.md) · [Runloop profile](runloop.md)

This matrix describes implemented portable operations. Discover the actual
host-selected subset with `ctx.container.capabilities()`; a method's presence in
a language facade does not grant provider support.

| Portable operation | Native Docker / compatible Podman | E2B | Vercel | Hosted Cloudflare | Daytona | Modal | Runloop |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Capability discovery | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Running / start / destroy | Yes | Yes | Yes | Yes | Yes | Yes | Yes |
| Explicit binding reconciliation | Running snapshot; no remote journal | Recover / observe expiry / pending deletion | Recover pinned session / observe expiry / pending deletion | Recover the matching Durable Object and observe retirement | Recover the sandbox ID and observe expiry or deletion | Recover Modal ID by name and tags | Recover Devbox ID by name and metadata |
| Concurrent named sandboxes per business cell | One container per execution cell; [authenticated named children](allocations.md), bounded execution, explicit-retirement cleanup and advisory fleet placement; broader qualification pending | Host-declared bindings; no dynamic pool yet | Host-declared bindings; no dynamic pool yet | Host-declared bindings | Host-declared bindings | Host-declared bindings | Host-declared bindings |
| Custom start entrypoint | Yes | No; host template | No; host image | Yes | Host snapshot entrypoint | Yes | Fixed lifetime entrypoint |
| Bounded binary command output | Yes | Yes | Yes; image-local helper | Native Container exec | Image-local helper | Modal byte streams | Image-local helper |
| Interactive process streams | Yes | No | No | Yes; handles stay in the generation's Durable Object | No | No | No |
| Process allocation metadata | Verified namespace PID or unavailable; terminal flag | No | No | Container PID or unavailable; terminal flag | No | No | No |
| PTY allocation / resize | Yes; Docker API 1.42+ required | No; pre-effect refusal | No; pre-effect refusal | Yes; stderr merges into stdout | No | No | No |
| Container signal / monitor | Yes | No | No | No | No | No | No |
| Inactivity timeout | Yes | No; fixed lifetime | No; fixed session timeout | Gateway expiry alarm and Cloudflare inactivity policy | Fixed provider TTL | Fixed provider lifetime | Fixed Devbox lifetime |
| Binary file read/write | Yes; engine archives | Yes | Yes | Image-local Python | Toolbox downloads and image-local writes | Image-local Python | Image-local Python |
| File stat / direct-child list | Yes; bounded archive scan | Yes | Yes; helper | Image-local helper | Image-local helper | Image-local helper | Image-local helper |
| Port readiness / HTTP forwarding | Yes | No | No | Yes; readiness reads the container's listening sockets | No | No | No |
| Incremental HTTP response reads / cancellation | Yes; [stream contract](streams.md) | No | No | Yes | No | No | No |
| Outbound HTTP to declared services | Optional native `runc` helper + `with_http_interception()`; port 80 | No | No | No | No | No | No |
| Outbound HTTPS to declared services | Optional native `runc` helper + explicit TLS options and `with_https_interception()`; HTTP/1.1, per-run public CA | No | No | No | No | No | No |
| Published S3 filesystem mounts | Not implemented; separate FUSE/isolation profile required | Not implemented | Not implemented | No | No | No | No |
| Raw TCP / WebSocket forwarding | Yes | No | No | No | No | No | No |
| Synchronous running / queued lifecycle opt-ins | Yes | No | No | No | No | No | No |
| Snapshots, GPUs and volumes | Not exposed by this operation set | Not exposed | Not exposed | Filesystem snapshots and restore into a new generation (Cloudflare beta); no GPUs or volumes | No | No | No |
| Worker module / isolate invocation | Separate planned operation family | Not implemented | Not implemented | No | No | No | No |

## Configuration and guarantees

| Boundary | Native | E2B | Vercel | Hosted Cloudflare | Daytona | Modal | Runloop |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Host chooses | Engine + image | Account + template | Team/project + prepared image | Gateway + image/size | Organization + snapshot/target | Gateway + image | Blueprint + deny-all policy |
| Local capacity admission | Optional hard instance/memory budget; application and helper reservations include uncertain outcomes | Provider/account limits; no shared local pool budget | Provider/account limits; no shared local pool budget | Cloudflare account limits | Daytona account limits | Modal account limits | Runloop account limits |
| Linux prerequisites | Engine-compatible image | Secure compatible envd; coreutils for writes | Python 3 helper executable in image | Python 3 for files; `cat` and `/proc` for port readiness; `/bin/sh` for terminals | POSIX shell and Python 3 | Python 3 for files | POSIX shell and Python 3 |
| Ownership descriptor | `native_cell` | `local_checks_and_expiry` | `local_checks_and_expiry` | `local_checks_and_expiry` | `local_checks_and_expiry` | `local_checks_and_expiry` | `local_checks_and_expiry` |
| Direct strict-fence profile | Native host's cell/run checks | Constructor refuses | Constructor refuses | Constructor refuses | Constructor refuses | Constructor refuses | Constructor refuses |
| Durable identity | Native cell/run ownership | Protected resource ID + generation | Protected name + exact session ID + generation | Durable Object reservation + proof + generation | Sandbox ID + proof + generation | Modal ID + tags + generation | Devbox ID + metadata + generation |
| Auto reconnect/resume | Native lifecycle policy | Inspect the verified resource; no auto-resume | Inspect with `resume=false`; changed sessions refuse | Observe the original reservation | Inspect the exact sandbox ID | Inspect the exact sandbox ID | Inspect the exact Devbox ID |
| Filesystem durability | Separate from cell SQLite durability | Separate from cell SQLite durability | Separate from cell SQLite durability; persistence disabled | Ephemeral container disk; explicit snapshots outlive the container for Cloudflare's retention period | Ephemeral sandbox disk | Ephemeral sandbox disk | Ephemeral Devbox disk |
| Unknown mutation reply | Reconcile; no proof of rollback | Retain intent; no blind replay | Retain intent; no blind replay | Retain intent for reconciliation | Retain intent for reconciliation | Retain intent for reconciliation | Retain intent for reconciliation |

Direct cloud profiles require an explicit weaker-ownership choice. Native checks
cannot revoke remote work already accepted by a service. Fixed expiry does not
establish automatic cleanup on owner loss or node shutdown.

## Evidence is profile-specific

| Profile | Evidence | Still required |
| --- | --- | --- |
| Native portable API | Native-host peers, language integrations and separate real Docker image file/command acceptance | Broader Podman/platform and fault qualification |
| Local Cloudflare baseline | Pinned Containers `0.3.7` and Sandbox `0.12.9`; published package constructors, unchanged basic Sandbox/image routes and in-object/Worker/DO HTTP/direct RPC `execStream()` probes and real Cap'n Web binary SDK files, Node Request/Response RPC results/arguments, idle lifecycle, local HTTP/WebSocket previews, Worker/DO upgrade forwarding and the overlapping alarm regression | Complete hooks, callback-owned controls, slow-peer/remote/ownership faults and complete lifetime/upgrade qualification |
| E2B | Pinned protocol sources; native host/restart peer, explicit lifecycle observations, optional scheduled maintenance and CPython/Node/V8 fixtures | Live VM/account expiry, unattended fleet recovery, ownership takeover and stronger fencing |
| Vercel | Pinned SDK `3.9.0` protocol sources; native host/restart peer, explicit lifecycle observations, optional scheduled maintenance, actual local helper and CPython/Node/V8 fixtures | Live VM/image/account expiry, unattended fleet recovery, takeover and stronger fencing |
| Local Sandbox 1.x | Separately pinned [1.0.3 exec/Files profile](../../tools/sandbox/cloudflare-v1/README.md), matching helper/image, native PTY/stdin, published directory backups with selected crash/orphan recovery, and opt-in HTTPS routing/CA rotation | S3 mounts, remaining process/helper APIs, broader persistence/TLS/fault/resource acceptance and complete profile qualification |
| Hosted Cloudflare | Native adapter protocol peer, Wrangler dry run, local Worker/Durable Object with Docker, and a [live run](cloudflare.md#live-qualification) on a deployed account: lifecycle, buffered and terminal exec, interactive processes, ports, response streams, snapshot restore into a new generation and recovery by a replacement Cellar host | Network isolation, expiry and takeover faults, handle loss on Durable Object eviction, and fleet-scale load |
| Daytona | Management/toolbox protocol peer with the actual image-local helper, durable restart and uncertain mutation exercises | Live organization, snapshot, TTL, network policy and takeover |
| Modal | Gateway ASGI tests and native adapter protocol peer with durable restart and bounded I/O | Live deployed App, sandbox expiry and ownership takeover |
| Runloop | Devbox protocol peer with the actual image-local helper, pagination, deny-all refusal and durable restart | Live account, blueprint, egress policy, lifetime and takeover |
| Dynamic Workers | Planned target | Dedicated implementation and independent qualification |

Portable E2B/Vercel support does not establish Vercel/E2B SDK compatibility or
Cloudflare Workers/Containers/Sandbox conformance. The direct providers also
refuse the Workers lifecycle profile's required synchronous/queued opt-ins.
See the [complete delivery plan](../../docs/design/sandbox-provider-compatibility.md)
and [evidence ledger](../../docs/design/sandbox-provider-progress.md).


## Production readiness

The complete optional sandbox/container compatibility profile is **not yet
production-qualified**. This matrix reports implementation and selected evidence,
not a blanket production approval. Keep unsupported operations absent from
capability discovery and preserve their pre-effect refusal.

| Release requirement | Current boundary |
| --- | --- |
| User production targets | Elastic named sandbox allocation, no invented global lifetime, 64/256 MiB transfer qualification and 60–300 second recovery remain acceptance work; see [targets](../../docs/design/sandbox-provider-compatibility.md#production-targets-supplied-by-the-user) |
| Exact operation/version/isolation inventory | Input manifests and this matrix exist; complete release results remain open |
| Local Cloudflare APIs | Selected baseline and 1.0.3 operations pass; full Containers/Workers/Sandbox API and lifecycle qualification remains partial |
| Storage and ownership failures | Selected native restart, expiry, orphan and lost-response cases pass; broader outage/partition, physical deletion, multipart and takeover acceptance remains open |
| Runtime/resource gates | Local selected tests pass; unresolved [runtime/RPC qualification boundaries](../../docs/design/named-typed-rpc/implementation-status.md#next-implementation-boundaries), Linux/platform gates and saturation/soak remain required |
| Cloud providers | Live account, image, expiry and ownership qualification remain for the hosted profiles |
| Operations | Qualified helper/image packaging, upgrades, deployment bounds and joined shutdown across the release matrix remain required |

The [full delivery plan](../../docs/design/sandbox-provider-compatibility.md#next-feature-priorities)
and [current evidence ledger](../../docs/design/sandbox-provider-progress.md#production-acceptance-still-required)
track the remaining work without promoting partial fixtures into full conformance.
