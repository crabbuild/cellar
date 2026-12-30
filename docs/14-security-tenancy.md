<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Security and tenancy

Know which checks Cellule makes, which ones you must add, and how to keep tenants apart.

```mermaid
flowchart LR
    C["Clients"] --> P["Your proxy, TLS"]
    P --> L["Public listener"]
    L --> H["Your handler: who is calling, and may they?"]
    H --> K["Cells"]
    O["Operators"] --> I["Internal listener, private network"]
    N["Other nodes"] -->|signed| I
    I --> K
    K --> B["Object store"]
```

Cellule decides **where** a cell runs. Your code decides **who** may use it.

| Boundary | Cellule checks | You provide |
| --- | --- | --- |
| Client to application | Size, concurrency and time limits | TLS, authentication and authorization |
| Handler to cell | One owner at a time, and reserved classes refused | Permission to use this cell |
| Node to node | Signature, target, age, replay and protocol version | A private or encrypted network |
| Operator to node | Nothing on most routes | Network access to the internal listener |
| Node to bucket | Conditional writes for ownership | Credentials, encryption, retention and backups |
| Your code to the host | Nothing. It runs in the same process | Trust in your code and its dependencies |

## Keep the internal listener private

**Several internal routes need no credentials.** Anyone who can reach the port can use
them:

| Route | What it allows |
| --- | --- |
| `GET /state` | Read cell names, load and ownership |
| `POST /reload`, `POST /rebalance/pause` | Change which deployment runs, or stop balancing |
| `POST /shutdown` | Stop the node |

- Bind `--internal-listen` to a private address, and let only peers and operators through
  your firewall.
- Never route the port through a public load balancer or an application proxy.
- Cellule refuses a public IP address in `--advertise` unless you add
  `--unsafe-public-advertise`. It only warns when a name resolves to a public address, so
  check where a name points from each peer.

The remaining routes carry cell data, commits and management calls between nodes.
Operator calls such as `/do/<scope>` and `/evict/<scope>` use them too. Each request is
signed with a key that the fleet shares:

| Property | Behavior |
| --- | --- |
| Key | One per fleet. The first node creates it in the bucket, at `fleet/peer-auth.json` |
| Signature covers | Method, path, query, body, source, target and time |
| Refused | A bad or old signature (401), a replay or another target (409), another protocol version (426) |
| Clocks | Signatures expire after 30 seconds, so synchronize the clocks of all nodes |

Signing does not encrypt. Use a private network, or a proxy or overlay that encrypts
peer traffic.

**Bucket access is fleet access.** Whoever can read the fleet's prefix can read every
cell and sign as any node. You cannot revoke one node alone.

## Put a proxy in front of the public listener

| Task | Why it is yours |
| --- | --- |
| Terminate TLS | Cellule serves plain HTTP |
| Replace `X-Forwarded-Host` and `X-Forwarded-Proto` | Cellule ignores them unless you set `--trust-forwarded-headers`. Set it only when the proxy overwrites both, because a client can send them too |
| Remove `traceparent` from untrusted clients | A client could otherwise join your traces or switch off their sampling |
| Limit request rates for each client | Cellule's limits apply to a node, an application or a cell, not to a caller |

## Authorize before you name a cell

Cell names are addresses, not secrets. Take the tenant from a verified credential, compare
it with the request, then build the name:

```rust
let allowed = identities
    .get(token)
    .and_then(|v| v.as_str())
    .ok_or_else(|| support::reject(401, "invalid token"))?;
if allowed != tenant {
    return Err(support::reject(403, "token belongs to another tenant"));
}
// Include the authenticated tenant in the durable business identity.
let entity = format!("{tenant}:{account}");
Ok(Output::Http(
    context
        .namespace("ACCOUNTS")?
        .get_by_name(&entity)
        .fetch(context, request)
        .await?,
))
```

The [full example](../examples/multi-tenant/main.rs) uses local teaching tokens. Verify
real claims in production. [Cell modeling](04-cell-modeling.md) explains how to build
names that cannot collide.

Authorize these too, because each one reaches a cell in its own way:

- WebSocket upgrades. Check again when a permission ends while the socket is open.
- Queue messages, events and workflow inputs that carry a tenant name.
- RPC methods that another application in the fleet can call.

## Choose how strongly to separate tenants

| You need | Use | What tenants still share |
| --- | --- | --- |
| Separate data | The tenant in every cell name | Processes, credentials, bucket and capacity |
| Separate capacity, credentials or failures | One fleet for each tenant group, with its own prefix and credentials | Whatever your platform shares |
| To run a tenant's own code | A separate [container or sandbox](design/containers.md), with no fleet credentials | What that sandbox allows |

Use credentials that are limited to one prefix. A prefix alone separates names, not
access.

**Cellule is not a sandbox.** Cells, loaded workers, facets and embedded Python or V8 code
run in the node's process, with its files, network and environment. A resource limit stops
accidents, not attackers.

## Keep secrets out of the package

`plain_text` bindings are stored unencrypted in the bucket, and native projects have no
secret binding. Read secrets at startup and hand them to the application:

```rust
fn main() -> Result<()> {
    let config = Arc::new(AppConfig::from_env()?); // FLEETCARE_TOKEN, checked once
    let graph = fleetcare::deployment::graph(&config);
    Host::local(graph)
        .register(SCRIPT, VERSION, move || {
            fleetcare::application(config.clone())
        })?
        .run()
}
```

See [fleetcare](../examples/fleetcare/src/config.rs) for the checks. For local work,
`cellule dev` fills text bindings from `.dev.vars`, or from `.env` and `.env.local`. Keep
those files out of Git.

| Secret | Who needs it | Rotate by |
| --- | --- | --- |
| Object-store credentials | Every node, and operators who run commands on the fleet | Restarting one node first, then the others. A machine role refreshes by itself |
| Application secrets | The executable | A restart with the new value |
| Management tokens | The console process, and the people who use it | [Changing its configuration](../crates/cellule-admin/README.md) and restarting it |

## Protect data and outbound calls

- **At rest:** Cellule does not encrypt. Turn on encryption for the bucket and for node
  disks. A node's disk also holds the commits of other nodes' cells.
- **In the bucket:** never edit or delete fleet objects by hand while nodes run. That
  bypasses ownership and can lose data.
- **Outbound requests:** Cellule does not filter destinations. Check URLs that come from
  users against an allowlist, and block internal addresses in your network. Only a worker
  that you load can be cut off, with [`Outbound::Deny`](../examples/facets/README.md#adapt-it).
- **Error replies:** an error that your root handler returns becomes a 500 reply that says
  only `Worker failed`, and the node logs it. `--expose-errors` adds the error text and
  its causes, so use it only in development.
- **Logs and traces:** they can contain cell names and URLs. Restrict who reads them.

## Give people narrow access

Operators do not need the bucket or the internal listener for daily work. The
[management console](design/management-console.md) authenticates each person, grants
permissions for each fleet, and records every change before it sends it.

## Limits

- Cellule has no user accounts, sessions or per-tenant quotas.
- The peer key has no rotation command, and it identifies the fleet, not a person.
- A signed request proves which fleet sent it. It does not carry the end user's identity,
  so pass that in your own message when a cell needs it.

## Code map

| Concern | Source |
| --- | --- |
| Peer signatures and replay checks | [auth.rs](../crates/cellule/fleet/peer/auth.rs) |
| Listeners and advertised addresses | [listeners.rs](../crates/cellule/node/listeners.rs) |
| Internal routes | [mod.rs](../crates/cellule/node/mod.rs) |
| Console users, grants and audit | [auth.rs](../crates/cellule-admin/auth.rs) |
