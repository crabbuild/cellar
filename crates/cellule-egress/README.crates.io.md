<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# cellule-egress

Catch the HTTP requests that leave a container, and answer them with your own handler.

[Use it from a cell](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-container/streams.md#intercept-outbound-http) · [Container design](https://github.com/crabbuild/cellule/blob/v0.4.1/docs/design/containers.md) · [Network checks](https://github.com/crabbuild/cellule/blob/v0.4.1/tools/sandbox/egress/README.md)

```mermaid
flowchart LR
    subgraph N["Container network"]
        A["Application container"] --> H["Network helper"]
    end
    H <-->|"Private pipe"| E["Container engine"]
    E -->|"A rule matches"| S["Your handler"]
    H -->|"No rule matches"| I["Internet, if allowed"]
```

This crate holds the parts: the routing rules, the private transport and the helper
program. Cellule's [local container engine](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-container/docker.md) joins them
together. To intercept requests in a Cellule application, follow the
[interception guide](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-container/streams.md#intercept-outbound-http), and use
this page to build the helper.

> This crate is experimental. Cellule does not publish a helper image.

## Decide where a request goes

```rust
use cellule_egress::{Destination, Host, HttpTarget, Protocol, Rules};

fn route() -> anyhow::Result<()> {
    let mut rules = Rules::default();
    let candidate = rules.prepare(HttpTarget::parse("backup.internal")?, "gateway")?;
    // Install `candidate.targets()` in the helper, and wait for its acknowledgment.
    rules.commit(candidate)?;

    let host = Host::parse("backup.internal")?;
    let request = Destination {
        protocol: Protocol::Http,
        socket: "127.0.0.2:80".parse()?,
        host: Some(&host),
    };
    assert_eq!(*rules.resolve(&request).unwrap(), "gateway");
    Ok(())
}
```

| Target | Matches |
| --- | --- |
| `HttpTarget::parse("*.example.test")` | HTTP requests by host name, with wildcards |
| `HttpTarget::parse("192.0.2.1:8080")` | HTTP requests to one address, with an optional port |
| `HttpTarget::parse("192.0.2.0/24")` | HTTP requests to a range of addresses |
| `HttpTarget::https("*.example.test")` | The same forms, for HTTPS |
| `HttpTarget::all()`, `HttpTarget::all_https()` | Every request on port 80 or 443 |

The first match wins. Preparing the same target again replaces its handler and keeps its
place. `commit` refuses a candidate that another commit overtook.

## Find the right module

| Module | Provides |
| --- | --- |
| Crate root | `Rules`, `HttpTarget`, `Host` and `Destination` |
| [`control`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-egress/control.rs) | Install rules in a running helper, and wait until it applied them |
| [`transport`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-egress/transport.rs) | Many streams over one private connection |
| [`docker_io`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-egress/docker_io.rs) | That connection over Docker's attach stream |
| [`dns`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-egress/dns.rs), [`firewall`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-egress/firewall.rs) | Name answers and `nftables` rules for the container's network |
| [`wire`](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-egress/wire.rs) | The messages between the engine and the helper |
| `helper`, `linux` | The helper itself. Needs Linux and the `helper` feature. |

## Build the helper image

The image needs the `cellule-egress` program and `nft`. Save this as `helper.Dockerfile`
in the repository root:

```dockerfile
FROM rust:1.98.1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked -p cellule-egress --features helper --bin cellule-egress

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends nftables
COPY --from=build /src/target/release/cellule-egress /opt/cellule-egress/bin/cellule-egress
```

Build it, and print the ID that your [host configuration](https://github.com/crabbuild/cellule/blob/v0.4.1/crates/cellule-container/streams.md#turn-it-on)
needs:

```sh
docker build -f helper.Dockerfile -t cellule-egress .
docker image inspect --format '{{.Id}}' cellule-egress
```

The engine starts the helper and passes its options.

## Trust boundary

| Boundary | Rule |
| --- | --- |
| Privilege | Only the helper has `NET_ADMIN`. The application container must drop every Linux capability, or it can bypass the rules. |
| Destination | The kernel reports the address that the container dialed |
| Host name | Comes from the request, so the container chooses it. A matching route proves nothing about the caller. |
| Outgoing connections | Leave from the container's network. The host never dials for the container. |
| Host protection | These rules cover the container's network only. The engine must still protect the host and its private ranges. |
| Configuration | The host selects the image, its paths and the DNS server. Application code never does. |

If the helper stops, or acknowledges the wrong rules, every route of that container run
is closed. The engine must then remove both containers.

## Limits

- Ports 80 and 443, plus any port that an address target names.
- HTTP/1.1 only, without upgrades, trailers or HTTP/2.
- 128 rule entries for each container. A host name or a catch-all uses two, and an
  address or range uses one.
- Without internet access, names that no rule matches time out instead of failing fast.
- The engine accepts the helper with the `runc` runtime only.

## Test a change

```sh
cargo nextest run -p cellule-egress --locked --lib
cargo test -p cellule-egress --locked --doc
```

The [network checks](https://github.com/crabbuild/cellule/blob/v0.4.1/tools/sandbox/egress/README.md) run the real helper, firewall
and engine on Linux.
