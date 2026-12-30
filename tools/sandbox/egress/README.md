<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Outbound network checks

Check container interception against a real Linux kernel, firewall and Docker engine.

[What is being tested](../../../crates/cellule-egress/README.md) · [Use interception](../../../crates/cellule-container/streams.md#intercept-outbound-http) · [CI workflow](../../../.github/workflows/container-egress.yml)

```mermaid
flowchart LR
    Q["qualify.py"] --> K["1. Kernel checks"]
    Q --> H["2. Helper checks"]
    Q --> R["3. Retirement checks"]
    Q --> E["4. Engine checks"]
    K --> P["Peer container on a private network"]
    H --> P
    E --> A["Application and helper containers"]
```

## Run it

You need Python 3.11 or later, Cargo, and a Docker context that:

- uses a Unix socket;
- runs Linux containers on amd64 or arm64;
- permits `NET_ADMIN` in a `runc` container.

```sh
docker context ls
python3 tools/sandbox/egress/qualify.py --context default --output /tmp/cellule-egress
```

On macOS, start your Docker virtual machine first. The last line names the result:

```text
Network qualification passed: /tmp/cellule-egress/<run>/result.json
```

| Option | Meaning |
| --- | --- |
| `--context` | Required. The Docker context to use. The script never picks one. |
| `--output` | Required. Each run adds a directory with the build logs, one log per step and `result.json`. |
| `--rust-image`, `--node-image` | Replace the builder and peer images |

## What it checks

| Step | Proves that |
| --- | --- |
| Kernel | HTTP and DNS traffic reaches the helper with its original destination, on IPv4 and IPv6. Offline containers cannot connect out. |
| Helper | Rules change on a live connection, and refused destinations are never dialed |
| Retirement | An interrupted firewall change never reports success, and the helper still exits cleanly |
| Engine | The application starts only after the helper is ready. If the helper fails, routing stops and both containers are removed. |

## Cleanup

Every container, network, image and firewall table carries the run's own label or name.
The script removes only those, also after a failure. It refuses to delete a resource
whose label does not match.

## Limits

A pass covers one kernel, one engine version and `runc`. It does not cover `runsc`,
HTTPS clients or the hosted providers.

## Test the script

```sh
python3 -m unittest discover -s tools/sandbox/egress -p '*_test.py'
```
