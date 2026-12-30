<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# FastAPI orders

Serve a FastAPI application whose data lives in cells. Routes, Pydantic validation and
OpenAPI work as usual, and each order is a cell with its own database.

[Python guide](../../crates/cellule-python/README.md) · [Python cells](../python/README.md) · [Packaging and tools](../../tools/python/README.md) · [app.py](app.py)

```mermaid
sequenceDiagram
    participant C as Client
    participant H as Rust host
    participant O as Order cell
    participant F as FastAPI route
    C->>H: POST /orders/order-42
    H->>O: Load the cell named order-42
    O->>F: Pass the request
    F->>F: Validate the body
    F->>O: Save the order and this reply together
    O-->>H: Reply, held until the write is durable
    H-->>C: 201
```

## Run it

You need [`uv`](https://docs.astral.sh/uv/), Python 3.11 or later, and the
[native tools](../../tools/python/README.md#native-prerequisites) for your system. The
script downloads its own CPython 3.14. From the repository root:

```sh
export PYTHONDONTWRITEBYTECODE=1
export PY_ROOT="$HOME/Workspace/cellule-python"
mkdir -p "$PY_ROOT"
python3 examples/python-fastapi/package.py \
  --prefix "$PY_ROOT/orders-env-v1" --output "$PY_ROOT/orders-v1"
target/debug/cellule dev "$PY_ROOT/orders-env-v1/project.json" --no-watch
```

`package.py` installs the [locked packages](requirements.lock), builds the host, and
refuses a prefix that exists. Use a new prefix for each build, and add
`--runtime 3.14.5t` for free-threaded Python.

## Try it

When it prints `ready`, open a second terminal:

```sh
curl -sS -X POST http://127.0.0.1:9876/orders/order-42 \
  -H 'content-type: application/json' \
  -d '{"customer_id":"customer-7","items":[{"sku":"coffee","quantity":2,"unit_price_cents":1250}]}'
# {"customer_id":"customer-7", ... "status":"pending","version":1, ... "total_cents":2500}

curl -sS -X PATCH http://127.0.0.1:9876/orders/order-42 \
  -H 'content-type: application/json' -d '{"expected_version":1,"status":"confirmed"}'
# {"customer_id":"customer-7", ... "status":"confirmed","version":2, ... "total_cents":2500}
```

| Then send | You get |
| --- | --- |
| The same `POST` again | The first reply, 201 and version 1. The order itself stays confirmed. |
| The same ID with other items | 409 |
| The same `PATCH` again | 409, because the version moved on |
| A body that breaks a rule | 422, with FastAPI's usual details |
| `GET /orders/unknown` | 404 |

Open `http://127.0.0.1:9876/docs` for the interactive API. Orders survive a restart. Add
`--clean` to start from zero.

**A 503 with `"outcome":"unknown"` means that the write may have happened.** Sending the
same `POST` again is safe. Before you repeat a `PATCH`, read the order.

## The key code

The route is ordinary FastAPI. A dependency passes in the Cellule context, from
[app.py](app.py):

```python
@app.post("/orders/{order_id}", response_model=OrderView, status_code=201)
async def create_order(order_id: OrderID, order: CreateOrder, ctx: Cellule):
    return await forward(ctx, order_id, "POST", order.model_dump())
```

The cell then writes the order and the reply in one batch, which makes the order ID safe
to retry:

```python
puts = {"order": order, "creation": {"payload": payload, "response": {
    "body": response.body.decode("ascii"), "status": response.status, "headers": response.headers}}}
checks = {"order": current, "creation": receipt}
...
await ctx.storage.apply(checks=checks, puts=puts)
```

## How it works

- **`buffered_http` connects FastAPI to Cellule.** It turns one request into an ASGI call
  and collects the response. It belongs to this example, not to the SDK.
- **[ingress.rs](ingress.rs) picks the cell in Rust.** FastAPI runs inside that cell, so an
  order request needs one Python call instead of two.
- **The cell loads before FastAPI validates.** A request with an invalid body writes
  nothing, but it still loads a cell. Check callers and limit rates in front of it.
- **All other URLs go through the Python `fetch`.** They include `/docs` and `/health`.

## Test it

```sh
export PYO3_PYTHON="$(UV_PYTHON_INSTALL_DIR="$PY_ROOT/orders-env-v1/runtime" \
  uv python find --managed-python 3.14.5)"
PYTHONPATH="$PY_ROOT/orders-env-v1/site" "$PYO3_PYTHON" -B examples/python-fastapi/test_app.py
python3 -B examples/python-fastapi/test_ingress.py --cellule target/debug/cellule \
  --project "$PY_ROOT/orders-env-v1/project.json" --output "$PY_ROOT/orders-ingress-test"
# PASS native ingress: sanitized failures, gateway equivalence, no replay ...
```

The first test covers the adapter and the order rules. The second breaks a private copy
of the deployment, and checks that no failed write is sent twice. It needs a new output
directory each time.

## Deploy it

Build with `--profile release`, then [publish and install](../../tools/python/README.md#package-an-environment)
the package. For a new version, add `--version v2`, use a new prefix and output, and
[replace one node at a time](../../docs/17-operations.md#roll-a-new-version). Nothing
reloads Python in a running process.

To rehearse the installation, stop the server and run this drill. It moves the prefix
aside, restores it from a private bucket, and tests the installed host:

```sh
cargo run --locked -p cellule --example python-fastapi-deployment -- \
  "$PY_ROOT/orders-v1" "$PY_ROOT" "$(command -v python3)"
# PASS FastAPI deployment: bucket publication, original runtime removed, ...
```

## Measure it

Package a `lab` build first:

```sh
python3 examples/python-fastapi/package.py --profile lab \
  --prefix "$PY_ROOT/orders-env-lab" --output "$PY_ROOT/orders-lab"
```

[`perf.py`](perf.py) reports the throughput and latency of reads, creations and updates.
Each client waits for its reply:

```sh
python3 -B examples/python-fastapi/perf.py --cellule target/debug/cellule \
  --project "$PY_ROOT/orders-env-lab/project.json" --output "$PY_ROOT/orders-perf"
```

[`offered_perf.py`](offered_perf.py) sends requests at fixed rates, which shows what
happens under overload. Add `--operation update` to measure writes:

```sh
cargo build --locked -p cellule-python --example python-offered-load \
  --profile lab --no-default-features
python3 -B examples/python-fastapi/offered_perf.py --cellule target/debug/cellule \
  --client target/lab/examples/python-offered-load --client-profile lab \
  --project "python=$PY_ROOT/orders-env-lab/project.json" \
  --rates 1000 4000 8000 --output "$PY_ROOT/orders-offered"
```

Both write `report.md` and the raw samples to a new directory. Read the failures and drops
before the percentiles, as [read the results](../../tools/python/README.md#read-the-results)
explains. On Linux, `offered_perf.py` can keep the client off the server's CPUs with
`--host-cpus 0,1 --client-cpus 2,3`.

## Adapt it

| Concern | Change |
| --- | --- |
| Access | The example checks nobody. Add authentication in `ingress.rs` or a FastAPI dependency. |
| Routes | Write them as `async def`. FastAPI runs a plain `def` on a worker thread, where SDK calls fail. |
| Work after the reply | Use a [queue or an alarm](../../docs/08-asynchronous-work.md). FastAPI background tasks do not survive a crash. |
| Streaming and WebSockets | The adapter buffers whole bodies and has no lifespan hooks. Use Cellule's [own responses](../../docs/27-streaming-and-websockets.md). |
| Many orders | Set `CELLULE_MAX_RESIDENT_CELLS` below [`max_objects`](../../crates/cellule-python/README.md#limits). Cells that leave memory keep their data. |
| Many slow requests | Set `CELLULE_MAX_REQUESTS` to at most half of `max_invocations`. A request that goes through the Python `fetch` to a cell takes two places. |
| Packages | Change both requirements files, and the versions in `main.rs` and [descriptor.json](descriptor.json). |
