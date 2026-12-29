<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Python cells

Serve HTTP, alarms, queue jobs and cron from one Python file. Pydantic and NumPy run
inside the host, and Cellule keeps the data.

[Python guide](../../crates/cellule-python/README.md) · [FastAPI service](../python-fastapi/README.md) · [Durable agent](../python-agent/README.md) · [app.py](app.py)

```mermaid
flowchart LR
    client["Client"] -->|"/counters/demo"| fetch["app.py: fetch"]
    client -->|"/native-counters/demo"| gateway["gateway.rs"]
    fetch --> cell["app.py: Counter cell"]
    gateway --> cell
    fetch --> shared["KV, SQL and queue"]
    shared -->|"Jobs"| queue["app.py: queue"]
    cron["Cron, every minute"] --> scheduled["app.py: scheduled"]
```

## Run it

You need macOS or Linux, and CPython 3.14 with a shared `libpython`. If you compile
Python yourself, configure it with `--enable-shared`. From the repository root:

```sh
export PYO3_PYTHON="$(command -v python3.14)"
"$PYO3_PYTHON" -m venv examples/python/.venv
examples/python/.venv/bin/python -m pip install --require-hashes \
  --only-binary :all: -r examples/python/requirements.lock
export CELLULE_PYTHON_SITE_PACKAGES="$(examples/python/.venv/bin/python -c \
  'import sysconfig; print(sysconfig.get_path("purelib"))')"
cargo run --locked -p cellule --bin cellule -- dev examples/python/project.json --no-watch
```

For free-threaded Python, use `python3.14t` and a new virtual environment.
[Run an example](../README.md#run-an-example) lists the other prerequisites.

## Try it

When it prints `ready`, open a second terminal:

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/demo \
  -H 'idempotency-key: order-1' -d '{"amount":7}'
# {"count":7,"alarms":0}
```

Run it again. You get the same reply and the count stays at 7, because the cell saved
its answer under that key. Send the key with another amount, and you get 409.

```sh
curl -sS -X POST http://127.0.0.1:9876/counters/demo/alarm
# {"count":7,"alarms":0}

sleep 1
curl -sS http://127.0.0.1:9876/counters/demo
# {"count":7,"alarms":1}

# NumPy and hashing, on worker threads
curl -sS http://127.0.0.1:9876/libraries
# {"matrix":[[5.0,14.0,23.0], ...],"sha256":"...","numpy":"2.3.4"}
```

| Request | Shows |
| --- | --- |
| `POST /kv` with JSON, then `GET /kv` | A value that all handlers share |
| `POST /sql` with text, then `GET /sql` | Rows in a SQL database |
| `POST /queue` with JSON, then `GET /jobs` | A job that the `queue` handler finishes |
| `GET /cron` | The latest scheduled run. The first takes up to a minute. |
| `GET /native-counters/demo` | The same counter, without a call to the Python `fetch` |

Stop the server with Ctrl-C and start it again. The data is still there. Add `--clean`
to start from zero.

## The key code

The cell writes the new count and its own reply in one batch, from
[app.py](app.py):

```python
checks, puts = {"count": snapshot}, {"count": count}
if receipt_key:
    checks[receipt_key] = receipt
    puts[receipt_key] = {"amount": change.amount, "response": {
        "status": response.status, "headers": response.headers,
        "body": response.body.decode("ascii")}}
try:
    await storage.apply(checks=checks, puts=puts)
except Conflict:
    return Response.json({"error": "conflicting update; ..."}, 409)
return response
```

## How it works

- **A lost reply is safe to retry.** Send the same key and amount. The cell finds its
  receipt and returns the saved reply.
- **Two writers cannot overwrite each other.** `checks` compares each key with the value
  that the handler read. If one changed, nothing is written.
- **An alarm can run twice and still count once.** It saves a receipt for each
  occurrence together with its effect.
- **The first read needs no round trip.** `cell_initial_reads` in [main.rs](main.rs)
  loads `count` and `alarms` before Python starts. They do not refresh after an `await`.
- **A Rust route can skip Python ingress.** [gateway.rs](gateway.rs) calls the cell
  directly. It also skips any authorization that you add to the Python `fetch`.

`main.rs` compiles `app.py` into the executable. After an edit, stop the server and
run the command again.

## Test it

Keep both variables from above:

```sh
cargo build --locked -p cellule --bin cellule
python3 examples/python/smoke.py --cellule target/debug/cellule
# PASS Python package: Pydantic, Python/native HTTP routing, shared cells, ...
```

The test uses private storage. It drops a reply after the commit, retries it, restarts
the server, and checks the shutdown report. Add `--with-cron` to wait for the cron job.

## Adapt it

| Concern | Change |
| --- | --- |
| Access | Anyone who knows a name can change its count. Check the caller in `fetch` and in `gateway.rs`. |
| Queue and cron | Both can repeat. [Key each effect](../../docs/08-asynchronous-work.md#expect-every-job-twice) by the message ID or the scheduled time. |
| Receipts | The cell keeps them all. Delete one when its client can no longer retry. |
| Packages | Change both requirements files, and the versions in `main.rs` and [descriptor.json](descriptor.json). |
| Production | [Package CPython and the wheels](../../tools/python/README.md#package-an-environment) with the executable, and run it under [`cellule supervise`](../../tools/python/README.md#process-supervision). |
