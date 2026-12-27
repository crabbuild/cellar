# Python with CPython

Embed trusted Python code in the Rust host when application logic depends on the Python ecosystem.

## Build a handler

Use the [Python example](../../../../examples/python/README.md) to prepare CPython 3.14 and the package environment. Register a module with the adapter. Work with the supplied context inside the invocation and keep durable data in the named cell. A Python global belongs to the process and can disappear at restart.

## Add HTTP routes

The [FastAPI order service](../../../../examples/python-fastapi/README.md) combines validation and OpenAPI with durable creation receipts. Review the split between HTTP work and the atomic operation inside the order cell before adding a remote side effect.

## Ship the environment

Build the executable with its verified Python environment, including the interpreter, standard library and dependency closure. Rebuild and replace the process when registrations or dependencies change. Check the target machine's native library requirements.

[Python API and limitations](../../../../crates/cellar-python/README.md) · [Packaging tools](../../../../tools/python/README.md) · [Agent recipe](../../../../examples/python-agent/README.md)

## Run the Python counter

Install CPython 3.14 with development headers and a loadable shared library, plus the repository Rust toolchain. From the repository root, select the interpreter used to build the host and prepare the locked wheels. Use a fresh virtual environment for each interpreter ABI.

```sh
export PYO3_PYTHON="$(command -v python3.14)"
"$PYO3_PYTHON" -m venv examples/python/.venv
venv=examples/python/.venv/bin/python
"$venv" -m pip install --require-hashes --only-binary :all: \
  -r examples/python/requirements.lock
export CELLAR_PYTHON_SITE_PACKAGES="$("$venv" -c \
  'import sysconfig; print(sysconfig.get_path("purelib"))')"
cargo run --locked -p cellar-main --bin cellar -- \
  dev examples/python/project.json --no-watch
```

In a second terminal, check library loading before sending an increment. With a free-threaded interpreter, inspect the reported GIL status after the native libraries have loaded. A `cp314` wheel and a `cp314t` wheel target different interpreter ABIs.

```sh
origin=http://127.0.0.1:9876
curl -fsS "$origin/libraries"
counter="$origin/counters/demo-$(date +%s)"
increment() {
  curl -sSi -X POST "$counter" -H 'content-type: application/json' \
    -H 'idempotency-key: deposit-17' -d "$1"
}
increment '{"amount":7}'
increment '{"amount":7}'
increment '{"amount":8}'
curl -fsS "$counter"
```

On an unused name the first two calls return the same count of 7. The third returns HTTP 409 because that key already describes an increment of 7. The final read should still show 7. Keep both the key and the amount when recovering a lost reply.

### Why a snapshot still needs a check

The host captures `count` and `alarms` before dispatch. Looking up a receipt yields control, so a different request could change the count before the handler resumes. The handler passes the original count snapshot and the observed absence of the receipt into one checked batch. It stores the incremented count and the rendered response together.

There are two paths to a 409. Reusing a key for another amount is an input error. A concurrent update can instead make the snapshot stale. Inspect the error body and reconcile the latter with the original request. Rebuilding the example embeds changed Python source. Restart the host after making an edit.
