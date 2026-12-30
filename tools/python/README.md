<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Python packaging and measurement tools

Ship an embedded Python application with its interpreter, supervise it, and measure
the adapter.

[Crate guide](../../crates/cellule-python/README.md) · [FastAPI example](../../examples/python-fastapi/README.md) · [Packaging guide](../../docs/12-packaging-deployment.md)

| To | Use |
| --- | --- |
| Ship CPython and its packages with your executable | [`environment.py`](environment.py), as [below](#package-an-environment) |
| Restart a host that stops answering | [`cellule supervise`](#process-supervision) |
| Compare Python with native Rust, or two builds | [The measurement scripts](#measure-the-adapter) |
| Check recovery and rolling restarts against S3 | [`fleet_smoke.py`](#exercise-a-fleet) |

The scripts need Python 3.11 or later. Python hosts need CPython 3.14 or 3.14t with a
shared `libpython`. Run every command from the repository root.

## Package an environment

A packaged application carries a private CPython, its standard library and your
wheels. The executable holds the digest of every file, and refuses to start when one
differs.

```text
$PY_ROOT/env-v1/            the prefix: absolute, private, never edited
├── runtime/                CPython 3.14 and its standard library
├── wheels/                 downloads from your lock file
├── site/                   the packages, installed from those wheels
├── inventory.json          every file's digest, and the system libraries it needs
├── environment.tar.gz      the same files, ready to upload
└── project.json            your project, with a python_environment field
$PY_ROOT/package-v1/        what cellule deploy publishes
```

The [FastAPI](../../examples/python-fastapi/package.py) and
[agent](../../examples/python-agent/package.py) examples build all of it with one
command, which needs [`uv`](https://docs.astral.sh/uv/):

```sh
export PY_ROOT="$HOME/Workspace/cellule-python"
mkdir -p "$PY_ROOT"
python3 examples/python-fastapi/package.py --profile release \
  --prefix "$PY_ROOT/env-v1" --output "$PY_ROOT/package-v1"
```

The helper prints each command that it runs. To package your own application, repeat
them with your lock file, host and source:

| Step | Command | Result |
| --- | --- | --- |
| 1 | `environment.py capture` | `inventory.json`. Pass the built host, `app.py` and its descriptor. |
| 2 | `environment.py bundle` | `environment.tar.gz` |
| 3 | `environment.py project` | A project file that points at both |
| 4 | `cellule build` | A package whose executable accepts only this environment |
| Any time | `environment.py verify` | An error if a file changed |

The descriptor lists the same handlers and package versions that your Rust `Source`
registers, as [this one](../../examples/python/descriptor.json) does. Startup fails if
the two differ.

Publish the package, then install it on each server:

```sh
cellule deploy "$PY_ROOT/package-v1" --bucket s3://your_bucket
cellule install "$PY_ROOT/package-v1" --bucket s3://your_bucket \
  --python-root "$PY_ROOT/env-v1" --output "$PY_ROOT/host-v1"
```

| Rule | Reason |
| --- | --- |
| Choose a prefix path that also works on the server | `install` restores the files at the same absolute path. Its parent must exist. |
| Use a new prefix for each environment | Nothing overwrites a prefix. Installing the same environment again reuses it. |
| Set `PYTHONDONTWRITEBYTECODE=1` whenever you run that Python | One new `.pyc` file makes the environment invalid |
| Capture again after any change to source, packages or CPython | The executable accepts exactly one environment |
| Build 3.14t separately, with `--runtime 3.14.5t` | Its wheels and host are not interchangeable with 3.14 |
| Let nobody write to the prefix of a running host | Files are checked at startup, not later |

### Native prerequisites

System libraries are not copied. The inventory records which ones the host and the
wheels load, and the exact operating system build. A server must match both.

- Capture on the system that you deploy to. **After an operating system or Linux
  kernel update, the host refuses its next start** until you capture and build again.
- Capture needs `readelf` on Linux, or the C compiler and `otool` on macOS. Servers
  need none of them.
- Name a library that Python opens through `ctypes` with
  `capture --native-library PATH`, because inspection cannot find it.

## Process supervision

Rust cannot interrupt a Python handler that never returns. `cellule supervise` runs the
host as a child, probes it through Python, and replaces it when it stops answering:

```sh
cellule supervise --json --health-url http://127.0.0.1:8080/health \
  --startup-ms 30000 --failures 3 --shutdown-ms 35000 --max-restarts 3 -- \
  "$PY_ROOT/host-v1" --bucket s3://your_bucket --listen 127.0.0.1:8080
```

The health handler must run in Python and echo the value that the supervisor gives
each child, so that an old process cannot answer for a new one:

```python
if instance := os.environ.get("CELLULE_SUPERVISOR_INSTANCE"):
    response.headers.append(("x-cellule-supervisor-instance", instance))
```

Python sees only the variables in `Options::environment`, so the host must pass this
one on, as [the example](../../examples/python/main.rs) does.

| Event | The supervisor |
| --- | --- |
| No healthy answer within `--startup-ms`, or `--failures` misses in a row | Sends TERM, then KILL after `--shutdown-ms`, and starts a new child |
| The child exits | Restarts it |
| More than `--max-restarts` in the supervisor's lifetime | Stops with an error |
| You send TERM or INT | Sends TERM to the child. A second signal kills it. |

Keep `CELLULE_SHUTDOWN_TOTAL_MS` below `--shutdown-ms`, or the supervisor kills the host
in the middle of a drain. An exit status does not prove that work drained. Read the
`embedded_python_shutdown` line, which the example hosts print when you set
`CELLULE_SHUTDOWN_REPORT_JSON=1`. For systemd, start from
[`cellule-python.service`](cellule-python.service).

## Measure the adapter

Every script drives real hosts over loopback HTTP, checks each response, and writes
JSON to a new directory.

| Question | Script | Load |
| --- | --- | --- |
| What does Python add to an echo and to a durable write? | [`baseline.py`](baseline.py) | Each client waits for its reply |
| What happens when requests arrive faster than replies? | [`offered.py`](offered.py) | Arrivals at fixed rates |
| Do many idle cells slow the others down? | [`residency.py`](residency.py) | Each client waits |
| What do the default `Options` admit and refuse? | [`operating_defaults.py`](operating_defaults.py) | Each client waits |
| Does loading and evicting cells leak objects or lose writes? | [`churn.py`](churn.py) | Each client waits |

Build the native and the Python host, and copy each one, because the next build
replaces it. Then measure them together:

```sh
export BENCH="$HOME/Workspace/cellule-python-bench"
mkdir -p "$BENCH"
cargo build --locked -p cellule-python --example python-baseline \
  --profile lab --no-default-features
cp target/lab/examples/python-baseline "$BENCH/native"
PYO3_PYTHON="$(command -v python3.14)" cargo build --locked -p cellule-python \
  --example python-baseline --profile lab --features embed
cp target/lab/examples/python-baseline "$BENCH/python"

python3 tools/python/baseline.py --build-profile lab --native-host "$BENCH/native" \
  --python-host "python=$BENCH/python" --output "$BENCH/baseline"
python3 tools/python/baseline_report.py "$BENCH/baseline/baseline.json"
```

Repeat `--python-host` to add a 3.14t build or an older revision. The other scripts
take the same options, except:

| Script | Difference |
| --- | --- |
| `offered.py` | Needs `--client target/lab/examples/python-offered-load`, built like the native host. `--read-cells 32 --body-bytes 0` reads cells instead of echoing. |
| `residency.py` | `--populations 0 64 512 2048` sets how many cells stay in memory |
| `operating_defaults.py` | No `--native-host`. Print it with `operating_defaults_report.py`. |
| `churn.py` | `--population 128 --rounds 16`. Print it with `churn_report.py`. |

### Read the results

- In `offered.py`, percentiles cover successful requests only. A completed run can still
  contain failures, timeouts and dropped arrivals, so read those first.
- Request latency starts when the client sends. Scheduled latency also counts how late
  it sent, so use that one under overload.
- No script resends a write. In the other scripts, one lost reply fails the run.
- The client, host and store share one machine. Compare builds with each other, and do
  not read the numbers as production capacity. `dev` builds only test the script.
- Attach results to the pull request. Do not commit them.

## Exercise a fleet

[`fleet_smoke.py`](fleet_smoke.py) runs the Python counter on real node processes
against a private S3 store. It needs Docker, and deletes only what it creates.

```sh
cargo build --locked -p cellule --bin cellule-perf-load
cargo build --locked -p cellule-python --example python-fleet --features embed
docker pull rustfs/rustfs:1.0.0-beta.8-glibc
python3 tools/python/fleet_smoke.py --runtime python \
  --host target/debug/examples/python-fleet --load target/debug/cellule-perf-load \
  --rustfs-image rustfs/rustfs:1.0.0-beta.8-glibc --output .cellule/python-fleet
# PASS functional S3 recovery, rolling replacement and joined shutdown
```

| Scenario | What it does |
| --- | --- |
| `one_node_bucket`, `three_node_bucket` | Kills every host, deletes local state, then restores from the bucket |
| `three_node_fleet` | Kills one owner, and reads its cells through the other nodes |

With three nodes, it then restarts them one at a time. Every acknowledged write must
still be there, and every stopped host must report a complete shutdown.

| To | Do this |
| --- | --- |
| Run the native control | Build `cellule-perf-cells`, then pass `--runtime native` and its path as `--host` |
| Run both on Linux in CI | Start the [SDK workflow](../../.github/workflows/native-sdk.yml) with `mode=python-fleet` |
| Compare timings on isolated nodes | Build [`fleet.Dockerfile`](fleet.Dockerfile), then use [`tools/perf/run.py`](../perf/README.md#measure-a-fleet) with `--runtime python` |

## Test a packaged environment

> These drills move or damage the files that they test, then restore them. Give them a
> private prefix that no running host uses. Each script lists its options with `--help`.

| Drill | It checks |
| --- | --- |
| [`qualify_inventory.py`](qualify_inventory.py) | A changed or missing file stops startup |
| [`qualify_prerequisites.py`](qualify_prerequisites.py) | A wrong system library stops startup |
| [`qualify_loaded_abi.py`](qualify_loaded_abi.py) | A host refuses the other threading build of CPython |
| [`python-package-qualification`](install_smoke.rs), a Cargo example of `cellule` | A published package installs, recovers, and hands over to its next version |
