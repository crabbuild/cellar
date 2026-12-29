<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Measure primitives in one process

See what SQL, KV and Queue calls cost on replicated cells when no network separates
the client from the voters.

[All performance tools](README.md) · [Primitives on three nodes](primitive_compare.md) · [Code](primitives.py)

```text
 one container, 3 CPUs, 9 GiB
 ┌────────────────────────────────────────────────┐         ┌────────┐
 │ load loop ──► voter 1 ◄──► voter 2 ◄──► voter 3 │ archive │ RustFS │
 │                                                │ ──────► │        │
 └────────────────────────────────────────────────┘         └────────┘
```

Use this run to compare two builds of the same code path. The voters share one
process, so it does not give the capacity of a node. For that, use
[`primitive_compare.py`](primitive_compare.md).

## Run it

You need a clean Git tree and a VM with at least five CPUs and 12 GiB. The
[Raft VM](raft.md#prepare-the-vm-and-the-image) is large enough. Start a store in it,
then build the image from the current commit:

```sh
backend=$HOME/cellule-primitives/backend
python3 tools/multi-raft/local.py prepare --output "$backend"
docker --context colima-cellule-multi-raft build -f tools/perf/primitives.Dockerfile \
  --build-arg TARGET_CACHE_ID=cellule-my-checkout-primitives \
  --build-arg SOURCE_REVISION="$(git rev-parse HEAD)" \
  --iidfile "$HOME/cellule-primitives/image" .
python3 tools/perf/primitives.py --image "$(cat "$HOME/cellule-primitives/image")" \
  --backend "$backend" --output "$HOME/cellule-primitives/run-1"
```

| Option | Meaning |
| --- | --- |
| `--seconds` | Length of each measured window, 1 to 120 |
| `--repetitions` | How often every window repeats, 1 to 5. Two or more show the noise. |

For a quick check, use `--seconds 5 --repetitions 1`.

## What it measures

Each case runs in a fresh container, on fresh data, with one client and then with
four. Every client waits for its reply before it sends the next request.

| Case | Write window | Read window |
| --- | --- | --- |
| SQL | Upserts | Prepared read-only queries |
| KV | Text puts | Text gets |
| Queue | Batches of eight messages, then a full drain | None |

All writes wait for quorum durability. The set runs twice, for the `materialized`
and the `extents` image mode.

## Read the result

`run.json` holds every window with its raw latencies. This prints a summary:

```sh
python3 - "$HOME/cellule-primitives/run-1/run.json" <<'PY'
import json, sys

for case in json.load(open(sys.argv[1]))["cases"]:
    for row in case["observations"]:
        value = row["measurement"]
        print(case["primitive"], case["image_mode"], row["phase"], value["concurrency"],
              f"{value['requestsPerSecond']:.0f}/s", f"p99 {value['p99Ms']} ms")
PY
```

Trust the numbers only when `status` is `PASSED`. The run fails after any request
error, a short window, a lost or repeated Queue message, a restart of the store, or
a source file that changed during the run.

## Clean up

The runner keeps its containers and volumes. Their names start with
`cellule-primitives-<run id>`, and they carry the label
`io.cellule.primitives-perf.run=<run id>`. Delete them with the
[clean-up commands](README.md#clean-up).

`local.py stop` stops the store and keeps its data. The label of the store is
`cellule.multi-raft.run=<owner>`, with the `owner` from `environment.json`:

```sh
python3 tools/multi-raft/local.py stop --output "$backend"
```

The backend directory holds generated credentials in `rustfs.env`. Never publish it.
