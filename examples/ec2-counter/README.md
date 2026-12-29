<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Replicated counter on EC2

Run twenty replicated counters on five EC2 instances, grow the fleet to ten, shrink
it back, and check every acknowledged increment on every replica after each step.

[Raft counter](../raft-counter/README.md) · [Fleet operations](../../docs/design/multi-raft/fleet-operations.md) · [Local fleet lab](../../tools/perf/raft_fleet.md) · [EC2 adapter](host.rs)

> **This example costs money.** It needs up to eleven EC2 instances, their volumes
> and an S3 bucket in your AWS account. You create them, and AWS charges you until
> you delete them. No script here stops or deletes an AWS resource, not even after a
> failure. Read [Destroy everything](#destroy-everything) before you start.

```text
 private security group
 ┌────────────────────────────────────────────────────────┐
 │  load host ── 8082 ──► node 1 … 5  ◄────►  node 6 … 10 │
 │  scripts and              8081, 9100 to 9102           │
 │  run directory               │                         │
 └──────────────────────────────┼─────────────────────────┘
                                ▼
                S3 bucket cellule-scale-<suffix>
```

Each node is one process that embeds Cellule and serves
[a counter](../raft-counter/counter.rs). Nodes find each other through the bucket.

## Create the AWS resources

Use an isolated test account and a new private network.

| Resource | Requirement |
| --- | --- |
| Nodes | Linux, no swap, about 4 GiB of memory, 5 GiB free for `/data`, in `us-west-2` or `us-east-1` |
| Load host | Its own instance in the same network, with Python 3.11 |
| Bucket | New, private, in the same region, named `cellule-scale-<suffix>` |
| Instance profile | May list that bucket, and read, write and delete only its objects |
| Security group | TCP 8081, 8082 and 9100 to 9102, only between its own members |
| Metadata | IMDSv2 required |

**The service speaks plain HTTP with one bearer token.** Never give it a public
address. Encrypt the volumes, and keep builds and configuration out of the bucket.

## Prepare the nodes

Build on Linux and install the same executable on every node:

```sh
cargo build --locked --profile lab -p cellule --bin cellule-perf-raft
```

On a trusted machine, create new secrets for this run:

```sh
umask 077
openssl rand -out peer.key 32
openssl rand -out version.key 32
openssl rand -hex 32 > token
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 7 \
  -subj "/CN=counter-ca" -keyout ca-key.pem -out ca.pem
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=localhost" -keyout server-key.pem -out server.csr
printf 'subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:FALSE\n' > server.ext
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
  -days 7 -extfile server.ext -out server.pem
openssl x509 -in ca.pem -outform DER -out ca.der
openssl x509 -in server.pem -outform DER -out server.der
openssl pkcs8 -topk8 -nocrypt -in server-key.pem -outform DER -out key.der
```

Copy `peer.key`, `version.key`, `token`, `ca.der`, `server.der` and `key.der` to
`/config` on every node, and keep `ca-key.pem` off the cluster. Create an empty
`/data`. Then describe each node with its number, private address and zone:

```sh
python3 examples/ec2-counter/configure.py cellule-scale-<suffix> 1 10.0.1.11 us-east-1a
```

The command measures the machine and writes `/config/fleet.json` once. It refuses
swap and a disk that is too small.

On the load host, copy `examples/ec2-counter` and `tools/perf/*.py` with their
paths. Create a private run directory that holds:

| File | Content |
| --- | --- |
| `bucket`, `token` | The bucket name and the bearer token |
| `node-1.json` to `node-10.json` | Each node's `/config/fleet.json`. Add 6 to 10 only when you grow the fleet. |

## Start the fleet

```sh
export RAFT_FLEET_CONFIG=/config/fleet.json
export RAFT_NODES=10 RAFT_CELLS=20 RAFT_CELLS_PER_GROUP=2
RAFT_NODE=1 RAFT_FLEET_INIT=1 cellule-perf-raft
RAFT_NODE=1 cellule-perf-raft
```

Run the line with `RAFT_FLEET_INIT` once, on node 1 only. It creates the fleet and
exits. Then start nodes 1 to 5, each with its own `RAFT_NODE`. Start them **one at a
time**, and wait for `raft_perf_ready` in the log before the next one.

Never delete `/data` to get past a registration that had no clear result. Discard
the whole fleet instead, and start again with new disks and a new bucket.

## Grow and shrink

Run the three scripts for `base`, then `out`, then `in`, from the run directory:

```sh
EXAMPLE=/opt/cellule/examples/ec2-counter
PHASE=base
python3 "$EXAMPLE/fleet.py" "$PHASE" &&
  python3 "$EXAMPLE/measure.py" "$PHASE" &&
  python3 "$EXAMPLE/verify.py" "$PHASE"
```

| Phase | Before you run it | Result |
| --- | --- | --- |
| `base` | Nodes 1 to 5 are ready | The counters run on five nodes |
| `out` | Pause the topology worker, then start nodes 6 to 10 one at a time | The groups spread over ten nodes |
| `in` | Nothing. Leave the worker running. | Every group is back on nodes 1 to 5 |

This pauses the worker:

```sh
PYTHONPATH="$EXAMPLE" python3 - <<'PY'
from pathlib import Path
from fleet import Fleet

print(Fleet(Path.cwd()).post(1, {"action": "StopTopology"}))
PY
```

Each script fails unless its check holds:

| Script | Check |
| --- | --- |
| `fleet.py` | Three observations in a row show three voters for every group and a linearizable read from every node |
| `measure.py` | Every increment and read returns the value that an independent ledger expects |
| `verify.py` | All three voters of every counter return the final value |

To remove nodes 6 to 10, first run `fleet.py check-departures` after `fleet.py in`.
Stop and terminate them only when it succeeds: it proves that they hold no group.

`python3 "$EXAMPLE/report.py"` prints the results of all three phases without
addresses or credentials.

## Drills

| Drill | Commands, in order | Notes |
| --- | --- | --- |
| Soak | `soak.py`, `soak.py repeat` | After `verify.py in` |
| Density | `density.py seed`, `placement`, `sweep`, `steady`, `audit` | 50,000 counters on a fresh fleet |
| Endurance | `endurance.py endurance`, `audit`, `drain` | After density |
| Lost voter | `failover.py prepare`, `probe`, `survivor-drain`, `survivor-audit` | After endurance |
| Placement failure | `diagnostic.py diag5`, `diag10`, `return5` | When the controller stalls. Not a substitute for the phases. |

**Density** uses exactly five nodes with 200 GiB free on each `/data`. Pass `--dense`
to `configure.py`, and use these settings to create the fleet and to start each node:

```sh
export RAFT_NODES=5 RAFT_CELLS=50000 RAFT_CELLS_PER_GROUP=1000
export RAFT_ARCHIVE_MAX_UNARCHIVED_MIB=1024
```

**Lost voter:** `prepare` prints the node to take down. Stop its process yourself
before `probe`, and keep it down until the drill ends. The drill covers elections
and writes on the other two voters. The stopped node cannot rejoin with its disk.

**Lost disks:** this test restores three voters from Amazon S3 after it deletes
their local files. Run it on an EC2 instance whose profile may use a separate bucket,
named `cellule-scale-<suffix>-recovery`. It writes under a random prefix and leaves
its objects behind. **Never use a bucket with data you need.**

```sh
AWS_REGION=us-east-1 CELLULE_EC2_RECOVERY_TEST_BUCKET=cellule-scale-<suffix>-recovery \
  cargo nextest run --locked -p cellule --test native_cell_groups_disaster \
  --run-ignored only ec2_s3_restore_after_all_fixture_disks_are_deleted
```

## When a step fails

- Stop, and keep the run directory. `fleet.py` may run again, because it repeats its
  saved requests. `measure.py` may not: a start marker blocks a second run of the
  same phase. Continue with a fresh fleet.
- A request that got no answer may have committed. The scripts retry it with the same
  command ID. If it stays open, `<phase>.unresolved` lists its ID and deadline.
- Find out what happened to that command ID before you write to the counter again.
  A new ID could count the increment twice.

## Limits

EC2 instances can share a physical server, and this example's placement ignores
zones. It does not test the loss of a zone, traffic during a move, or the removal of
a node from the fleet directory.

## Destroy everything

Copy the results first. Then delete, in this order, only what you created for the
run:

1. Stop the node processes with `SIGTERM`, then terminate the nodes and the load host.
2. Delete their volumes, if they were not deleted with the instances.
3. Empty and delete the buckets. This destroys the fleet's durable state.
4. Delete the instance profile and its role, the security group and the network.
5. Delete every copy of the secrets, and of the private run directory.

Check the billing console the next day for anything you missed. Never reuse a disk,
a bucket or a secret for another run.
