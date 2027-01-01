<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# CLI reference

Every `cellule` command, what it does, and the flags you use most.

[Deliver an application](#deliver-an-application) ·
[Start a node](#start-a-node) ·
[Check a fleet](#check-a-fleet) ·
[Application data](#read-and-change-application-data) ·
[Events](#manage-event-delivery) ·
[Raft fleets](#manage-a-raft-fleet) ·
[Managed control plane](#connect-to-the-managed-control-plane) ·
[Scripts](#use-commands-in-scripts)

```text
 cellule                                  your application executable
 ├─ build  candidate  deploy  install    ├─ [NODE OPTIONS]   starts a node
 ├─ dev  supervise  rpc                  ├─ --provision-sql-namespace
 ├─ diagnose  cell                       ├─ diagnose  cell
 ├─ sql  kv  queue  blob                 ├─ sql  kv  queue  blob
 ├─ event  outbox  stream  subscription  ├─ event  outbox  stream  subscription
 ├─ connect  credentials  token          └─ connect  credentials  token
 │  disconnect                              disconnect
 └─ raft fleet
```

Your cells are compiled into your own executable, so only that executable can
start a node. It also accepts the fleet commands, so a production host needs no
separate `cellule` binary.

From a checkout, replace `cellule` with this prefix:

```sh
cargo run -p cellule --bin cellule --locked --
```

`cellule --help` lists the commands. `cellule FAMILY --help`, for example
`cellule sql --help`, prints every flag of one family. `build`, `deploy` and
`install` have no help page of their own.

**Destructive** marks a command that discards state. Nothing undoes it.

## Shared flags

Commands that talk to a fleet share these flags. A flag wins over its variable.

| Flag | Variable | Meaning |
| --- | --- | --- |
| `--bucket SPEC` | `CELLULE_BUCKET` | Fleet storage: `s3://NAME`, `gs://NAME` or `az://CONTAINER`, each with an optional `/PREFIX` |
| `--endpoint URL` | `S3_ENDPOINT` | An S3-compatible endpoint. Refused with `gs://` and `az://` |
| `--region REGION` | `AWS_REGION`, `AWS_DEFAULT_REGION` | Storage region, `us-east-1` when unset |
| `--json` | | Machine-readable output |
| `--limit N`, `--after CURSOR`, `--all` | | Bound, resume or complete a `cell`, `kv` or `blob` listing |
| `--entrance NODE=HOST:PORT` | | Reach these nodes instead of the ones that hold leases. `sql`, `kv` and `queue` only, repeatable |
| `--unsafe-public-advertise` | | Trust a node that advertises a public address |

Storage credentials come from the [process environment](11-configuration.md#storage),
never from a flag.

## Deliver an application

| Command | What it does | Key flags |
| --- | --- | --- |
| `cellule build PROJECT.json` | Compiles the application and writes a package directory | `--output DIR`, `--target TRIPLE` |
| `cellule image build PATH` | Builds a Linux ARM64 unkernel bundle from a Dockerfile or directory | `--name NAME`, `--output DIR`, `--size-mib N`, `--builder IMAGE`, `--json` |
| `cellule image build --from LOCAL_IMAGE` | Packages an existing local Docker image | Same options as above |
| `cellule image inspect NAME_OR_DIR` | Verifies the manifest, disk size, ext4 label and SHA-256 offline | `--json` |
| `cellule candidate DIR` | Runs a private copy of a trusted package to list the code it registers | `--package-sha256 HEX` |
| `cellule deploy DIR` | Uploads the package, then moves the fleet's deployment pointer | `--bucket`, `--endpoint`, `--region` |
| `cellule install DIR` | Downloads one verified executable to a new path | `--bucket`, `--output FILE`, `--target`, `--python-root`, `--node-root` |
| `cellule rpc check` | Compares a generated RPC contract with its descriptor, offline | `--descriptor FILE`, `--inventory FILE`, `--catalog FILE` |

```sh
cellule build examples/native-counter/project.json --output counter-package
cellule deploy counter-package --bucket "$BUCKET" --region "$REGION"
cellule install counter-package --bucket "$BUCKET" --region "$REGION" \
  --output ./counter-v1
```

- `image build` requires Docker, Python 3.10+ and a local builder with `mke2fs`.
  It creates `.cellule/images/NAME` by default. Inspect a relative path with
  `./DIR`. See the [PDF example](../examples/native-unkernel/README.md#extract-text-from-a-pdf).
- `deploy` and `install` require `--bucket`. They do not read `CELLULE_BUCKET`.
- `install` never overwrites a file, and never starts or replaces a process.
- `candidate` runs the application's own startup code with your permissions, so use
  it only on binaries you trust.

[Packaging and deployment](12-packaging-deployment.md) explains the rollout, and
[typed RPC](design/typed-rpc.md) explains the contract files.

## Develop and supervise

| Command | What it does | Key flags |
| --- | --- | --- |
| `cellule dev PROJECT.json` | Builds, runs and reloads the application on one local node | `--host IP`, `--port PORT`, `--logs`, `--no-watch`, `--watch-ignore GLOB` |
| `cellule dev PROJECT.json --clean` | **Destructive.** Deletes this project's local state first | |
| `cellule supervise -- PROGRAM [ARG...]` | Restarts a process that stops answering its health probe. Unix only | `--health-url URL`, `--max-restarts N`, `--shutdown-ms N`, `--json` |

`dev` keeps its state in `.cellule/` beside the project file. A build that fails
leaves the running node alone.

The process behind `supervise` must return the value of
`CELLULE_SUPERVISOR_INSTANCE` in the `x-cellule-supervisor-instance` header of its
health response. See [`examples/python/app.py`](../examples/python/app.py) for one.
Its exit status does not prove that work drained, so read the
[shutdown report](17-operations.md).

## Start a node

```sh
./counter-v1 \
  --bucket "s3://$BUCKET" --region "$REGION" \
  --data-dir /var/lib/counter \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.0.5:8081 \
  --advertise 10.0.0.5:8081
```

| Option | Variable | Meaning |
| --- | --- | --- |
| `--bucket SPEC` | `CELLULE_BUCKET` | Fleet storage |
| `--data-dir PATH` | | Absolute path of the node's disk state. Without it, a node uses a temporary directory |
| `--listen IP:PORT` | `CELLULE_ADDR` | Public application listener, `127.0.0.1:8080` when unset |
| `--internal-listen IP:PORT` | `CELLULE_INTERNAL_ADDR` | Peer and operator listener. Required when `--listen` is not loopback |
| `--advertise HOST:PORT` | `CELLULE_ADVERTISE` | The address that other nodes dial. Needs an explicit internal listener |
| `--trust-forwarded-headers` | `CELLULE_TRUST_FORWARDED_HEADERS` | Take the request's scheme and host from your proxy |
| `--unsafe-public-advertise` | `CELLULE_UNSAFE_PUBLIC_ADVERTISE` | Allow a public advertised address |
| `--expose-errors` | `CELLULE_EXPOSE_ERRORS` | Send a failed handler's error text to the client |
| `--control-plane`, `--no-control-plane` | `CELLULE_CLOUD` | Use the managed control plane's configuration, or not |

Keep the internal listener on a private network, because
[some of its routes need no credentials](14-security-tenancy.md#keep-the-internal-listener-private).
[Configuration](11-configuration.md) lists the remaining variables.

`APPLICATION --provision-sql-namespace PLAN.json` creates a Raft SQL namespace from
a plan, prints the result and exits. It starts no node.

## Check a fleet

| Command | What it does | Key flags |
| --- | --- | --- |
| `cellule diagnose` | Tests the bucket's conditional writes, then sends every live node a signed probe | `--peer NODE_ID`, `--read-only` |
| `cellule cell list [CLASS]` | Lists the cells that have state in the bucket | Listing flags |
| `cellule cell gc --dry-run [CLASS]` | Reports superseded epochs that could be reclaimed. It deletes nothing | `--grace-secs N` |

```sh
cellule diagnose --bucket "s3://$BUCKET"
cellule cell list Counter --bucket "s3://$BUCKET" --limit 20
```

`diagnose` writes and deletes one small object, unless you pass `--read-only`. It
prints one row per check and exits with a failure when any check fails.

Nodes reclaim superseded epochs only when you set
[`CELLULE_LTX_RETENTION_SECS`](11-configuration.md#durability).

## Read and change application data

`sql`, `kv` and `queue` reach the cell's owner through a signed request, so at least
one node must be running. `blob` reads and writes the bucket directly.

### SQL

| Command | What it does | Key flags |
| --- | --- | --- |
| `cellule sql execute DATABASE` | Runs SQL and prints the rows. **It can change or drop data** | `--command SQL` or `--file PATH` |
| `cellule sql migrations list DATABASE` | Lists migrations that are not applied | |
| `cellule sql migrations apply DATABASE` | Applies `NNNN_description.sql` files in order | |

```sh
cellule sql execute orders --command "SELECT count(*) FROM orders" \
  --bucket "s3://$BUCKET"
```

`DATABASE` is the `database_id` of an `sql` binding in a native `project.json`, or a
`database_name` in the `sql_databases` of a `wrangler.jsonc`. Pass the file or its
directory as the last argument, or run the command there. Migrations live in
`migrations/`. A `project.json` with several databases cannot hold migrations.

### KV

| Command | What it does | Key flags |
| --- | --- | --- |
| `cellule kv get NAMESPACE KEY` | Writes the value to stdout, byte for byte | |
| `cellule kv put NAMESPACE KEY [VALUE]` | Stores a value | `--path FILE`, `--ttl SECONDS`, `--expiration SECONDS`, `--metadata JSON` |
| `cellule kv delete NAMESPACE KEY...` | **Destructive.** Deletes keys | |
| `cellule kv list NAMESPACE` | Lists keys | `--prefix P`, listing flags |
| `cellule kv info NAMESPACE` | Counts live keys, their bytes and stored rows | |
| `cellule kv bulk get\|put NAMESPACE [FILE]` | Exports or imports keys in Wrangler's JSON format | |
| `cellule kv bulk delete NAMESPACE FILE` | **Destructive.** Deletes every key named in a JSON array | |

### Queue

| Command | What it does | Key flags |
| --- | --- | --- |
| `cellule queue info QUEUE` | Reports the backlog and delivery state | |
| `cellule queue peek QUEUE` | Reads the head messages without consuming them | `--limit N`, up to 100 |
| `cellule queue pause\|resume QUEUE` | Stops or restarts delivery. Producers keep sending | |
| `cellule queue redrive QUEUE` | Returns dead-lettered messages to the queues they came from | `--limit N`, up to 100 |
| `cellule queue purge QUEUE --force` | **Destructive.** Deletes the backlog | `--force` is required |

### Blob

| Command | What it does | Key flags |
| --- | --- | --- |
| `cellule blob get BUCKET KEY` | Writes the object to stdout, byte for byte | |
| `cellule blob head BUCKET KEY` | Prints the object's metadata | `--json` |
| `cellule blob put BUCKET KEY` | Stores an object | `--path FILE` or `--pipe`, `--content-type VALUE`, `--metadata JSON` |
| `cellule blob list BUCKET` | Lists objects | `--prefix P`, listing flags |
| `cellule blob delete BUCKET KEY...` | **Destructive.** Deletes objects | |

`BUCKET` is the binding's `bucket_name`, not the fleet bucket.

## Manage event delivery

Start here when [events](26-event-delivery.md) are late or blocked. A source is the
cell that publishes, and its `SCOPE` is its class and ID. A binding file holds the
stream binding that your application deploys.

| Command | What it does |
| --- | --- |
| `cellule event inventory [SCOPE]` | Lists catalogs, streams and sources. With a scope, one `--page` of `resources`, `producers` or `history` |
| `cellule event metrics` | Samples backlog, lag and retention across the fleet, as Prometheus text or `--json` |
| `cellule outbox census [CLASS]` | Finds sources that still hold unsent events |
| `cellule outbox inspect SCOPE` | Shows each lane's backlog and the reason that it is blocked |
| `cellule outbox retry SCOPE` | Resumes a blocked lane. It never skips an event |
| `cellule stream list` | Lists the streams of a `--tenant` and an `--application` |
| `cellule stream describe\|sources\|read` | Shows one stream, the sources that it has seen, or its events |
| `cellule subscription list\|describe` | Shows checkpoints, lag and leases |
| `cellule subscription pause\|resume NAME` | Stops or restarts one subscription |
| `cellule outbox\|stream status\|audit` | Looks up the receipt of an earlier change |

```sh
cellule outbox census --bucket "s3://$BUCKET"
cellule outbox inspect "$SCOPE" --json --bucket "s3://$BUCKET" \
  | jq 'first(.lanes[] | select(.blocked_reason)) | .revision' > revision.json
OPERATION=$(openssl rand -hex 16)   # reuse it if the reply is lost
cellule outbox retry "$SCOPE" --expected revision.json --operation "$OPERATION" \
  --reason "destination grant restored" --bucket "s3://$BUCKET"
```

These commands discard events or state, and each one needs its confirmation flag:

| Destructive command | What is lost | Confirmation |
| --- | --- | --- |
| `cellule outbox destroy SCOPE` | The source cell's state and its unsent events | `--confirm-destroy`, `--data-loss TEXT` |
| `cellule outbox recreate SCOPE` | What remains of a destroyed source. It starts again, empty | `--confirm-recreate` |
| `cellule subscription reset NAME` | The old position. Events are skipped or delivered again | `--confirm-reset`, `--cursor TOKEN` |
| `cellule subscription delete NAME` | The checkpoint. `--force` also drops pending progress | `--confirm-delete` |
| `cellule stream retire` | The stream. `--force` can strand events that sources still hold | `--confirm-retire`, and `--procedure TEXT` or `--force --data-loss TEXT` |

Every change carries an `--operation` ID of 32 lowercase hexadecimal digits and a
`--reason`. When a reply is lost, repeat the identical command or ask for its status.
A new ID is a new change.

`event`, `outbox` and `stream` reads can restore cold cells, and delivery then
continues. Their pages show live state. They are not a snapshot, and they do not
prove that everything drained.

## Manage a Raft fleet

`cellule raft fleet` talks to the [management API](../crates/cellule-admin/README.md),
not to the bucket. [Multi-Raft](design/multi-raft/README.md) is experimental.

```sh
export CELLULE_ADMIN_URL=https://console.internal.example
export CELLULE_ADMIN_TOKEN=...
cellule raft fleet status --fleet production --json
```

| Command | What it does |
| --- | --- |
| `status` | Shows the catalog ID, revision, placement operation and automation hold |
| `operation review-hold ID --request-id REQUEST --expected-revision R --catalog-id CATALOG` | Records [operator review](design/multi-raft/quorum-operations.md#management-api-cli-and-console) before a fresh health check |
| `discovery status`, `discovery members`, `discovery diagnose` | Reads [local Foca observations](design/multi-raft/discovery-operations.md) and paginates peers with `--limit` and `--cursor` |
| `discovery set-mode --plan REQUEST.json` | Changes Foca policy on one observer with the `fleet_discovery` grant |
| `rebalance --keep NODE,... --policy FILE` | Moves replicas onto the nodes that you keep |
| `operation status\|progress\|wait\|cancel ID` | Follows or cancels one operation |
| `nodes add\|qualify\|activate` | Adds a node to the fleet |
| `nodes evacuate\|prepare-removal` | Moves replicas off a node |
| `nodes stop\|remove` | **Destructive.** Ends a node's membership |
| `nodes prepare-maintenance\|stop-maintenance\|return-maintenance\|resume-maintenance` | Takes a node out for maintenance, then brings it back |
| `first-group standby\|reserve\|publish\|archive\|apply` | Creates a namespace's first group |
| `transition basis\|admit\|prepare\|...\|activate` | Splits or merges cell groups |
| `transition retire-source` | **Destructive.** Removes the source group after a transition |
| `group park\|park-status\|wake` | Parks an idle group in the bucket, or wakes it |

- Pass `--fleet` and a token, from `CELLULE_ADMIN_TOKEN` or `--token-file`, every time.
- Copy `--catalog-id` from `status` into every other command. It stops an old command
  from reaching a replacement fleet.
- After an unknown outcome, repeat the same IDs, revision and file. The CLI never
  retries a change for you.
- When `--wait` expires, the operation keeps running.

For `discovery set-mode`, copy `catalog_id`, `observer` and non-null `mode_basis`
from that observer's `discovery status --json` into the plan. Set `expected_revision`
to `observed_revision`. Add a fresh nonzero `request_id` (32 lowercase hex digits),
a single-line `reason` (1–160 bytes) and `mode` (`targeted_only`, `observe_only` or
`active`).

Use the same observer and audit store for retries. A repeat reports
the original outcome without sending another command. Read status again to
verify the current mode and generation. A restart uses the configured policy.

| Exit code | Meaning |
| --- | --- |
| 0 | Success |
| 2 | Invalid input |
| 3 | Conflict, such as a stale revision |
| 4 | Blocked, cancelled, not authorized or not supported |
| 5 | Unavailable, busy or not found, or the outcome is unknown |
| 6 | The wait timed out |

[Fleet operations](design/multi-raft/fleet-operations.md) has the order of the steps.

## Connect to the managed control plane

These commands matter only when you use the hosted service. A self-managed fleet
needs none of them.

| Command | What it does | Key flags |
| --- | --- | --- |
| `cellule connect` | Enrolls this installation | `--env`, `--control-url`, `--force` |
| `cellule credentials refresh` | Rotates the installation's credential. Running processes reload | |
| `cellule token` | Prints the fleet's deploy token. Treat the output as a secret | `--format shell` |
| `cellule disconnect --yes` | **Destructive.** Revokes the installation. Stop its processes first | `--yes` is required |

## Use commands in scripts

- Stdout carries only the answer. Progress, warnings and notes go to stderr.
- A listing that stops at `--limit` says so on stderr and prints the cursor that
  continues it.
- Any command except `raft fleet` signals failure with a nonzero exit status and no
  further meaning.
- A timeout leaves the outcome of a change unknown. Read the state before you repeat
  it. No command retries a change on its own.

## Code map

| Commands | Source |
| --- | --- |
| Dispatch, `build`, `deploy`, `install` | [native_deploy/cli.rs](../crates/cellule/cli/native_deploy/cli.rs) |
| `candidate`, `dev`, `rpc` | [native_deploy](../crates/cellule/cli/native_deploy) |
| Node options and `diagnose` | [daemon.rs](../crates/cellule/cli/daemon.rs) |
| Shared flags | [cli_options.rs](../crates/cellule/cli/cli_options.rs) |
| `cell`, `sql`, `kv`, `queue`, `blob` | [cell_cli.rs](../crates/cellule/cli/cell_cli.rs), [sql_cli.rs](../crates/cellule/cli/sql_cli.rs), [kv_cli.rs](../crates/cellule/cli/kv_cli.rs), [queue_cli.rs](../crates/cellule/cli/queue_cli.rs), [blob_cli.rs](../crates/cellule/cli/blob_cli.rs) |
| `event`, `outbox`, `stream`, `subscription` | [event_cli.rs](../crates/cellule/cli/event_cli.rs), [outbox_cli.rs](../crates/cellule/cli/outbox_cli.rs), [stream_cli.rs](../crates/cellule/cli/stream_cli.rs) |
| `raft fleet` | [raft_cli](../crates/cellule/cli/raft_cli) |
| `supervise` | [supervise](../crates/cellule/cli/supervise) |
| Managed control plane | [managed.rs](../crates/cellule/node/managed.rs) |
