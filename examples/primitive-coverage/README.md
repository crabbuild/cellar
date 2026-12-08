<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Primitive coverage application

This is the representative application for CG-17 primitive coverage. It is an
ordinary compiled daemon: one `Host` registration, the public SDK, and cell-group Raft namespaces on three voters. The
[primitive runner](../../docs/design/multi-raft/cell-groups/primitive-runner.md)
starts it as every voter of an execution. The application serves SQL, KV and
Queue. The `native_cell_groups_primitives` cases drive those binding paths.

## What it serves

Each namespace has one all-range RF3 group. A Queue deployment includes
separate source and dead-letter namespaces.

- **`Probe`**, a registered Raft class. Each of its JSON cell RPC operations
  calls the selected binding and retains its result in the command receipt.
- **The selected binding class** serves either the SQL databases
  `primitive/d0` and `primitive/d1` (`DB0` and `DB1`) or the KV namespaces
  `primitive/k0` and `primitive/k1` (`KV0` and `KV1`).

Every SQL path calls the same scripted operations, with its own tables in
the shared database. [SQL handler](sql.rs)

| Path | Route | Identity |
| --- | --- | --- |
| `sdk` | `POST /sdk/{p0,p1}/{operation}` on the ingress listener: a canonical command to a probe cell | The `x-command-id` command ID; a retry replays the receipt |
| `native` | `POST /native/sql/{operation}` on the public listener, served by the native fetch handler | The request's operation key, recorded in the same batch as a write |
| `axum` | `POST /axum/sql/{operation}` on the same listener, served by `AxumApplication` | As `native` |

A typed SQL failure answers 422 on the HTTP paths and is the committed result
of a probe command. A dispatch failure answers 503 or fails the command,
because whether it committed is unknown; only the original identity can
reconcile it. Results carry only values a caller can predict: rows, change
counts, bookmarks and error families.

A command may carry `x-command-timeout-ms`, at most a minute. In an S3-minimum
namespace a probe command waits for archive coverage of its checkpoint, of each
dependent binding call and of its own receipt, which can exceed the SDK's
five-second default. The ingress listener also serves `POST /enroll/{p0,p1}` to
create probe cells and `GET /observe`, which reports this voter's deployment and
its replica of each group. During
managed startup, `POST /capacity` returns this
voter's capacity attestation: the runner supplies the limits it verified and the
evidence naming them, and the voter supplies its observed boot and profile.
`POST /transfer/{namespace}` requests that the current leader hand off to the
`member` in the observed `term`. An accepted request returns 202. The caller
checks the new leader and term through `/observe` on multiple replicas.
`GET /observe/{namespace}` samples a single local group so the driver can
follow one group after the same process has left another.
`GET /membership/{namespace}` returns the member that supplied the fresh
quorum observation, the committed revision and the incoming, outgoing and
learner sets.
Every route needs the bearer token.

### Focused KV run

Use the same platform arguments as a regular runner execution and select one
deployment with `--entry kv-binding --scenario retry --only kv-binding-retry-mmq1
--probe kv-public-binding`. The probe uses the same SDK command route and the
ordinary native and Axum `/kv/{operation}` routes. It verifies metadata, bulk
reads, an external streamed value, cursor continuation, the TTL assigned by
the write, and single and bulk deletes. The runner records the exact test and
its deployment as a diagnostic. Conditional edits, observed expiry and
same-identity retry remain separate acceptance work.

## Configuration

`CELLAR_PRIMITIVE_COVERAGE` names a JSON file the runner writes for each
voter. It holds the voter's slot, the namespace mode (`managed` or
`unmanaged`), the binding target (`sql` by default or `kv`), the image form,
durability minimum, the initial voters' identities and peer endpoints, an
optional managed standby, the RustFS bucket and prefix, and the paths of the
private bearer-token and version-key files. In managed mode, one voter's `admin`
voter. It holds the voter's slot, the optional `binding` selector (`sql` by
default or `kv`), the namespace mode (`managed` or
`unmanaged`), image form, durability minimum, the three voters' identities and
peer endpoints, the RustFS bucket and prefix, and the paths of the private
bearer-token and version-key files. In managed mode, one voter's `admin`
names the fleet operator API's listener and its private state directory. S3
credentials come from `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. The
daemon's own options select its data directory, listeners and node bucket.

Provision once, before any voter starts:

```sh
CELLAR_PRIMITIVE_COVERAGE=/private/slot-0.json \
  cellar-primitive-coverage provision /private/provision
```

- **Managed** declares the fleet, both namespaces and the configured nodes. The
  voter with `admin` serves the fleet operator API: the management server's
  existing-root connection, which names each namespace's durability minimum,
  with that running voter as its node observer. Once the three initial voters
  have started, the runner's compiled CLI admits their capacity
  (`cellar raft fleet nodes qualify` and `activate`) and creates each
  namespace's first group (`cellar raft fleet first-group apply`), replaying
  any request whose outcome is unknown. Each initial voter waits for both
  groups, starts them and grants its peers their namespace origins. A managed
  standby can boot and attest capacity later. Its observation has an empty
  group list until it joins a group through fleet membership control.
  For a four-slot deployment the operator listener serves
  `POST /primitive/replacement/reserve` and
  `POST /primitive/replacement/advance`. Reservation uses the caller's fleet
  and membership revisions and its attestation of the standby boot.
  The caller retains the original reservation identity and request across
  ambiguous replies, checks for a settled `Complete` turn, then observes
  quorum membership independently on the joined voter.
  After the replacement restarts, the leader runner asks the surviving
  voters to install the configured standby origin through the authenticated
  fixture ingress. Each survivor first observes the standby's current boot.
  The SQL case then sends the original Axum session bookmark to the
  replacement while a surviving voter leads the SQL group.
- **Unmanaged** publishes each namespace's group and initializes its archive.
  Each voter lists its peers and their namespace origins in its configuration.

Then start each voter:

```sh
CELLAR_PRIMITIVE_COVERAGE=/private/slot-0.json CELLAR_NODE=primitive-0 \
  cellar-primitive-coverage --data-dir /private/slot-0 \
  --listen 127.0.0.1:PUBLIC --internal-listen 127.0.0.1:PEER \
  --bucket s3://BUCKET/run/node --endpoint http://127.0.0.1:RUSTFS --region us-east-1
```

Build it with the workspace:

```sh
cargo build --locked -p cellar-primitive-coverage
```

## Limits

The runner uses the public TLS fixtures in
`crates/cellar/transport/tcp/fixtures`. On the Docker platform, each capacity
attestation carries the limits the runner read from that voter's cgroup. On
the development platform it declares the requested one-CPU and 3-GiB budget,
which nothing enforces on native processes, so development runs check flow and
evidence shape only and are never primitive evidence. The Docker image builds
this application with the CLI and test executable; see
[the runner's Docker platform](../../tools/multi-raft/README.md#primitive-runner-docker-platform).
