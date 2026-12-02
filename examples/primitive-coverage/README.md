<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Primitive coverage application

This is the representative application for CG-17 primitive coverage. It is an
ordinary compiled daemon: one `Host` registration, the public SDK, and two
cell-group Raft namespaces on three voters. The
[primitive runner](../../docs/design/multi-raft/cell-groups/primitive-runner.md)
starts it as every voter of an execution. The application serves SQL and KV.
The `native_cell_groups_primitives` cases drive the SQL and KV retry slices.

## What it serves

Each voter hosts two namespaces, each with one all-range RF3 group.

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
its replica of each group. During managed startup, `POST /capacity` returns this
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

The KV handlers expose the public binding's get, metadata and bulk reads,
text, bytes and stream puts, deletes, and cursor pagination. The SDK method
name has the prefix `kv-` and the HTTP paths use
`POST /{native|axum}/kv/{operation}`. Each request carries a `path`, a
`binding` and a tagged `operation` object. Large byte and stream results
include the byte count and SHA-256 digest. For example, use this body with
the `/native/kv/put-text` route. [KV handler](kv.rs)

```json
{
  "path": "native",
  "binding": "KV0",
  "operation": {
    "name": "put-text",
    "key": "example",
    "text": "value",
    "options": {"expiration_ttl": 60, "metadata": {"version": 1}}
  }
}
```

The stateless KV routes expose an unresolved error when a binding call's
outcome is unknown. A `put-text` request can carry its enrolled history,
client, sequence and retry horizon to reconcile that exact write.

## Configuration

`CELLAR_PRIMITIVE_COVERAGE` names a JSON file the runner writes for each
voter. It holds the voter's slot, the namespace mode (`managed` or
`unmanaged`), the binding target (`sql` by default or `kv`), the image form,
durability minimum, the initial voters' identities and peer endpoints, an
optional managed standby, the RustFS bucket and prefix, and the paths of the
private bearer-token and version-key files. In managed mode, one voter's `admin`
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
