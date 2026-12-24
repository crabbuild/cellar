<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Choose a fleet topology

Decide how many nodes to run, where to place them, and which failures your fleet
must survive.

![Authenticated ingress routes to three nodes in separate failure domains. The nodes share a peer network and one object store.](diagrams/fleet-topology.svg)

## Pick a shape

Start with three nodes, each in a different zone of one region.

| Shape | A write waits for | You can lose this and keep every acknowledged write |
| --- | --- | --- |
| One node | The object store | The node and its disk. Cells stay unavailable until a replacement starts. |
| Two nodes, one zone | One follower | Either node |
| Three nodes, one zone | Two followers | Any two nodes |
| Three zones, one node in each | Two followers in other zones | Any two zones |

Every row assumes that the object store survives. It holds cell history, ownership
and leases, so losing it means [restoring a backup](18-recovery-backup.md).

## Know how many copies protect a write

The owner streams each commit to at most two followers. All of them must sync it
before the reply leaves. Otherwise the reply waits for the object-store upload.

```text
 live nodes    followers    the reply waits for the first of
 1             0            upload
 2             1            that follower, or the upload
 3 or more     2            both followers, or the upload
```

Ordinary followers pre-size [log segments](../crates/cellar/durability/log/follower_wal.rs)
and publish new segments with a durable directory entry and checkpoint.
For later appends they sync the data and descriptor, then sync publication
marks before replying. Recovery can discard an interrupted final append. Large batches and followers with protected
spool budgets use individual commit files.

An ordinary fleet does not look at zones when it picks followers:

- **One node in each zone** puts every follower in another zone.
- **Several nodes in a zone** can put the owner and both followers in that zone.
  Set `CELLAR_DURABILITY=bucket`, or use the experimental
  [protected profile](design/fleet-durability.md#protected-profile) with
  `distinct_zones`.

[Fleet durability](design/fleet-durability.md) explains the proofs and lists what
each failure can lose.

## Start the nodes

Run the same executable on every node. Change only the name and the addresses:

```sh
CELLAR_NODE=node-a ./my-app \
  --bucket s3://cells/production \
  --data-dir /var/lib/cellar \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.1.11:8081 \
  --advertise 10.0.1.11:8081
```

Then check the bucket and every live node from one place:

```sh
cellar diagnose --bucket s3://cells/production
```

```text
ok bucket s3://cells
ok bucket conditional write: create, reject-create, update, reject-stale
ok fleet: 3 node lease(s) enumerated
ok peer node-a at 10.0.1.11:8081: (signed direct probe) protocol=1 owned_cells=41 ...
```

Send public traffic to any ready node. A node forwards a request to the cell's
owner, so the load balancer needs no knowledge of cells. Probe
`GET /.well-known/cellar/health` on the public listener.

## Give each node what it needs

| Need | Reason | Option |
| --- | --- | --- |
| A stable, unique name | A restarted node finds its own lease and log | `CELLAR_NODE` |
| A persistent, private directory | It holds SQLite files and follower logs for other nodes | `--data-dir` |
| A private address that every peer can reach | Peers forward requests and stream commits | `--internal-listen`, `--advertise` |
| Read and write access to the bucket | Ownership, leases and uploads live there | Standard provider credentials |
| A synchronized clock | Nodes compare lease expiry with their own clock | Your operating system |
| A stop grace longer than the shutdown budget | Otherwise the drain is cut short | `CELLAR_SHUTDOWN_TOTAL_MS` |

Never let two orchestrators assign the same node name, and never share a data
directory. A second process on the same directory fails to start.

## Check what the nodes share

| Shared part | Requirement | If it is missing |
| --- | --- | --- |
| Object store | Conditional writes and ranged reads | The node refuses to start |
| Peer network | Private, or encrypted by your own proxy or overlay | Cellar signs peer requests but does not encrypt them |
| Internal listener | Reachable by peers and operators only | Anyone who reaches it can read state, evict cells or stop the node |
| Executable | The same build on every node | Nodes refuse formats they do not know |
| Bucket prefix | One per fleet | Two fleets on one prefix share ownership records |

A prefix separates data, not permissions. Give production and staging different
credentials. See [security and tenancy](14-security-tenancy.md).

## Limits

- Cellar runs one fleet in one region. It has no active-active mode across regions.
- Adding nodes spreads cells. It does not split one busy cell, which stays on one
  owner. See [capacity and scaling](16-capacity-scaling.md).
- Moving an owner takes time. Expect a short pause for a cell whose node fails,
  while its lease expires and its log is recovered.
- Cells in a [Raft cell group](design/multi-raft/README.md) follow different
  placement rules: three voters, and a fleet catalog that moves them.

## Related guides

| To | Read |
| --- | --- |
| Start, roll and stop nodes | [Operations](17-operations.md) |
| Plan for failures and test a restore | [Recovery and backup](18-recovery-backup.md) |
| Package and publish the executable | [Packaging and deployment](12-packaging-deployment.md) |
| Find every option | [Configuration](11-configuration.md) |
