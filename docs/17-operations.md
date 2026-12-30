<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Operate a fleet

Start nodes, replace them one at a time, and act when one stops by itself.

[Start](#start-a-node) · [Check](#check-readiness) ·
[Stop](#stop-a-node) · [Read the report](#read-the-shutdown-report) ·
[Roll a new version](#roll-a-new-version) · [Unstick a drain](#unstick-a-drain) ·
[Fenced nodes](#handle-a-fenced-node) · [Triage](#triage-a-failure)

The examples call the public listener on port 8080 and the internal listener on
port 8081. **Keep the internal listener private.** Anyone who reaches it can stop
the node without a credential.

## Start a node

```sh
CELLULE_NODE=node-a CELLULE_SHUTDOWN_REPORT_JSON=1 ./my-app \
  --bucket s3://cells/production \
  --data-dir /var/lib/cellule \
  --listen 0.0.0.0:8080 \
  --internal-listen 10.0.1.11:8081 \
  --advertise 10.0.1.11:8081
```

```text
cellule listening on 0.0.0.0:8080 (ownership=s3)
cellule internal listening on 10.0.1.11:8081 (advertise=10.0.1.11:8081)
```

Run the executable under a process supervisor such as systemd or your container
platform, with these two settings:

- **Stop grace:** longer than `CELLULE_SHUTDOWN_TOTAL_MS`. A shorter grace kills the
  node in the middle of a drain.
- **Restart policy:** restart on failure, with the same node name and data
  directory.

If the node refuses to start, keep its directory, lease and logs. Check
credentials, the bucket and the peer network first. Deleting state to get past an
error can destroy the only copy of a recent write. See
[recovery and backup](18-recovery-backup.md).

## Check readiness

```sh
curl -i http://10.0.1.11:8080/.well-known/cellule/health
```

| Reply | Meaning |
| --- | --- |
| `200 {"ok":true}` | Send traffic to this node |
| `503 {"ok":false}` | Not ready yet, or the node lost its authority |

A new node reports ready only when no other node is in the middle of a handoff. This
keeps a rolling deployment from draining two nodes at once. If readiness stays
closed, look for the `ready_gate_expired` log event. It names the reason and the
node that holds up the fleet.

Readiness does not prove that your application works. Send one authenticated read
and one write after each start.

## Stop a node

| You want to | Mode | Command |
| --- | --- | --- |
| Remove the node, or replace it with another | Handoff | Send `SIGTERM`, or `POST /shutdown` |
| Restart the same node on the same disk and address | Preserve | `POST /shutdown?handoff=preserve` |

```sh
curl -X POST http://10.0.1.11:8081/shutdown
```

![The node closes public admission, drains events, drains cells and calls, settles durability, then closes and joins its work before you inspect the report. When the drain budget expires, the report is incomplete.](diagrams/shutdown-flow.svg)

While it drains, the node answers new public requests with 503, `Retry-After` and
`Connection: close`, so your load balancer moves on.

- **A stop waits for accepted work.** The node finishes the requests that it accepted
  before the stop, within its drain budget. It answers its peers until it has handed
  off the cells that they call.
- **Handoff needs a receiver.** Keep at least one ready node that is not draining.
  If every node stops at once, the last one waits for a successor that never comes.
- **Preserve keeps ownership.** No other node takes the cells, so start the same
  node again soon. Once its accepted work is done, the node refuses its peers too.

## Read the shutdown report

With `CELLULE_SHUTDOWN_REPORT_JSON=1`, the node prints one JSON line before it exits:

```json
{
  "event": "daemon_node_stopped",
  "outcome": "stopped",
  "mode": "handoff",
  "ingress_drained": true,
  "application_work_drained": true,
  "pending_application_events": 0,
  "cells_drained": true,
  "pending_dispatches": 0,
  "log_quiesced": true,
  "local_durability_closed": true,
  "clean_reload_prepared": false,
  "drain_timed_out": false,
  "deadline_elapsed": false
}
```

Save the line and test it. The stop was graceful only if this succeeds:

```sh
jq -e '.outcome == "stopped"
  and .ingress_drained and .application_work_drained and .cells_drained
  and .pending_application_events == 0 and .pending_dispatches == 0
  and .log_quiesced and .local_durability_closed
  and (.drain_timed_out or .deadline_elapsed | not)
  and (.mode == "handoff" or .clean_reload_prepared)' shutdown.json
```

Exit status 0 is not enough: an incomplete drain also exits with 0. An incomplete
stop loses no acknowledged write, but other nodes must first wait for the lease to
expire and recover the log. An embedded host reads the same facts from
[`ShutdownReport`](../crates/cellule/node/lifecycle.rs).

## Roll a new version

Replace one node at a time:

1. Publish and install the executable. See
   [packaging and deployment](12-packaging-deployment.md).
2. Check the fleet with `cellule diagnose --bucket s3://cells/production`.
3. Stop one node with a handoff, and test its report.
4. Start the new version with the same name, directory and addresses.
5. Wait for a 200 from its health endpoint, then send a test read and write.
6. Go on to the next node.

**Stop the rollout** when a report is incomplete, when readiness stays closed, or
when the test write fails. Nodes do take turns by themselves, but a node that waits
too long for its turn drains anyway. Do not rely on that to roll two at once.

## Unstick a drain

`shutdown_handoff_stalled` or `shutdown_handoff_not_started` in the log means that
the drain ran out of time. During the next stop, ask which cells hold it up:

```sh
curl -s http://10.0.1.11:8081/state \
  | jq '.drainPins[] | {cell, evictionRefusal, alarmFiring, activeRequestCount}'
```

| You see | Cause | What to do |
| --- | --- | --- |
| `activeRequestCount` above zero | A request or background task still runs | Shorten it, or raise `CELLULE_SHUTDOWN_TOTAL_MS` |
| `alarmFiring` is true | An alarm handler still runs | Wait for it to finish |
| `alarm_uncovered` | The alarm has no durable wake-up record of its own yet. This is normal for a few seconds after an alarm moves | If it stays, check the object store. A node without a bucket must use Preserve |
| Nothing pinned, and cells remain | No node can take them | Start a node, or check that the others are ready |

Never delete application work to finish a drain.

## Handle a fenced node

A node stops itself when it can no longer prove that it holds its lease. This
protects your data: another node may already own the cells.

```json
{"event": "daemon_node_stopped", "outcome": "fenced", "fence_code": 3, "reason": "node_lease_expired"}
```

| `reason` | Likely cause | Check |
| --- | --- | --- |
| `node_lease_expired` | The node could not renew in time | Object-store latency, CPU starvation, a paused machine |
| `node_lease_missing` | Something deleted the lease | Bucket lifecycle rules and cleanup scripts |
| `node_lease_mismatch` | Another process took the name | Two processes with the same `CELLULE_NODE` |

1. Find the cause before you restart. A node that fences repeatedly moves its cells
   each time.
2. Start it again with the same name and directory. It recovers its own log first.
3. Reconcile commands that had no reply. They may have committed.

## Triage a failure

| Symptom | Do this first | Safe to resume when |
| --- | --- | --- |
| `fenced` | Find the cause, as above | The node is ready and a test write succeeds |
| `core_failed` | Keep the logs, and take the node out of traffic | A fixed build passes your tests |
| `replication_failed` | Check the disk, the bucket and the peers | `cellule diagnose` passes and receipts match |
| Many 503 replies, or slow requests | [Find the limit](16-capacity-scaling.md#see-what-limits-you) | Latency and backlog are back to normal |
| Disk full | Add space. Do not delete files under the data directory | Reads and writes succeed again |
| Recovery reports missing writes | Keep every disk and object. Follow [recovery](18-recovery-backup.md) | The missing copy returns, or you restored a backup |

A client that got no reply must look up its receipt or retry with the **same**
command ID. A new ID can apply the change twice.

Record what happened with the
[incident template](templates/incident-record.md).

## Keep the fleet healthy

| Check | Why |
| --- | --- |
| `durability.owner.reason` in `/state` is `at_target` | Anything else means fewer copies or slower writes. See [fleet durability](design/fleet-durability.md#use-it) |
| Free disk on every node | The node holds databases, cached copies and logs for its peers |
| Overdue alarms and queue backlog | They grow silently when handlers fail |
| A restore drill | An untested backup is a guess. See [how to run one](18-recovery-backup.md) |
| Credentials rotate on one node first | A wrong credential fences every node that uses it |

The [management console](../crates/cellule-admin/README.md) shows nodes, cells and
backlogs, and records who stopped what.

## Limits

- Cellule never starts a replacement machine. Your supervisor or platform does.
- Nodes that host Raft groups need an extra proof before they stop. Follow the
  [Raft fleet steps](design/multi-raft/fleet-operations.md) for them.
