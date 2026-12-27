# Operate

Trace one request through logs, health checks and storage evidence to decide how to recover service.

## Triage a write that timed out

| Last observation | Collect next | Decision |
| --- | --- | --- |
| Ingress accepted a request | Target name, caller operation ID and routing outcome | Establish whether dispatch reached the owner |
| SQLite changed | Position, epoch and applicable proof requirement | Check publication and authority before treating it as acknowledged |
| A receipt exists | Original input, stored result and retention horizon | Reconcile the operation without applying another effect |
| The owner has gone away | Last acknowledged position and surviving durable copies | Follow the [recovery procedure](../../../../docs/18-recovery-backup.md) |

## Read a shutdown report

```mermaid
flowchart TD
    A[Stop ingress] --> B[Drain accepted work]
    B --> C[Quiesce the log]
    C --> D[Close local durability]
    D --> E[Check shutdown report]
```

Start the [embedded host](../../../../examples/embedded-node/README.md), increment its counter, wait for the response, then stop with Ctrl-C. Find the following fields in the final output.

```json
{
  "outcome": "stopped",
  "ingress_drained": true,
  "application_work_drained": true,
  "cells_drained": true
}
```

- Check for pending dispatches and drain timeouts. A missing report leaves shutdown unverified.
- Restart with the same directory and read the previous counter before admitting traffic.
- Use the [fleet recovery drill](../../../../examples/distributed-fleet/README.md) to test loss of the owner.
