<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Incident record template

Use it from the first minute of an incident that affects data, ownership or availability.

**Save the facts before you change anything.** Do not delete leases, logs, disks or bucket
objects to make a node start. Keep secrets and customer data out of this record.

## Summary

| Item | Value |
| --- | --- |
| ID, severity and lead | |
| Started, detected, contained and recovered | Times with a time zone |
| Version, nodes and object store | |
| Who was affected | Tenants and operations |
| Operations that failed, were late, or have an **unknown** result | One count for each |

## What Cellule reported

| Item | Value |
| --- | --- |
| [Outcome of each node](../17-operations.md#read-the-shutdown-report) | `stopped`, `cancelled`, `fenced`, `core_failed` or `replication_failed`, with the reason |
| Shutdown report | The whole report. Note a missing one too, because it proves nothing |
| `GET /state` from the other nodes | |
| Logs around the first failure | |

## What you kept

| Item | Where it is |
| --- | --- |
| Local disks of the affected nodes | |
| Bucket objects: leases, node logs and cell history | |
| List of commands that clients sent | |

## Timeline

| Time | Who | What they saw or changed | Result |
| --- | --- | --- | --- |
| | | | |

## Resume

Let traffic back only when each line is true:

- [ ] The node reports ready, and the cause is known.
- [ ] Every acknowledged command is present.
- [ ] Every command without an answer is resolved, or listed with an owner.
- [ ] A new write succeeds and survives a restart.

## Afterwards

| Item | Value |
| --- | --- |
| Data lost and time to recover, against the RPO and RTO | |
| Cause, and how you know | |
| Check that would have caught it | A row in [production readiness](../21-production-readiness.md) |
| Follow-ups | Task, owner and date |

Guides: [operations](../17-operations.md#triage-a-failure) and
[recovery](../18-recovery-backup.md).
