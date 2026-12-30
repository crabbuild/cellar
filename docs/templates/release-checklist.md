<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Release checklist template

Use it to decide whether one exact build goes to production.

Copy it into the release record, outside this repository. Mark each gate **pass**, **fail**
or **open**, and link the proof. A green build is not proof that data survives a failure.

## What you are releasing

| Item | Value |
| --- | --- |
| Source commit, and package digest | |
| Target platform and toolchain | |
| Object store, and its version | |
| Nodes, zones and durability mode | |
| Options that differ from the last release | Leave out every secret |
| Load, RPO and RTO that it must meet | |

## Gates

| Gate | Result | Proof, and who checked it |
| --- | --- | --- |
| Business rules, repeated commands and permissions | Open | |
| The package in production is the one that you tested | Open | |
| Old and new versions work together, and rollback works | Open | |
| `cellule diagnose` passes with the production credentials | Open | |
| Expected load, overload, and one node missing | Open | |
| A node, a zone and the object store fail during writes | Open | |
| Every acknowledged command is found after the failures | Open | |
| Tenants stay apart, and credentials can be rotated | Open | |
| Dashboards and alerts work | Open | |
| A backup was restored, within the RPO and RTO | Open | |
| Shutdown reports are complete | Open | |
| On-call and rollback owners are named | Open | |

[Production readiness](../21-production-readiness.md) explains how to prove each gate.

## Decision

| Item | Value |
| --- | --- |
| Result | Go, no-go, or go with exceptions |
| Decided by, and when | |
| Allowed load and scope | |
| Exceptions | Reason, owner, and the date when each one ends |
| Stop the rollout when | The signals and limits that halt it |
| Previous package, kept for rollback | |
