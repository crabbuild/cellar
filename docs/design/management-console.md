<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Management console

Purpose: Let operators see and change a fleet from a browser, with one permission per kind of change and a record of every change.

Status: **Implemented** · [Usage](../../crates/cellule-admin/README.md) · [Example](../../crates/cellule-admin/console.example.json) · [Code](../../crates/cellule-admin/lib.rs)

The console is a separate process with its own credentials. It reads fleet metadata
from the bucket, and asks the owning node for anything inside a cell. It never opens a
cell's database.

The **Services** page reads opt-in [application reports](../../crates/cellule/fleet/management/services.rs)
with `metadata_read`. On the application host, call
`client.report_services("orders-west-1", &app).await?` on a timer, for example
every 20 seconds. Use a unique stable reporter per application and the same
fleet bucket as the console. Keep reporting failures independent of serving.

Reports become stale after one minute. Each page shows declared dependencies,
local readiness, verified assignments, dial failures, backpressure and open
circuits. An edge describes a dependency shared by the reporting application.
Reports cannot authorize a connection or establish that a write committed.

![The browser holds a token in memory and calls the console API. The API checks origin and grants, then sends a signed request to the cell owner, which reads or changes the cell's SQLite database. The API also reads fleet metadata and writes intents and receipts to its own audit database.](../diagrams/management-requests.svg)

## How a change is made

```mermaid
sequenceDiagram
    participant B as Browser
    participant C as Console
    participant A as Audit file
    participant O as Owning node
    B->>C: Change, with an operation ID
    Note over C: Check the token, origin and grant
    C->>A: Record the intent as outcome_unknown
    C->>O: Signed request
    Note over O: Check authority, run, wait for durability
    O-->>C: Result
    C->>A: Record the outcome
    C-->>B: Result and operation record
```

The console records the intent before it sends the request. If the reply gets lost,
or the console crashes, the record still says `outcome_unknown`. An operator then
inspects the cell and decides. Neither the browser nor the console retries.

## What a failed change says

An error alone does not say whether a change happened. The node adds
`"outcome": "not_committed"` when it can prove that nothing changed:

```json
{"error": "no such table: archive", "outcome": "not_committed"}
```

| What happened | Recorded as |
| --- | --- |
| It was never sent, because it was invalid or out of date, or no node could be reached | `not_submitted` |
| The node, the cell or the bucket refused it, with proof | `rejected` |
| Anything else, such as a lost reply or a commit that failed | `outcome_unknown` |

A request that the console itself turns away, for example without the permission, gets
an HTTP error and no record. A refusal speaks for one attempt: when a change is sent
again, the record keeps what an earlier attempt may have done.

The cell does not judge by its error either. SQLite announces every commit before it
begins, so the cell knows whether there was one while the request ran. Some refusals
carry no proof although nothing changed, for example:

- Another write of the same cell committed in the meantime.
- The cell belongs to a shared Raft group that had already taken the request.
- The change takes several steps, as `redrive` does.
- The node runs a version that does not send the proof.

## Use it

Ask an application's database a question through the API. The same call serves the SQL
page:

```sh
curl -s http://127.0.0.1:4174/api/v1/fleets/development/resources/action \
  -H "authorization: Bearer $CELLULE_DASHBOARD_TOKEN" \
  -H 'content-type: application/json' \
  -d '{"application": "shop", "binding": "DB", "operation_id": "read-1",
       "command": {"action": "sql", "sql": "SELECT name FROM customers"}}'
```

```json
{
  "result": {
    "count": 1,
    "duration": 0.4,
    "results": [{"columns": ["name"], "rows": [["Ada"]]}]
  },
  "operation": null
}
```

`operation` is null because a read is not a change. Add `"readonly": false` to write,
and the reply carries the audit record instead.

## What operators can do

| Area | See | Change |
| --- | --- | --- |
| Nodes | Leases, load, live state, durability, stop receipts | Pause balancing, reload, evict a cell, stop |
| Cells | Owner, epoch, alarms, sockets, files | Nothing directly |
| SQL, KV, Blob | Schemas, rows, values, objects | Write SQL, edit or delete a key, delete an object |
| Queues | Backlog, a preview of messages | Pause, resume, redrive, purge |
| Workflows | Instances, steps, history | Start, pause, resume, restart, terminate, send an event |
| Cron | Schedules, recent runs | Change or disable a schedule |
| Events | Outboxes, streams, subscriptions | Retry, pause, resume, reset, retire |
| Raft cell groups | Voters, placement, operations | [Fleet operations](multi-raft/fleet-operations.md) |
| Operation log | Who changed what, when, and what became of it | Nothing. Search it, or export it as CSV |

The console cannot start a machine, delete a cell, move a cell to a node that you
choose, or remove a node by erasing its records.

## Permissions

Grants are per user and per fleet. **No permission implies another.**

| Permission | Allows |
| --- | --- |
| `metadata_read` | Nodes, cells, applications and the operation list |
| `data_read` | Business data: rows, values, objects, messages, files, history |
| `data_write` | Changing business data |
| `operate` | Node controls, and retrying or pausing event delivery |
| `configure` | Cron schedules |
| `fleet_topology`, `fleet_cancel` | Moving Raft voters, and cancelling a move |
| `fleet_discovery` | Changing local Foca mode on the inspected observer |
| `fleet_register`, `fleet_capacity` | Adding Raft nodes, and approving their capacity |
| `fleet_evacuate`, `fleet_stop`, `fleet_remove` | Each step of removing a Raft node |
| `fleet_maintenance` | Pausing a Raft node and bringing it back |
| `fleet_retire` | Retiring a disk in a protected fleet |

An action that both reads and writes needs both permissions. Writable SQL is one,
because it can return rows.

## Guarantees

| Concern | Behavior |
| --- | --- |
| Authority | The owning node runs every read and write, so it checks ownership and waits for durability as it does for your application. |
| Read-only SQL | SQLite itself refuses writes, so no clever statement gets through. |
| Repeated request | The same operation ID and body returns the first record and sends nothing. The same ID with another body is refused. |
| Concurrent edit | A KV save fails if the key changed after you opened it. |
| Wrong target | Node controls name the process they were shown for. A restarted node refuses them. |
| Acceptance | `accepted` means that a node took the request. Only a final receipt means that the work is done. |
| Change under way | The page says so until the result arrives. A change that fails after the operator left the page is reported on the page they are on. |
| Refused change | The page says that the change was not made, but only [with proof](#what-a-failed-change-says). |
| Lost reply | The page says that the outcome is not known, links to the operation log, and never calls the change a failure. A Raft request stays on its page, ready to retry unchanged. |
| Failed read | The page says that it could not load, and names the records that it could not read. It never shows a gap as an empty fleet. |
| Auto-refresh | Off until you choose it. It repeats only fleet records, so an open page never starts a cold cell. |
| Credentials | The browser keeps the token in memory only. The console stores a hash. |
| Refused token | The page asks you to sign in again and keeps your drafts. It repeats no change. |
| Unsaved work | A refused change keeps its draft. Signing out asks before a draft, or a Raft request with an unknown outcome, is lost. |
| Private names | KV keys, object keys, file paths and SQL never appear in an address, in the browser's history or in the operation log. Cell names and workflow instance IDs do. |

Before a change, the browser asks you to confirm it, and names the fleet, its environment
and the exact target. To purge a queue, you also type its name. That protects you from a
slip. The permission check on the server is the security boundary.

## Deployment

```text
  operators ──► your TLS proxy ──► console ──► bucket (read and write)
                and network rules    │
                                     ├──► private node addresses
                                     └──► audit file on a persistent disk
```

- Run one console process for each audit file. The console speaks plain HTTP, so put
  it behind TLS.
- Give it a bucket credential of its own, and network access to the nodes' internal
  listeners.
- Probe `/.well-known/cellule/health`, and stop the process with SIGTERM. It then records
  the outcome of the changes that are under way.
- Anyone with `data_read` can see customer data. Grant it as you would grant access to
  the database.

## Limits

- Users are fixed in the configuration. There is no single sign-on, no session expiry,
  and a revoked token works until the console restarts.
- Lists are pages of what the console saw at that moment, never a total for the fleet.
- Looking inside a cold cell starts it, which can also run its due work.
- Charts show the present. Use your own telemetry for history.
- Large results are cut: the console limits rows, value sizes and downloads.

## Decisions

| Decision | Reason | Rejected alternative |
| --- | --- | --- |
| Ask the owner for cell data | One place decides authority and durability | Opening SQLite files from the console |
| A separate process | Browser credentials and the audit file stay out of business nodes | Pages served by every node |
| Record the intent first | A crash leaves evidence of what may have happened | Logging after success |
| Never retry a change | A lost reply does not say whether it ran | Automatic retries in the browser |
| Bearer tokens, no cookies | A foreign page cannot act for a logged-in operator | Cookie sessions |
| Let SQLite enforce read-only | Text matching misses writes hidden in a query | Allowing only `SELECT` |
| No "delete node" button | Erasing leases or disks can lose acknowledged writes | Cleaning up records by hand |

## Code map

| Concern | Source |
| --- | --- |
| Routes and embedding | [lib.rs](../../crates/cellule-admin/lib.rs) |
| Tokens, origins and permissions | [auth.rs](../../crates/cellule-admin/auth.rs) |
| Intent and outcome records | [audit.rs](../../crates/cellule-admin/audit.rs) |
| Calls to nodes and cells | [fleet/management](../../crates/cellule/fleet/management/mod.rs) |
| Proof that nothing changed | [commits.rs](../../crates/cellule/storage/sqlite/commits.rs), [refusal.rs](../../crates/cellule/fleet/refusal.rs) |
| Read-only SQL | [console.rs](../../crates/cellule/storage/sqlite/console.rs) |
| Browser application | [packages/console](../../packages/console/README.md) |
