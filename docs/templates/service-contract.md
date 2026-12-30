<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Service contract template

Use it when another team calls your service or your cells.

A consumer should be able to write correct retries from this page, without reading your
code. Copy it and fill in the right column.

| Topic | Your contract |
| --- | --- |
| Owner, consumers and contact | |
| Address | Service binding, or namespace and how the cell name is built |
| Who may call | Caller identity, permissions, and what you refuse |
| Ordering | What you guarantee within one cell, and what you do not guarantee across cells |
| Limits | Body size, page size, rate, and the longest time a call takes |
| Data | What you keep, for how long, and how it is deleted |

## Operations

| Operation | Request | Reply | Changes data? |
| --- | --- | --- | --- |
| `POST /reservations` | `command_id`, `sku`, `quantity` | `reserved` or `rejected` | Yes |
| | | | |

## Results and retries

Say what the caller must do for each result:

| Result | What it means | What the caller does |
| --- | --- | --- |
| Success | The change is durable | Continue |
| Same ID, same command | Already done. The first result comes back | Continue |
| Same ID, different command | Refused. Nothing changed | Fix the caller |
| Invalid, or not allowed | Refused. Nothing changed | Do not retry |
| Overloaded | Refused before any work started | Wait, then retry with the same ID |
| Timeout, or no reply | **Unknown.** It may have committed | Look it up, or retry with the same ID |

Receipts are kept for: ______. The caller stops retrying after: ______.

## Changes

| Topic | Your contract |
| --- | --- |
| How you add to the contract | New optional fields. The old form stays valid for: ______ |
| How you remove from it | Notice period, and how you find the remaining callers |
| Effects on other systems | What can happen twice, and which key the receiver uses to detect it |

## Tests

Keep one test for each row of the results table, one for two callers at the same time, and
one for a caller from the wrong tenant.

More: [retry after a lost reply](../07-routing-rpc.md#retry-after-a-lost-reply) and
[team delivery](../20-team-delivery.md).
