<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Application brief template

Use it before you write code for a new application, or before you change its cells.

Copy this page into your repository and fill in the right column. A blank answer is an
open question.

| Question | Your answer |
| --- | --- |
| Who owns the application, and who decides? | Name and contact |
| What can users do? | Commands, reads, and work that finishes later |
| Which numbers define success? | Availability and latency, with the time window |

## Cells

Add one row for each kind of cell. [Cell modeling](../04-cell-modeling.md) explains how to
choose.

| Cell | Rule that it protects | Name is built from | Largest expected size | Kept for |
| --- | --- | --- | --- | --- |
| `Inventory` | Stock never goes below zero | Tenant, SKU | 2 MiB | Life of the SKU |
| | | | | |

## Correctness

| Question | Your answer |
| --- | --- |
| Where does the tenant come from, and where do you check it? | Verified claim, and the check before the cell is named |
| How is a command made safe to repeat? | Command ID, stored receipt, and how long you keep it |
| What does a client do after a lost reply? | Look up the receipt, or retry with the same ID |
| What crosses cells or leaves the system? | [Workflow, outbox or receipt](../04-cell-modeling.md#coordinate-across-cells), and how you undo it |

## Load and recovery

| Question | Your answer |
| --- | --- |
| How much traffic, and how uneven? | Requests each second, the busiest cell, payload sizes |
| How much data may you lose, and how long may recovery take? | RPO and RTO |
| Which failures must it survive? | Node, zone, region, or the object store |

## Delivery

| Question | Your answer |
| --- | --- |
| How do you deploy and roll back? | Package, topology, and the versions that must work together |
| Who is on call, and what do they watch? | Contact, [signals](../15-observability.md#alert-on-these-signals) and runbook |

**Review result:** approve, revise or postpone. Reviewer, date and scope.

Next: a [service contract](service-contract.md) for each API that another team calls.
