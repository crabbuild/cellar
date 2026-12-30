<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Model your cells

Decide what one cell holds, how to name it, and how cells work together.

The rule is short: data that must agree after every commit belongs in one cell. Put
everything else in separate cells, so that they can spread over the fleet.

```mermaid
flowchart TD
    A["Two pieces of data"] --> B(["Must they agree after every commit?"])
    B -->|No| S["Separate cells"]
    B -->|Yes| C(["Can one owner handle all of their traffic?"])
    C -->|Yes| O["Same cell"]
    C -->|No| W["Relax the rule, then split"]
    W --> S
    S --> X["Coordinate with calls, events or a workflow"]
```

## Choose a boundary

Start from the business rule, not from your tables. "A balance never goes below zero"
needs one cell per account, because one account is all that the rule mentions.

| Application | Good cell | Poor cell | Why it is poor |
| --- | --- | --- | --- |
| Banking | One account | The whole bank | Every payment waits for the same owner |
| Orders | One order with its lines | One order line | The lines and the total can disagree |
| Inventory | One product in one warehouse | The whole catalog | One popular product slows down all the others |
| Chat | One room with its messages | One message | No cell can keep the order of a conversation |
| Projects | One project | One customer | Independent projects compete, and the cell never stops growing |

Two signs tell you that a boundary is wrong:

- **Too large:** unrelated requests wait for each other, or the cell keeps growing. A
  larger cell also takes longer to [recover](18-recovery-backup.md).
- **Too small:** one user action must change several cells, and a half-finished action
  would break a business rule.

## Name a cell

A cell's name is its address. Build it from stable business identifiers, after you
have checked who is calling. This handler comes from the
[multi-tenant example](../examples/multi-tenant/README.md):

```rust
let tenant = support::name(parts[2])?;
let account = support::name(parts[4])?;

// `allowed` is the tenant that the caller's token belongs to.
if allowed != tenant {
    return Err(support::reject(403, "token belongs to another tenant"));
}

let entity = format!("{tenant}:{account}");
let cell = context.namespace("ACCOUNTS")?.get_by_name(&entity);
```

| Rule | Reason |
| --- | --- |
| Authorize before you build the name | A tenant prefix separates data. It does not check permission. |
| Refuse the separator inside each part | Otherwise `a:b` + `c` and `a` + `b:c` name the same cell. Here, `support::name` refuses it. |
| Use business identifiers | A node name, an address or a release number will change. The cell must not. |
| Keep the script and class names | They are part of the address. A new name leads to a new, empty cell, and the old data stays behind. |

You can rename a binding at any time. `COUNTERS` is only what your code calls the
namespace.

When no natural name exists, let Cellule create an ID and store it:

```rust
let carts = context.namespace("CARTS")?;
let id = carts.new_unique_id()?.to_string();

// Later, from the stored text. An ID of another class is refused.
let cart = carts.get(&carts.id_from_string(&id)?)?;
```

## Split a hot cell

A cell has one owner, so more nodes do not make a busy cell faster. When too many
requests wait, its callers get a 503 reply with `x-cellule-overload: cell`. Change the
model instead:

| The cell is busy because | Split it like this | What you give up |
| --- | --- | --- |
| It holds independent items | One cell per item | One transaction across those items |
| Everyone adds to one total | Several shard cells, summed on read | An exact total at every moment |
| Everyone reads the same value | A copy elsewhere, refreshed from [events](26-event-delivery.md) | Reads that always see the last write |
| Its handlers wait for slow services | A [queue or workflow](08-asynchronous-work.md) for the slow part | An answer in the same request |

[Capacity and scaling](16-capacity-scaling.md) shows how to find hot cells.

## Coordinate across cells

No transaction spans two cells. Pick the weakest coordination that your rule allows:

| You need | Use |
| --- | --- |
| To ask another cell, or tell it something, right away | [A call](07-routing-rpc.md) with a command ID |
| Other cells to follow a change soon after | [An event](26-event-delivery.md), committed with the change |
| Several steps that finish together or are undone | [A workflow](08-asynchronous-work.md#workflows) with compensation |

A purchase touches an order, a stock level and a payment. A workflow runs the steps,
and each step is a separate commit:

```mermaid
sequenceDiagram
    participant W as Workflow 42
    participant S as Stock cell
    participant P as Payment service
    participant O as Order cell
    W->>S: Reserve 2 units, ID 42-reserve
    S-->>W: Reserved
    W->>P: Charge, key 42-charge
    P-->>W: Declined
    W->>S: Release 2 units, ID 42-release
    S-->>W: Released
    W->>O: Mark as declined, ID 42-close
```

- **Every step can run twice.** A step whose reply was lost runs again, so each cell
  stores [the ID and its result](07-routing-rpc.md#retry-after-a-lost-reply).
- **A timeout is not a "no".** Ask again with the same ID before you compensate.
- **Others see the steps in between.** Give them a name in your model, such as
  `reserved`, instead of hiding them.
- **Cellule does not publish your changes.** If a search index or a report needs them,
  emit an event in the same transaction as the change.

Next: [write a cell and learn what outlives a call](05-sdk-and-lifetimes.md).
