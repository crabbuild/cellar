# Cells, namespaces and fleets

Send the same request to two names in one namespace and watch their counters change independently.

A cart cell can keep line items, applied discounts and a checkout receipt together.

## Find a cell

A namespace and a stable name identify one cell, even when the owner changes.

```rust
let namespace = context.namespace(binding)?;
let cell = namespace.get_by_name(name);
```

In the [bindings example](../../../../examples/bindings/README.md), `COUNTERS` and `COUNTER_ALIAS` share a class. `OTHER_COUNTERS` keeps a separate count.

## Decide what changes together

Freeze the cart and save its receipt in one transaction. Include an outbox event if another cell needs to ship the order.

The shipment cell checks the event ID before creating a shipment.

## Place and recover the cell

The owner runs the cell while its activation is valid. A replacement must recover the required history and gain authority before accepting work.

[Model an aggregate](../../../../docs/04-cell-modeling.md) · [Understand lifetimes](../../../../docs/05-sdk-and-lifetimes.md) · [Follow a request](https://cellule.dev/docs/architecture/routing-flow/)

## Inspect the identity mapping

Each entry in the [bindings project](../../../../examples/bindings/project-rust.json) maps an alias to a class.

```json
{
  "type": "durable_object_namespace",
  "name": "COUNTERS",
  "class_name": "Counter"
}
```

Run the Rust version from the repository root. Compare the [Rust](https://cellule.dev/docs/concepts/cells/#example-code-0), [Python](https://cellule.dev/docs/concepts/cells/#example-code-1) and [TypeScript](https://cellule.dev/docs/concepts/cells/#example-code-2) examples to see where each adapter validates names and resolves bindings.

```sh
cargo run --locked -p cellar-main --bin cellar -- \
  dev examples/bindings/project-rust.json --no-watch
```

In another terminal, increment a new name once. Read the same name through the alternate binding, then through the other class. Finally change only the name.

```sh
base=http://127.0.0.1:9876/bindings
curl -fsS -X POST "$base/COUNTERS/cart-42"
curl -fsS "$base/COUNTER_ALIAS/cart-42"
curl -fsS "$base/OTHER_COUNTERS/cart-42"
curl -fsS "$base/COUNTERS/cart-43"
```

| Request | Fresh count | Why |
| --- | --- | --- |
| COUNTERS/cart-42 | 1 | The selected cell committed a mutation |
| COUNTER_ALIAS/cart-42 | 1 | The second binding resolves to the same identity |
| OTHER_COUNTERS/cart-42 | 0 | Another class gives the same name independent state |
| COUNTERS/cart-43 | 0 | A different name selects a second cell in the original class |

After a restart, compare the change from your previous count. A different class or name selects a different cell.

## Design an account boundary

Keep the balance, ledger entries and receipts together so a debit can check the balance atomically.

The [multi-tenant example](../../../../examples/multi-tenant/README.md) checks access before selecting the account.

A transfer between accounts needs two local commits. Use the same transfer ID at both ends.

```mermaid
sequenceDiagram
  Client->>Source: Transfer 10 · t7
  Source->>Source: Commit debit and outbox
  Source->>Target: Request credit · t7
  Target->>Target: Save credit and receipt together
  Target-->>Source: Return receipt for t7
  Source-->>Client: Confirm transfer
```

- **Lost reply** — Keep the transfer pending. Reconcile using the same ID.
- **Repeated delivery** — Return the saved receipt without a second credit.
- **Compensation** — Give it a separate ID and prevent completion from racing the refund.

If both balances must change atomically, revisit the cell boundary.

[Local transactions](../../../../docs/06-storage-transactions.md) · [Event delivery](../../../../docs/26-event-delivery.md)
