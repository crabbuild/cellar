# Cells, namespaces and fleets

Send the same request to two names in one namespace and watch their counters change independently.

A cart cell can keep line items, applied discounts and a checkout receipt together.

## Find a cell

A binding resolves a namespace. Inside that scope, the same stable name selects the same logical cell even after its owner changes. In the [bindings example](../../../../examples/bindings/README.md), COUNTERS and COUNTER_ALIAS reach the same state. OTHER_COUNTERS selects another class, so the same name starts with separate data.

## Decide what changes together

If checkout must freeze the cart and write a receipt atomically, keep both in that cell transaction. A shipment cell has its own transaction. To tell it about the checkout, record an outbox obligation with the order and let the receiver deduplicate the event.

## Place and recover the cell

A node hosts cells and executes application code. Nodes in a fleet coordinate routing and recovery. An activation holds authority for a limited lifetime. Replacing an owner requires the right history and a new valid authority before the replacement admits work.

[Model an aggregate](../../../../docs/04-cell-modeling.md) · [Understand lifetimes](../../../../docs/05-sdk-and-lifetimes.md) · [Follow a request](https://cellule.dev/docs/architecture/routing-flow/)

## Inspect the identity mapping

The [bindings project](../../../../examples/bindings/project-rust.json) exposes two aliases for Counter and a separate class for OtherCounter. This excerpt shows the shape of a single namespace entry in the project’s bindings array.

```json
{
  "type": "durable_object_namespace",
  "name": "COUNTERS",
  "class_name": "Counter"
}
```

Run the Rust version from the repository root. Compare the Rust, Python and TypeScript tabs above to see where each adapter validates names and resolves bindings.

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

For repeated runs compare the difference from the original count. A process restart preserves the durable state for a name. A new class or business ID changes which state you are looking at.

## Design an account boundary

Start with an invariant, such as preventing an account balance from becoming negative. Put the balance, processed-operation receipts and any ledger entries required to enforce the invariant in the same account. Resolve tenant membership before selecting the account name. The [multi-tenant example](../../../../examples/multi-tenant/README.md) checks the tenant before constructing its identity.

A transfer touches two accounts. Record the debit and a durable intent to credit the destination together. Carry a stable transfer ID to the receiver. Apply a credit once under that ID and retain its receipt. Keep the transfer pending while its outcome is unknown.

A compensating credit needs its own identity and a rule that makes it mutually exclusive with completion.

Use [transactions](../../../../docs/06-storage-transactions.md) for the local change and [event delivery](../../../../docs/26-event-delivery.md) for the obligation that crosses the boundary. If a design requires both balances to change under one synchronous local invariant, revisit the aggregate before implementing the protocol.
