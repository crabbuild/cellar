# Core concepts

Learn how a business name identifies a cell, how it gets an owner and how long a handler can run.

Start with [cellularization](cellularization.md). Identify what must change together, then give each independent instance of that rule a stable name.

## Model a cart

An item, a discount and a checkout receipt can all change when the buyer checks out. Store them together under a stable cart name. The handler can verify the cart is open, freeze its price and retain the result of the checkout in one transaction.

| Value | Lifetime | Example decision |
| --- | --- | --- |
| Tenant and cart ID | Business object | Resolve the caller’s permitted tenant before constructing a name |
| Operation ID | One checkout and its retries | Reject a different basket under the same ID |
| Context and handles | Invocation or owning activation, as the API specifies | Acquire handles from the active context and release them on shutdown |
| Host address | Current placement | Look up the cell again when routing changes |

## Recognize a second owner

```mermaid
flowchart LR
    A[Cart checkout] --> B[Cart and receipt]
    A --> C[Pending shipment]
    C -->|Delivery| D[Shipment cell]
    D --> E[Dispatch receipt]
```

A shipment can outlive the cart. It has separate dispatch rules, carrier receipts and cancellation deadlines. Give it its own durable state. Persist the request to ship with the cart update, then deduplicate the request at the shipment. A timeout between those steps leaves a pending obligation.

Test the boundary by restarting between confirmation and delivery. The cart should still describe what it owes, and replay should create at most one shipment for that request. See the [delivery example](../../../../examples/durable-streams/README.md) for an order and a projection with this split.
