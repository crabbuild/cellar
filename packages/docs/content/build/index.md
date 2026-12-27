# Build

Build a handler that returns the original result when a client repeats a command.

## Reproduce a lost response

```mermaid
flowchart TD
    A[Credit request] --> B{Stored receipt?}
    B -->|No| C[Commit credit and receipt]
    B -->|Yes| D{Same amount?}
    D -->|Yes| E[Replay result]
    D -->|No| F[409 Conflict]
```

Start the [multi-tenant example](../../../../examples/multi-tenant/README.md) on its default port. In another terminal, use the local test credential to send a credit three times.

```sh
account="http://127.0.0.1:9876/tenants/acme/accounts/demo-$(date +%s)"
credit() {
  curl -sSi -H 'Authorization: Bearer local-acme' \
    -H 'Content-Type: application/json' -d "$1" "$account"
}
credit '{"id":"payment-9","delta":10}' > /dev/null
credit '{"id":"payment-9","delta":10}'
credit '{"id":"payment-9","delta":11}'
curl -fsS -H 'Authorization: Bearer local-acme' "$account"
```

| Attempt | Expected outcome |
| --- | --- |
| First request | The client discards the reply |
| Same ID and amount | The stored balance of 10 is returned |
| Same ID, different amount | HTTP 409 |
| Final read | The balance remains 10 |

## Extend the transaction safely

For a notification to a different owner, persist a delivery obligation with the credit. The recipient needs its own durable receipt before it acknowledges work. See [event delivery](../../../../docs/26-event-delivery.md) for that separate lifecycle. If you need the second service’s immediate answer, review [route and call failures](../../../../docs/07-routing-rpc.md) and decide how an unresolved remote operation will be reconciled.
