<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Multi-tenant accounts

Keep tenants apart: check the caller first, then build the cell's name from the
tenant that you checked.

## Run it

```sh
cargo run -p cellar-main --bin cellar --locked -- \
  dev examples/multi-tenant/project.json
```

When it prints `ready`, open a second terminal.
[Run an example](../README.md#run-an-example) lists prerequisites and options.

## Try it

```sh
URL=http://127.0.0.1:9876/tenants/acme/accounts/main

curl -sS "$URL" -H 'authorization: Bearer local-acme' -d '{"id":"credit1","delta":10}'
# {"balance":10,"delta":10,"id":"credit1"}

# Sending the same command again returns its receipt and adds nothing.
curl -sS "$URL" -H 'authorization: Bearer local-acme' -d '{"id":"credit1","delta":10}'
# {"balance":10,"delta":10,"id":"credit1"}

# A debit below zero returns status 409.
curl -sS "$URL" -H 'authorization: Bearer local-acme' -d '{"id":"debit1","delta":-20}'
# {"error":"insufficient balance"}

# Another tenant's token returns status 403.
curl -sS "$URL" -H 'authorization: Bearer local-beta'
# {"error":"token belongs to another tenant"}
```

## The key code

The handler compares the tenant before it names the cell, from [main.rs](main.rs):

```rust
if allowed != tenant {
    return Err(support::reject(403, "token belongs to another tenant"));
}
// Include the authenticated tenant in the durable business identity.
let entity = format!("{tenant}:{account}");
```

The account then looks for a receipt before it changes the balance:

```rust
let receipt_key = format!("receipt:{operation}");
if let Some(receipt) = tx.get_json(&receipt_key)? {
    if receipt["delta"] != delta {
        return Err(support::reject(
            409,
            "id already used with a different delta",
        ));
    }
    return Ok(receipt);
}
```

## How it works

- `acme:main` and `beta:main` are separate cells with separate databases.
- Names may not contain `:`, so no account can imitate another tenant's prefix.
- The balance and the receipt change in one transaction, so a repeated command ID
  always returns the first result.

## Adapt it

| Concern | Change |
| --- | --- |
| Identity | The tokens in the [project file](project.json) are for local teaching. Validate signed claims, and take the tenant from them. |
| Authorization | A tenant prefix separates data. It does not decide who may act, so check each command as well. |
| Receipts | Keep them for longer than your clients retry. |

Next: [security and tenancy](../../docs/14-security-tenancy.md) and
[safe retries](../../docs/06-storage-transactions.md#make-a-command-safe-to-retry).
