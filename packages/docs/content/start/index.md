# Get started

Run two counters on one host and check what each remembers after a restart.

The development project keeps its own local state and needs no cloud account.

## Make the first request

From the repository root with the [required toolchain](../../../../docs/02-quickstart.md#1-run-the-counter), start the native counter. Use the output URL if you chose a different port.

```sh
cargo run --locked -p cellar-main --bin cellar -- \
  dev examples/native-counter/project.json --no-watch
```

After `ready`, open a second terminal. Use an unused name and run the POST only once.

```sh
root=http://127.0.0.1:9876/counters
curl -fsS -X POST "$root/first-cart"
curl -fsS "$root/first-cart"
curl -fsS "$root/second-cart"
```

Expect counts of 1, 1 and 0 on fresh state. The two names run the same compiled code. The difference comes from the cell database each request selected. Stop the host with Ctrl-C. Repeat the start command and only the two GETs. The counts should still be 1 and 0.

## Decide what to learn next

- If the first count was already positive, inspect [how the CLI chooses local state](../../../../docs/23-cli-reference.md). Keeping the project path stable matters on restart.
- If you need two routes to reach the same state, test [namespace aliases](../concepts/cells.md).
- Before adding retries, reproduce a duplicate credit in the [account example](../../../../examples/multi-tenant/README.md).
