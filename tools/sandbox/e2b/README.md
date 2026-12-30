<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# E2B protocol pins

Keeps a copy of the E2B API definitions that Cellule's E2B provider was written
against, and checks that nobody changed them by accident.

```sh
node tools/sandbox/e2b/check.mjs
```

```text
Verified 5 E2B protocol inputs at COMMIT; live qualification: not_run.
```

`reference/` holds the upstream control API, the sandbox daemon API, the two
protobuf services and the license. [manifest.json](manifest.json) records the
upstream commit, the SDK version that was reviewed and the Git blob ID of each file.

## Test the provider

The provider tests talk to a local server that speaks the E2B protocol. They need no
E2B account and start no sandbox, so they do not prove that the hosted service
accepts the same requests.

```sh
cargo test --locked -p cellule-container --test e2b
cargo test --locked -p cellule-javascript --features node,embed --test e2b
cargo test --locked -p cellule-python --features embed --test e2b
```

## Read a failure

| Message | Meaning | Do this |
| --- | --- | --- |
| `upstream bytes changed: <file>` | A file in `reference/` differs from its pin | Restore it. Never run a formatter there |
| `ENOENT` | A pinned file is missing | Restore it |
| A provider test fails, the check does not | Cellule's code changed, not the protocol | Fix the [provider](../../../crates/cellule-container/e2b/) |

## Move to a newer E2B API

1. Copy the new files from [e2b-dev/E2B](https://github.com/e2b-dev/E2B) into
   `reference/`, unchanged. The manifest names the upstream path of each one.
2. Update the commit, the SDK version and each `git_blob`. Run
   `git hash-object <file>` to get a blob ID.
3. Update the same commit and version in `check.test.mjs`, then run it:

   ```sh
   node --test tools/sandbox/e2b/check.test.mjs
   ```

4. Compare the changes with the provider, and run the provider tests.

The [provider guide](../../../crates/cellule-container/e2b.md) covers configuration,
guarantees and unsupported operations.
