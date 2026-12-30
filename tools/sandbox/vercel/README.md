<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Vercel Sandbox protocol pins

Keeps a copy of the Vercel Sandbox client sources that Cellule's Vercel provider was
written against, and checks that nobody changed them by accident.

```sh
node tools/sandbox/vercel/check.mjs
```

```text
Verified 6 Vercel protocol inputs at COMMIT; live qualification: not_run.
```

`reference/` holds the upstream API client, its validators, the archive writer, the
package metadata and the license. [manifest.json](manifest.json) records the upstream
commit, the SDK version that was reviewed and the Git blob ID of each file.

## Test the provider

| Command | What it covers |
| --- | --- |
| `python3 tools/sandbox/vercel/helper_test.py` | The helper that Cellule runs inside a sandbox, with temporary files and local processes. macOS or Linux only |
| `cargo test --locked -p cellule-container --test vercel` | The provider against a local server that speaks the Vercel protocol |
| `cargo test --locked -p cellule-javascript --features node,embed --test vercel` | The same, from Node.js and embedded V8 |
| `cargo test --locked -p cellule-python --features embed --test vercel` | The same, from Python |

None of them needs a Vercel account or starts a sandbox, so they do not prove that the
hosted service accepts the same requests.

## Read a failure

| Message | Meaning | Do this |
| --- | --- | --- |
| `upstream bytes changed: <file>` | A file in `reference/` differs from its pin | Restore it. Never run a formatter there |
| `ENOENT` | A pinned file is missing | Restore it |
| `helper_test.py` fails | The in-sandbox helper changed behavior | Fix [helper.py](../../../crates/cellule-container/vercel/helper.py) |
| Another provider test fails | Cellule's code changed, not the protocol | Fix the [provider](../../../crates/cellule-container/vercel/) |

## Move to a newer SDK

1. Copy the new files from [vercel/sandbox](https://github.com/vercel/sandbox) into
   `reference/`, unchanged. The manifest names the upstream path of each one.
2. Update the commit, the SDK version and each `git_blob`. Run
   `git hash-object <file>` to get a blob ID.
3. Update the same commit and version in `check.test.mjs`, then run it:

   ```sh
   node --test tools/sandbox/vercel/check.test.mjs
   ```

4. Compare the changes with the provider, and run the provider tests.

The [provider guide](../../../crates/cellule-container/vercel.md) covers configuration,
guarantees and unsupported operations.
