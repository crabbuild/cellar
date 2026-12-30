<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Packaging and deployment

Build your application into one executable, verify it, publish it, and roll it through
the fleet. Roll it back the same way.

[Configuration](11-configuration.md) · [Operations](17-operations.md) · [CLI reference](23-cli-reference.md) · [Code](../crates/cellule/cli/native_deploy/mod.rs)

![Build the executable, verify the package, publish it, install the verified bytes, roll out with your supervisor, then observe. A failed gate stops the promotion.](diagrams/deployment-flow.svg)

Three things change separately. Keep them apart:

| Thing | Where it lives | What changes it |
| --- | --- | --- |
| Package | A local directory | `cellule build` |
| Deployment pointer | One object in the bucket. It names the package that the fleet should serve | `cellule deploy` |
| Running executable | The disk of each node | `cellule install`, then your process supervisor |

**Cellule never replaces its own executable.** New Rust code runs only after you install
it and restart each node.

## Follow the steps

```sh
# 1. Build: compile the application and write a package directory.
cellule build project.json --output release-v2

# 2. Verify: pin the package digest, then check the executable against it.
digest=$(shasum -a 256 release-v2/package.json | cut -d ' ' -f 1)
cellule candidate release-v2 --package-sha256 "$digest"

# 3. Publish: upload everything, then move the deployment pointer.
cellule deploy release-v2 --bucket s3://cells/production --region us-west-2

# 4. Install: on each host, download the executable to a new path.
cellule install release-v2 --bucket s3://cells/production --region us-west-2 \
  --output /opt/my-app/v2
```

5. **Roll out:** replace one node at a time, as [operations](17-operations.md#roll-a-new-version)
   describes.
6. **Observe:** watch the [signals](15-observability.md#alert-on-these-signals), and keep
   the previous package and executable until you no longer need to roll back.

Build once, then promote the same directory from staging to production. A second build
can produce different bytes, and then your tests describe another executable.

| Step | Guarantees | Does not prove |
| --- | --- | --- |
| `build` | Locked dependencies, and no JavaScript engine unless the project asks for one | That the application works |
| `candidate` | Every file matches its digest, and the executable contains the declared applications | That handlers are correct, or that they can read existing data |
| `deploy` | The pointer moves last, so nobody sees a partial upload. Of two deploys at once, one fails | That a node can run the executable |
| `install` | The downloaded bytes match the package. An existing file is never overwritten | That the node starts |

`candidate` runs your executable on the current machine, with an empty environment and
without opening a fleet. Use it only with code that you trust.

## Describe the application

A project file names the Cargo target, the cells and the bindings. This is
[native-counter](../examples/native-counter/project.json):

```json
{
  "cargo_manifest": "../../Cargo.toml",
  "package": "cellule",
  "binary": "cellule-native-counter",
  "profile": "dev",
  "primary": {
    "script_name": "native-counter",
    "application_version": "v1",
    "cells": ["Counter"],
    "bindings": [
      { "type": "durable_object_namespace", "name": "COUNTERS", "class_name": "Counter" }
    ],
    "assets": {
      "directory": "assets",
      "binding": "ASSETS",
      "run_worker_first": ["/counters/*", "/assets-binding/*"]
    }
  }
}
```

Paths are relative to the project file. An unknown field is an error.

| Field | Meaning |
| --- | --- |
| `cargo_manifest`, `package`, `binary` | The Cargo target to build |
| `profile`, `target`, `features` | Cargo options. The profile is `release` unless you set it |
| `primary` | The application that receives public requests |
| `cohosted` | Other applications in the same executable, reached through `service` bindings or queues |
| `javascript`, `python_environment`, `node_environment` | Optional [language runtimes](design/language-runtimes.md) |

Inside `primary` and each entry of `cohosted`:

| Field | Meaning |
| --- | --- |
| `script_name`, `application_version` | The pair that your code registers |
| `cells`, `bindings` | Cell classes, and the names through which handlers reach resources |
| `crons`, `queue_consumers`, `streams`, `stream_bindings` | Schedules, queue consumers and [event delivery](26-event-delivery.md) |
| `assets`, `containers` | Static files, and [container](design/containers.md) images |

Every binding has a `name`. Its `type` decides what else it needs:

| Type | Also needs | Type | Also needs |
| --- | --- | --- | --- |
| `durable_object_namespace` | `class_name` | `queue` | `queue` |
| `workflow` | `class_name`, `workflow_name` | `service` | `service` |
| `sql` | `database_id` | `plain_text` | `text` |
| `kv` | `id` | `worker_loader` | |
| `blob_bucket` | `bucket_name` | | |

**Do not put a secret in `plain_text`.** It is stored unencrypted in the bucket. See
[where secrets belong](14-security-tenancy.md#keep-secrets-out-of-the-package).

## Register the code

The executable hosts a node by itself. `main` registers each application under the name
and version from the project file:

```rust
fn main() -> Result<()> {
    Host::fleet()
        .register("native-container", "v1", application)?
        .run()
}
```

| Constructor | Serves | Use it for |
| --- | --- | --- |
| `Host::fleet()` | The published deployment, and waits for the first one | Production |
| `Host::local(graph)` | The configuration compiled into the executable, and ignores the pointer | Local runs, tests, or a fixed configuration |

Set `CELLULE_NATIVE_FLEET=1` to make a `Host::local` executable follow the published
deployment instead.

## Know what a running node does

A node looks at the deployment pointer every `CELLULE_DEPLOY_POLL_S`:

```mermaid
flowchart TD
    P["The pointer changed"] --> R{"Name and version registered here?"}
    R -->|Yes| D{"This exact executable declared?"}
    R -->|No| K["Keep serving the current version and log the failure"]
    D -->|Yes| A["Adopt in place, without a restart"]
    D -->|No| K
```

| You changed | Running nodes | You do |
| --- | --- | --- |
| Configuration, bindings or static files, with the same executable | Adopt it in place | `cellule deploy` |
| `application_version`, and the executable registers both versions | Adopt it in place | `cellule deploy` |
| Rust code, dependencies or a language environment | Keep serving the previous version | `cellule deploy`, then replace each node |

- Requests in flight finish on the version that admitted them. A cell that stays busy
  longer than `CELLULE_DEPLOY_MAX_AGE_S` is moved anyway: its work is cancelled and its
  WebSockets close.
- `POST /reload` on the internal listener looks at the pointer at once and answers
  `adopted`, `unchanged`, `failed` or `unavailable`.
- A node that hosts [Raft cell groups](design/multi-raft/README.md) keeps its deployment
  until it restarts, and refuses `/reload`.

**After you publish new code, an old executable keeps serving but cannot start again.**
At startup, a node refuses to serve a deployment that does not declare its executable.
Finish the rollout soon, or publish the previous package again.

## Roll back

1. Publish the previous package, so that the previous executable may start again:

   ```sh
   cellule deploy release-v1 --bucket s3://cells/production --region us-west-2
   ```

2. Replace the nodes one at a time with the previous executable.
3. Check the same signals as after a rollout.

A rollback changes code, not data. Rows, schema changes and messages from the new version
stay, and so do its effects on other systems. Check that the previous code can read them
before you need it.

## Keep both versions compatible

During a rollout, old and new nodes serve the same fleet, and a cell can move from one to
the other.

| Contract | Rule |
| --- | --- |
| Script and class names, and how you build cell names | Never change them. A new name leads to a new, empty cell |
| SQL tables and stored values | Add first. Remove a column or key only when no node runs the old code |
| RPC messages | Make new fields optional, and keep accepting the old form. See [typed RPC](design/typed-rpc.md) |
| Queue messages and events | Expect old payloads for as long as they are retained |
| Workflow steps | Keep the name and kind of each step while instances run |
| Peer protocol | Nodes that speak different versions refuse each other's calls with 426. Plan a full stop for a release that changes it |
| Cellule's own stored formats | Before 1.0, a release may change them without a migration. Read its release notes |

## Release Cellule itself

Maintainers release the CLI and the container images with
[release.yml](../.github/workflows/release.yml), and publish the crates by hand:

1. Write `.github/releases/v<version>.md`, and push the commit to the `candidate` branch.
   CI builds each platform and uploads a `release-candidate` bundle.
2. Download the bundle, qualify it, then create a draft from the same commit:

   ```sh
   gh run download RUN_ID --name release-candidate --dir release-candidate
   cd release-candidate
   gh release create "$(cat tag.txt)" --draft \
     --target "$(cat source.txt)" --title "$(cat tag.txt)" \
     --notes-file release-notes.md LICENSE NOTICE cellule-*.gz
   ```

3. Publish the draft. CI then builds and pushes the container images from the tag.
4. Publish the crates in dependency order. Run `cargo publish --dry-run --locked` for
   each one first.

## Limits

- One build produces an executable for one target. Build on each platform that you run,
  or set `target`.
- Cellule does not start machines or processes. [`cellule supervise`](23-cli-reference.md)
  restarts one unhealthy process on one host and nothing more.
- A package carries no schema changes. Your cells create and upgrade their own tables. See
  [storage](06-storage-transactions.md).
