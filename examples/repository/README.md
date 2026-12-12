<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# One Cellar cell per repository

`/repos/alpha/...` and `/repos/beta/...` resolve through the `REPOSITORIES`
namespace to different instances of the `Repository` class. In each instance,
`context.storage()` accesses that repository's SQLite database. Issues and pull
requests share a numbering sequence within the repository. Projects have their
own numbers, and a project card links to a work item in the same database.

The router resolves the repository ID from the path and forwards the request.

```rust
let repository = context.namespace("REPOSITORIES")?.get_by_name(repo_id);
let response = repository.fetch(&context, request).await?;
```

The [handler](main.rs) uses [local SQL tables](schema.sql). A mutation, its
activity event and its retry receipt commit in the same transaction. Resending
a command ID with the same command returns its original result. Reusing that ID
with a changed command returns HTTP 409. A project-card command returns HTTP 404 if the repository
lacks the project or work item. GET requests use bounded, indexed pages ordered
by item number. Pass `?after=<next_after>` when the response includes a cursor.

The demo uses URL names as stable repository IDs and accepts local requests
without authentication. An application serving users should resolve slugs to
immutable repository IDs and authorize reads and commands. The pull request
command records branch names as metadata. Git refs, objects and merge execution
belong to the application's Git integration.

## Run locally

From the workspace root, with the repository Rust toolchain, native build tools
and curl installed:

```sh
cargo run --locked -p cellar-main --bin cellar -- \
  dev examples/repository/project.json --no-watch
```

Wait for `ready`, then open another terminal. These commands assume fresh demo
state. On an existing demo, choose two repository IDs you have not used before.

```sh
base=http://127.0.0.1:9876

command() {
  curl -sS -w '\n' -H 'content-type: application/json' \
    --data "$2" "$base/repos/$1/commands"
}

command alpha '{"id":"issue-1","command":{"type":"create_issue","title":"Fix pagination"}}'
command alpha '{"id":"pr-1","command":{"type":"open_pull_request","title":"Add cursor","head":"pagination","base":"main"}}'
command alpha '{"id":"board-1","command":{"type":"create_project","title":"Release"}}'
command alpha '{"id":"card-1","command":{"type":"set_project_card","project":1,"item":2,"column":"todo"}}'
command alpha '{"id":"move-1","command":{"type":"set_project_card","project":1,"item":2,"column":"doing"}}'

curl -sS -w '\n' "$base/repos/alpha/items"
curl -sS -w '\n' "$base/repos/alpha/items?after=1"
curl -sS -w '\n' "$base/repos/alpha/projects"
curl -sS -w '\n' "$base/repos/alpha/projects/1/cards"
curl -sS -w '\n' "$base/repos/alpha/activity?after=1"
curl -sS -w '\n' "$base/repos/beta/items"
command beta '{"id":"issue-1","command":{"type":"create_issue","title":"Separate state"}}'
```

`alpha` creates issue `#1`, PR `#2`, and project `#1`. The board shows PR `#2`
in `doing`. `beta` initially has an empty item list and then assigns `#1` to its
first issue. Repeating `alpha`'s first command returns `{"number":1}` without
adding another issue. Ctrl-C stops the host. Run the same launch command again
to read the saved data and replay the receipts.

## Read repository activity

`GET /repos/:id/activity` starts at the first retained event. Each page holds
up to 50 events ordered by repository-local sequence. Pass `next_after` as
`after` to resume, including when `has_more` is false and you want to poll for
future events. Keep the cursor with the repository ID. `HTTP 410` with
`{"error":"cursor_expired","first_available":N}` means pruning removed records
after your cursor. Refresh the relevant repository state and start from the
retained window.

Each repository retains its newest 128 activity events. Pruning and append
share the command transaction. A replay can still return its receipt after the
corresponding activity event expires. For existing demo databases, the next
new command installs the activity table. Earlier commands keep their receipts.
Use `create_issue` with `"project":1` to insert an issue and add it to that
project's `todo` column atomically. A missing project rolls back the issue.

## Verify and measure

```sh
cargo build --locked -p cellar-main --bin cellar --bin cellar-native-examples
python3 examples/focused_smoke.py --cellar target/debug/cellar --example repository
python3 examples/repository/recovery.py --cellar target/debug/cellar \
  --binary target/debug/cellar-native-examples
```

The recovery drill uses two loopback nodes with separate runtime directories
and a shared local development bucket. It kills the first owner and checks that
the successor recovers the saved event and receipt before accepting another
write. To sample write cost against a private development instance, run:

```sh
python3 examples/repository/benchmark.py http://127.0.0.1:9876
```

Each of its three runs uses one fresh repository, four workers, 20 warmup writes and 200 timed
writes split equally between issues and pull requests. Repeat on a build of the
example from before the activity log for a baseline. See the
[framework proposal](../../docs/design/per-cell-primitives.md)
for capability and wake requirements.
