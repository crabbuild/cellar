<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Contributing to Cellule

This page takes you from a clone to a pull request. [AGENTS.md](AGENTS.md) holds the
full conventions for people and coding agents.

## Set up

Install [rustup](https://rustup.rs), native C/C++ build tools, Python 3.10 or later, and
curl. The checkout pins its own Rust toolchain.

```sh
git clone https://github.com/crabbuild/cellar.git cellule
cd cellule
cargo run -p cellule --bin cellule --locked -- \
  dev examples/native-counter/project.json
```

The Python, JavaScript, Node.js and container guides list their own requirements.

## Find the code

Read [architecture and ownership](docs/03-architecture.md) first. A change usually has
one owner:

| You want to change | Look in |
| --- | --- |
| A runtime decision or state transition | [`crates/cellule-logic`](crates/cellule-logic/README.md) |
| The SDK, the host, the fleet or the CLI | [`crates/cellule`](crates/cellule/README.md) |
| SQLite capture, replication or restore | [`crates/cellule-ltx`](crates/cellule-ltx/README.md) |
| HTTP hosting | [`crates/cellule-axum`](crates/cellule-axum/README.md) |
| Python or JavaScript handlers | [`crates/cellule-python`](crates/cellule-python/README.md), [`crates/cellule-javascript`](crates/cellule-javascript/README.md) |
| Containers and sandboxes | [`crates/cellule-container`](crates/cellule-container/README.md) |
| The console | [`crates/cellule-admin`](crates/cellule-admin/README.md), [`packages/console`](packages/console/README.md) |

Keep the decision core free of I/O, and keep every durability, epoch and ownership
check. The [designs](docs/design/README.md) explain why they exist.

## Check your change

Run the tests of the crates that you changed, then the checks that every pull request
runs:

```sh
cargo format --check
cargo check-layout
cargo clippy --locked -p cellule --bin cellule -- -D warnings
python3 tools/check_native_dependencies.py
python3 tools/native_test_shards.py check
python3 tools/docs/check.py
```

CI also lints every target, and runs the quick tests that
`python3 tools/native_test_shards.py quick` runs.

[Testing and qualification](docs/19-testing-qualification.md) maps each kind of change
to its tests, including the fleet, container and fault campaigns.

## Work with a coding agent

Choose a [project skill](AGENTS.md#larger-changes) in a fresh session. Claude Code
uses `/cellar-change` and Codex uses `$cellar-change`. Give the agent an outcome,
what must stay true and a way to check it.

> Use cellar-verify to check that a native counter survives restart without
> touching my local state. Show me what you ran and what this proves.

Ask `cellar-mapper` to trace the relevant code before a redesign. For an
independent check, give `cellar-verifier` the claim and revision. Both roles
leave source edits to the author.

To opt into the [Stop checks](tools/agent_stop.py), review the project hook
in [Claude Code](.claude/settings.json) or [Codex](.codex/hooks.json) and
trust it in the client if prompted. Start a session from a clean baseline.

```sh
CELLAR_AGENT_CHECKS=1 claude
# or
CELLAR_AGENT_CHECKS=1 codex
```

The hook checks tracked changes against HEAD for whitespace errors and runs
the documentation tests and checker. A failure requests one follow-up. Run
affected tests separately. CI checks the shared skill links and agent files
with `python3 tools/test_agent_workflows.py`.

## Open a pull request

- Keep it to one change, and say what behavior changes and why.
- Add or update a test at the boundary that owns the behavior.
- List the checks you ran, and any that you could not run.
- Update the guide, README or design that describes the behavior. Follow the
  [documentation standard](docs/25-documentation-maintenance.md).
- Keep progress notes, measurements and logs in the pull request, not in the
  repository.

Report a bug or propose a feature in an
[issue](https://github.com/crabbuild/cellar/issues). For a design that spans several
crates, open the issue before you write the code.

Contributions are licensed under [Apache-2.0](LICENSE).
