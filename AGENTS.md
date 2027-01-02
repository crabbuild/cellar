<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# AGENTS.md

Contributor guidance for Cellule. Read any more specific `AGENTS.md` before
editing a subtree. `CLAUDE.md` links to this file.

Keep this guide focused on stable conventions. Implementation details belong
in the code and its component documentation, and designs in `docs/design/`. Link
to those sources rather than copying them here.

## Project and repository map

Cellule is a native Rust framework for durable business cells. Each cell owns
SQLite state; a fleet coordinates ownership, routing, durability and recovery.
Applications implement `cellule::sdk` contracts and compile into native executables.

| Location | Responsibility |
| --- | --- |
| `crates/cellule-logic/` | Pure decision core and state transitions |
| `crates/cellule/` | Production host, effect adapters, SDK and CLI |
| `crates/cellule-native/` | Owned values, codecs and web primitives |
| `crates/cellule-ltx/` | SQLite WAL capture, LTX and replication mechanics |
| `crates/cellule-axum/` | Axum integration and external ingress |
| `crates/cellule-admin/`, `packages/console/` | Management API and browser console |
| `examples/` | Reference applications and runnable examples |
| `tools/`, `.github/workflows/` | Development tooling and CI |

Within `crates/cellule/`, place code beside its owning component. `lib.rs` maps
physical files to existing public Rust paths; preserve those paths during moves.
Start with the [documentation index](docs/README.md) for architecture and APIs.

## Architectural boundaries

- Keep `cellule-logic` free of dependencies, async work and I/O. The actor owns
  its state; adapters execute effects and return completion events.
- Keep application building blocks in `cellule/application`, beside their owning
  adapters. Use focused private modules for values, validation and codecs;
  expose application APIs through `cellule::sdk`.
- Use execution-domain services for tasks, clocks, randomness and node storage.
  Follow `clippy.toml`; keep configuration explicit and environment parsing at
  CLI boundaries. Cancellation and shutdown must release resources and join work.
- Preserve ownership, epoch and activation checks. Acknowledge writes only after
  the required durability proof; failed recovery must refuse admission.
- Preserve typed failures and operation-specific retry rules. A lost response
  does not establish whether a mutation committed.
- The Rust core and native-only applications remain free of JavaScript engines.
  The optional `cellule-javascript` adapter may embed V8 when explicitly selected;
  keep engine dependencies out of the host and pure decision core.
- During internal development, Cellule-owned format markers stay at 1; use hard
  cutovers rather than legacy readers or state migrations.

## Rust quality and module layout

Organize code by responsibility, with private implementation modules and a small,
intentional public API. Split modules when responsibilities separate, rather
than to meet arbitrary file-size limits. Avoid unrelated catch-all helpers.

| Module | Layout |
| --- | --- |
| Leaf | `feature.rs`, with small unit tests inline |
| Leaf with substantial tests | `feature.rs` and sibling `feature_tests.rs` |
| Component with production submodules | `feature/mod.rs` and named child modules |

Never combine `feature.rs` with a `feature/` directory containing Rust files,
including a directory containing only tests. Sibling test files remain private
`#[cfg(test)]` children, declared with `#[path]`. Public API integration tests
belong in the crate's `tests/` directory. `cargo check-layout` enforces the layout.

- Prefer domain types, clear ownership and the narrowest useful visibility.
- Return recoverable errors with `Result` and useful context. Validate untrusted
  inputs; avoid input-triggered panics and silent success defaults.
- Keep synchronous lock scopes short and guards out of `.await` points. Run
  blocking I/O through the owning execution domain.
- Add abstractions for real contracts or reuse. Document public behavior and
  non-obvious invariants; explain new unsafe blocks with `SAFETY:` comments.
- Use `cargo format` for Rust formatting and declaration spacing. Preserve
  public APIs, conditional compilation, embedded-file paths and source links
  when reorganizing code.

## Build and validation

[`rust-toolchain.toml`](rust-toolchain.toml) pins the compiler that the
[SDK CI workflow](.github/workflows/native-sdk.yml) qualifies; the manifests and
workflows define feature modes. Keep dependencies centralized in the workspace
manifest and Cargo builds locked.

Local builds use [huacnlee/cargo](https://huacnlee.github.io/cargo/), a Cargo
fork; `cargo -V` names it. Every checkout and worktree shares one build
directory, `~/.cargo/targets/<repository>-<hash>/`, and registry and Git dependencies
build once in `~/.cargo/targets/shared-deps/`. Cargo collects both on its own.

Keep builds off the Mac's internal disk: `~/.cargo/targets` links to
`/Volumes/Workspace/CrabBuild/cargo-targets`, so `df -h ~/.cargo/targets/` must
show `/Volumes/Workspace`; if it does not, or the volume is unmounted, stop and
report. The one-time host setup is in
[shared local builds](docs/19-testing-qualification.md#shared-local-builds).

- Run Cargo without directory overrides; the fork ignores `CARGO_TARGET_DIR`,
  `--target-dir`, `build.target-dir` and `build.build-dir`. Binaries still
  appear in the checkout's `./target`, the `target_directory` that
  `cargo metadata` reports; check that scripts look for them there. Put scratch
  and qualification checkouts under `$HOME/Workspace`, on the volume.
- Keep build inputs identical so worktrees reuse each other's builds: the pinned
  toolchain, `--locked`, CI's feature selections, and no `RUSTFLAGS` or
  `CARGO_PROFILE_*` overrides beyond the CI settings a qualification runbook
  names.
- Iterate with `cargo check` or `cargo clippy`. Build, test or run executables
  only when the change needs them. Keep the job limit; lower it with `-j N` or
  run long builds under `nice`.
- Run focused `--lib` and named `--test` targets with `cargo nextest run`, adding
  `--test-threads=1` where CI runs serially. Use `cargo test` for doctests and
  `harness = false` targets, which cannot answer nextest's test listing.
- Do not start rust-analyzer, `cargo watch`, `bacon` or other background Cargo
  work in agent checkouts.
- Never run a bare `cargo clean`: it deletes the build directory that every
  worktree shares. Use `cargo clean -p <crate>` only when a task requires it.

```sh
cargo format --check
cargo check-layout
python3 tools/check_native_dependencies.py
python3 tools/docs/check.py
```

Run tests and Clippy for the affected crates and feature modes. Use existing
SDK and fleet harnesses for lifecycle, durability and recovery changes. Follow
[testing and qualification](docs/19-testing-qualification.md) for broader checks;
[tooling instructions](tools/xtask/README.md) cover formatter and layout changes.
Do not enable `cellule_internal_tests` without its external harness.

## Documentation

The code is the source of truth. Documents are short and high-level: a purpose, a
diagram, an example, the guarantees and limits, then links to the code. Follow the
[documentation standard](docs/25-documentation-maintenance.md);
`tools/docs/check.py` enforces its limits, links and generated files.

- Keep progress logs, plans, ledgers, handoffs, dated measurements and
  qualification evidence out of the repository. They belong in issues, pull
  requests and CI artifacts.
- When a design is implemented, shorten its document and delete its plan.
- After changing a heading, a design's `Purpose:` line or a crate README, run
  `python3 tools/docs/build.py` to refresh the catalog, diagrams and crates.io
  READMEs.

## Change discipline

Read the affected code, callers and tests before editing. Keep changes focused,
preserve unrelated work, and update documentation when contracts change. Test
behavior at its owning boundary; never weaken assertions or suppress failures.
Report completed checks and their limits without overstating qualification.

Keep credentials and live fleet data out of source and output. Preserve license
notices. Reuse an active PR for follow-ups; start from updated `main` after merge.

For specialized work, consult the [Axum guide](crates/cellule-axum/README.md),
[LTX guide](crates/cellule-ltx/README.md), or
[event-delivery design](docs/design/event-delivery.md) as appropriate.

## Larger changes

Agree on the observable result, the constraints and a check that could prove
the change wrong. Read the code before asking about decisions that would
change the design. Keep routine edits lightweight.
See [working with a coding agent](CONTRIBUTING.md#work-with-a-coding-agent)
for invocation and optional checks.

| Task | Workflow |
| --- | --- |
| Scope a change or resume it in another checkout | [cellar-change](.agents/skills/cellar-change/SKILL.md) |
| Run a real host or verify an invariant | [cellar-verify](.agents/skills/cellar-verify/SKILL.md) |
| Diagnose recurring failures | [cellar-triage](.agents/skills/cellar-triage/SKILL.md) |
| Review a diff or prepare a PR | [cellar-review](.agents/skills/cellar-review/SKILL.md) |

- For delegated work, use `cellar-mapper` to trace ownership and a fresh
  `cellar-verifier` to challenge critical claims. Give each a bounded question.
  The author remains responsible for the integrated result.
- Use disposable fixtures. Never edit a live cell database or run fault tests
  against production. Resetting existing dev state, publishing, scheduling jobs,
  moving work to the cloud and merging need explicit authorization.
- Lead the review with the hardest decision to undo. Give a repeatable check,
  its actual result and what remains unverified. A retry that passed still
  needs investigation.
- When a correction recurs, identify the missing evidence, test or rule.
  Prefer a regression test for behavior and a skill for a procedure. Keep
  shared rules short and retire obsolete guidance.
