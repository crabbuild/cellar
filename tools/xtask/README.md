<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Formatting and layout tool

Format Rust code, and check where modules and tests live. CI runs both checks on every
pull request.

```sh
cargo format          # Format every Rust file in the repository
cargo format --check  # Write nothing, and fail if a file would change
cargo check-layout    # Write nothing, and fail if a module is in the wrong place
```

Run them from the repository root or from a crate directory. They need Git and rustfmt:

```sh
rustup component add rustfmt
```

| Run | When |
| --- | --- |
| `cargo format` | Before you commit |
| `cargo check-layout` | After you add, move or split a module |
| `cargo format --check` | To see what CI will say |

## What `cargo format` does

It runs rustfmt, then adds the blank lines between declarations that Cellule uses. Stable
rustfmt has no option for those.

- It formats the `.rs` files that Git tracks, and new ones that Git does not ignore. It
  leaves `vendor/` alone.
- Imports, modules, constants and type aliases stay grouped.
- Comments, attributes and documentation stay with their declaration.
- Strings, macro bodies and `#[rustfmt::skip]` items keep their spacing.
- If one file does not parse, no file changes.

## What `cargo check-layout` rejects

A file `feature.rs` beside a `feature/` directory that holds Rust files, even if they are
only tests. Use one of these layouts:

| Module | Layout |
| --- | --- |
| Has child modules | `feature/mod.rs`, with each child beside it |
| Has many tests | `feature.rs` and `feature_tests.rs` |
| Has a few tests | `feature.rs`, with the tests at the end |

Declare a separate test file like this:

```rust
#[cfg(test)]
#[path = "feature_tests.rs"]
mod tests;
```

The full conventions are in [AGENTS.md](../../AGENTS.md#rust-quality-and-module-layout).

## Change this tool

```sh
cargo test -p cellule-xtask --locked
cargo format --check
cargo check-layout
```

| Concern | Source |
| --- | --- |
| Commands and file list | [main.rs](src/main.rs) |
| Blank lines between declarations | [spacing.rs](src/spacing.rs) |
| Module and test placement | [layout.rs](src/layout.rs) |

The commands are Cargo aliases in [.cargo/config.toml](../../.cargo/config.toml).
