<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Maintain the documentation

The code is the source of truth. Documents explain what Cellule does, show how to
use it, and link to the code for everything else.

```text
 purpose  →  diagram  →  example  →  table of rules  →  links to the code
 one line    how it       copied      limits and         where the reader
             fits         from code   guarantees         checks the details
```

## Choose the right document

| Document | Location | It answers |
| --- | --- | --- |
| Guide | `docs/NN-topic.md` | How do I do this with Cellule? |
| Crate README | `crates/*/README.md` | What is this crate, and how do I call it? |
| Example README | `examples/*/README.md` | What does this show, and how do I run it? |
| Tool README | `tools/**/README.md` | How do I run it and read the result? |
| Design | `docs/design/` | Why does it work this way, and what does it guarantee? |
| Decision record | `docs/adr/` | Which constraint did we accept, and why? |

Keep work records out of the repository. They go stale, and Git and GitHub
already hold them.

| Instead of committing | Use |
| --- | --- |
| Progress logs, ledgers, handoffs, task lists | GitHub issues and pull requests |
| Dated benchmark or qualification results | The command that reproduces them |
| Raw logs, reports and evidence bundles | CI artifacts |
| Commit hashes, pull request numbers, dates | Git history |

## Write for scanning

[`style.py`](../tools/docs/style.py) enforces these limits:

| Element | Limit |
| --- | --- |
| Paragraph | 60 words |
| List item | 50 words |
| Table cell | 35 words |
| Prose without a heading, list, table, diagram or code | 150 words |
| Design document | 250 lines |
| Any other document | 450 lines |

- Open with one sentence that states the purpose.
- Use active voice, sentence-case headings, and one term for one concept. The
  [glossary](24-glossary.md) defines the shared terms.
- Put options, limits and errors in tables. Put parallel requirements in lists.
- Link to a constant or type instead of repeating its value or fields.

## Show working code

Copy examples from code that compiles: an example, a test or a public API. Trim
them, then link to the full source. Never invent a call to make a point.

These files are also crate documentation, so CI compiles their Rust blocks:

| Crate | Files |
| --- | --- |
| `cellule` | `application/README.md` |
| `cellule-axum`, `cellule-egress`, `cellule-python` | `README.md` |
| `cellule-container` | `README.md` and each hosted provider guide |

Mark a block `rust,no_run` when it needs a server, and `rust,ignore` only when it
is a fragment.

## Pick a diagram

| To show | Use |
| --- | --- |
| Calls between components over time | Mermaid `sequenceDiagram` |
| States and transitions | Mermaid `stateDiagram-v2` |
| Decisions or data flow | Mermaid `flowchart` |
| Directory trees, byte layouts, small topologies | ASCII in a `text` block |
| A concept that several documents share | SVG in [`docs/diagrams`](diagrams) |

Keep Mermaid portable: quote labels that contain punctuation, use no semicolons
or HTML, and stay within six participants or twelve nodes. Give every SVG a
title, a description and a `viewBox`.

## Write a design document

A design stays useful after the code lands. Record the idea, the guarantees and
the reasons, and leave the mechanics to the code.

```markdown
# Feature name

Purpose: One sentence that the documentation index reuses.

Status: **Implemented** · [Usage](...) · [Example](...) · [Code](...)

## How it works        one diagram and a short walkthrough
## Use it              a trimmed, compiled example
## Guarantees          a table: concern, behavior
## Limits              what it does not do
## Decisions           a table: decision, reason, alternative rejected
## Code map            a table: concern, source file
```

| Status | Meaning |
| --- | --- |
| `Implemented` | Shipped. The code decides any disagreement. |
| `Experimental` | Shipped behind an explicit opt-in, or not yet qualified for production. |
| `Proposed` | Not built. Describe the problem, the idea and the open questions. |

When an implementation lands, delete its plan, shorten the design, and update its
row in the [design index](design/README.md). See [HTTP hosting](design/http-hosting.md)
for a model.

## Check your change

```sh
python3 tools/docs/style.py docs/05-sdk-and-lifetimes.md   # one draft
python3 tools/docs/build.py                                # regenerate
python3 tools/docs/check.py                                # everything CI checks
```

`build.py` writes these files, so edit their sources instead:

| Generated | Source |
| --- | --- |
| `docs/catalog.json`, `docs/index.html` | Titles and `Purpose:` lines, [`build.py`](../tools/docs/build.py), [`explorer.html`](../tools/docs/explorer.html) |
| `docs/diagrams/*.svg` | [`build.py`](../tools/docs/build.py) and [`illustrations.py`](../tools/docs/illustrations.py) |
| `crates/*/README.crates.io.md` | The `README.md` beside it, with links pinned to the crate version |

Preview a page on GitHub, or open [index.html](index.html) for the offline
explorer. Check that each diagram reads well in light and dark themes. To share a
diagram as an image, run `python3 tools/docs/render.py architecture`; Git ignores the
PNG.
