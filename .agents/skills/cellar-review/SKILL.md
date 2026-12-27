---
name: cellar-review
description: Review a Cellar diff or prepare a pull request for human review. Prioritize correctness, hard-to-reverse decisions and gaps in the evidence. Use for pre-merge review and PR follow-up.
---

<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Review a Cellar change

Establish the requested base, head and scope. Check `git status --short --branch`,
the branch diff from the merge base, staged and unstaged diffs, and relevant
untracked files. Distinguish local edits from what reviewers can see on the PR.
Inspect filenames and contents for accidental state, credentials or unrelated work
without printing sensitive values.

## Start with the hardest decision to reverse

Trace each affected contract through its callers. Use the relevant questions.

| Area | What could go wrong? |
| --- | --- |
| Ownership, recovery | Can a stale completion admit work, release output or replace a newer owner? Can failed recovery serve traffic? |
| Durability, LTX | Can a local commit or captured WAL be mistaken for proof? What survives cancellation, takeover and replay? |
| SDK, RPC, queues | Can a lost reply cause a second mutation? Are receipts, typed failures and retry limits preserved? |
| Host, adapters | Can a resource outlive shutdown? Do feature modes preserve the native dependency boundary? |
| Stored or public contracts | Can a reader misinterpret bytes or a caller silently change behavior? What would reverting the binary leave behind? |

Check the governing [architecture](../../../docs/03-architecture.md) and the
specific component contract. For critical claims, use the
[verification procedure](../cellar-verify/SKILL.md#challenge-a-claim).
When an independent check is requested, supply the verifier with the claim,
revision, diff scope and constraints. Withhold the proposed explanation.

## Return the review

Lead with substantiated findings in severity order. Give the file and line, the
trigger, observable impact and a reproducer or precise code path. Distinguish
unverified concerns from defects. If no issues survive, say what you checked
and which important cases remain uncovered.

## Prepare a PR when requested

Use the [PR template](../../../.github/pull_request_template.md). Include a check
the reviewer can repeat for the riskiest decision. Respect
[contribution rules](../../../CONTRIBUTING.md#open-a-pull-request) and reuse an
active PR. For a draft-only request, return the text in chat.

Only commit, push, publish or respond on the user's behalf within the requested
scope. Select intended paths explicitly. If a push could trigger auto-merge,
confirm that merging is authorized before pushing.

When asked to follow CI, recheck the latest head after fixes, distinguish unrelated
failures and stop on a genuine blocker. Leave merging to the maintainer unless
explicitly requested.
