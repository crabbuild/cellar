---
name: cellar-change
description: Scope and deliver a substantial Cellar change across components, or resume one in another checkout. Use for new contracts, redesigns, and measurable performance or reliability goals.
---

<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Change a Cellar contract

Start with the requested outcome. Respect a planning-only request. Keep decisions
and work records in the conversation or the existing issue or PR.

## Trace the change

Read [the conventions](../../../AGENTS.md), check `git status --short --branch`
and identify the starting revision. Follow one real caller from its public entry
to the owner of the decision, the effect, the completion and the observable result.
Use [architecture](../../../docs/03-architecture.md) to orient yourself, then verify
each step in code.

- Point to the owning symbols, affected callers and tests. Include feature gates,
  persisted bytes or wire formats if they constrain the change.
- Trace one failure through the same path. Identify the first point at which
  a wrong result could escape. What observation would distinguish it from success?
- Identify the most expensive decision to reverse and the smallest test that
  could disprove the proposed behavior. Separate missing evidence from open design
  choices.

## Agree on the outcome

Ask only about unresolved choices that materially change behavior, scope or cost.
Start with the highest impact question, include a recommended answer and explain
its consequence. Use the code for routine details. Summarize the agreement briefly.
For a design spanning crates, follow the
[issue-first convention](../../../CONTRIBUTING.md#open-a-pull-request). Keep the
issue draft in chat unless publication is authorized.

```text
Outcome       What a caller can observe, with a baseline and a target
Boundaries    What must stay true, what is out of scope, who owns the contract
Proof         A reproducer or comparison and the failure case it must cover
Review first  The costly decision, its trade-off and how to undo it
```

For example, retrying a command after a lost reply should return the original
receipt and leave one write after restart. Reusing its ID with different input
must still fail. Keep the public API and the durability policy fixed.

## Deliver and verify

- Reproduce the failure or measure the baseline first. For speed work, hold
  workload, features, machine and profile constant and compare outputs too.
- Implement one observable behavior through its owners. Test the contract before
  expanding to other callers. Keep the remaining agreed outcomes in view.
- Use [cellar-verify](../cellar-verify/SKILL.md) at each affected boundary.
  If a design assumption fails, report the evidence and revise the approach.
  Escalate decisions that would change the agreed contract.
- Start [review](../cellar-review/SKILL.md) with the expensive decision. Include
  any deviation from the brief and why it was necessary.

## Resume elsewhere

For a requested transfer, give the receiving session the brief, base and head
revisions, branch or PR, outstanding local edits, last passing and failing commands,
environment requirements and next unresolved check. Flag work unavailable remotely.
Never send credentials, local state or raw fleet logs.

Confirm the receiving checkout contains the intended diff and can run the chosen
fixture before relying on earlier results. Keep one writer per path. Use separate
checkouts for concurrent edits and verify the integrated result again.
