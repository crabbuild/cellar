---
name: cellar-triage
description: Investigate a batch of Cellar failures, a flaky CI test, or a recurring maintenance check. Group evidence by cause, reproduce failures and verify requested fixes.
---

<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Diagnose recurring failures

Use the requested component, runs and time window. For a recurring check with
no write request, report findings only. Read [change discipline](../../../AGENTS.md#change-discipline)
and the relevant [workflow](../../../.github/workflows) before replaying CI.

## Identify the cause

- Match failures to revision, platform, feature set, runner, target and case.
  Count distinct failing runs. Keep retries separate. A passed retry is still
  evidence of an intermittent failure.
- Group by the first violated invariant or common failing operation. Keep
  unrelated symptoms and unexplained reports visible. Check for an active fix
  before starting another.
- Replay a representative case from each in-scope group in an isolated fixture.
  Check the [shard definitions](../../../tools/native_test_shards.py) for split
  targets, duplicate target names across packages and serial execution. Preserve
  the original deadline and concurrency inside the fixture.
- For an intermittent result, vary one factor at a time. Compare event order,
  lease expiry, resource pressure and teardown against a passing run. Capture a
  minimal deterministic regression when possible.

## Verify a fix

If asked to fix, change the owning boundary, then rerun the reproducer and the
other affected cases using [cellar-verify](../cellar-verify/SKILL.md). For a
flake, choose a bounded repeat count before the run. Use fresh state per attempt
and report failures over total attempts before and after, including any retries.

If reproduction fails, report the checked cases, competing explanations and the
smallest missing input that would distinguish them. Avoid speculative fixes,
timeout increases, weakened assertions and duplicate PRs.

A recurring assignment can be as small as this one.

> Review the last week of native CI for cases that passed only on retry.
> Pick the most frequent one without an active fix. Reproduce it locally and
> report the failing sequence or the missing evidence. Leave the tree unchanged.

Scheduling, dispatching CI and publishing changes each require authorization.
