<!-- Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0. -->

# Team delivery

Decide who owns each part of a Cellule application, and change shared contracts without
breaking callers.

![A loop of six steps: domain contract, vertical slice, qualification, rollout, operation, and review of what you observed.](diagrams/team-delivery.svg)

## Give every decision one owner

| Decision | Owner | Write it in |
| --- | --- | --- |
| Cell names, business rules and schema | Domain team | [Application brief](templates/application-brief.md) |
| Operations, errors and retries | The team that provides the API | [Service contract](templates/service-contract.md) |
| Who may call what, and how tenants stay apart | Security, with the domain team | [Service contract](templates/service-contract.md) |
| Nodes, object store, network and limits | Platform team | [Configuration](11-configuration.md) in version control |
| Load and failure targets, rollout, restore | Operations | [Release checklist](templates/release-checklist.md) |

One person can hold several roles. Each decision still needs one name.

## Call the owner, never its data

Only the owning application binds its cells. Every other team calls it through a service:

```rust
// The public API knows the ledger by its binding, and cannot reach its cells.
context.service("LEDGER")?.fetch(&context, request).await?
```

The [team services example](../examples/team-services/README.md) runs this with two
applications. The ledger must check the caller's rights again, because a binding does not
say who the end user is.

## Change a contract safely

1. Add the new form, and keep accepting the old one.
2. Release the provider first. Check that old callers still work.
3. Move each consumer to the new form.
4. Remove the old form when no caller, stored message or running workflow uses it.

Cell names never change, because a new name leads to a new, empty cell. The
[compatibility rules](12-packaging-deployment.md#keep-both-versions-compatible) cover
schemas, messages and workflows.

## Deliver one slice at a time

Start with one command that works from end to end: authorized, safe to repeat, tested with
concurrent callers, deployed, and restored from a backup once. Add workflows, read models
and scale after that.

## Ask these questions in review

| The change touches | Ask |
| --- | --- |
| Business rules | Which cell owns this rule? What do a duplicate and a lost reply do? |
| A cell's name or size | Can one key become too busy, or grow without end? |
| A schema or a message | Can the previous version read what this one writes? |
| Configuration | Which limit moves, and what did you measure? |

Write a [decision record](adr/README.md) when you change cell identity, a transaction
boundary, durability, isolation, the object store or the rollback policy.

## Agree before a release

- Test and ship the same bytes in every environment.
- Name who can stop a rollout, who decides on a rollback, and who reconciles commands that
  got no answer.
- Work through [production readiness](21-production-readiness.md) first.
