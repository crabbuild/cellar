<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Paged initial range maps

Purpose: Let a Raft namespace select its first range map with up to its directory's `max_groups` groups.

## Problem

A namespace's first [directory](../../../../crates/cellar/durability/raft/cell_groups/directory/mod.rs)
mutation listed every initial route in one JSON catalog record, bounded at
64 KiB. Byte arrays encode as JSON number lists, about 300–450 bytes per route,
so `RangeDirectory::request` admitted at most 128 initial routes, or 64 over a
standby root. With 1,024 cells in 256 groups of four, initialization refused with
`Raft catalog: Limit` before any group started.

Publication also built the first range tree with one AVL insert and one group-index
update per route. Each step read and rewrote a path of immutable pages, one
after another, inside the directory's single operation deadline (5 s by default,
which the scale harness uses). Doubling the record bound alone would therefore
time out on constrained voters.

## Options

| Option | Result |
| --- | --- |
| Compact route encoding (hex or positional fields, shared bounds) | Two to three times more routes per record: still a fixed ceiling. It also changes every tree page and replacement record. Rejected. |
| Birth at most 128 groups, then split | Each split is a complete live transfer (seal, install, archive, activation and retirement). Reaching 256 groups would take 128 transitions of empty groups. Splits remain the way to reshape a live namespace, not to initialize one. Rejected. |
| Page the initial route list | Each record stays bounded. The count is limited only by `DirectoryLimits::max_groups`, and replacements are unchanged. **Chosen.** |

## Format

This is a hard cutover under catalog marker 1. There is no legacy reader.

- A directory request gains a required `next` field: the digest of its first
  continuation page, or null. Only a request without parents may continue. That
  covers an initial map: the genesis map, the first map over a standby root and
  the managed first group.
- The request record holds the first 64 children. Each continuation page
  (record kind 185) binds the namespace and operation, holds the next 64 routes
  (1–64 on the last page) and names its successor. Pages are built back to front,
  so the request digest commits to every route in order. Each record is still at
  most 64 KiB.
- `DirectoryMutation::encode()` returns the request record followed by its
  continuation records. Every record is self-delimiting, so persisting these bytes
  is still the exact intent. `decode_mutation` checks each record's framing,
  canonical encoding, digest chain, page shape and binding. It then validates the
  assembled request as before: complete coverage, epoch one and unique groups.
- An initial map admits up to `max_groups` routes. A replacement keeps at most 64
  parents and 64 children, all inline.
- The journal still commits the request digest. Publication stores the request
  and each page under `changes/<digest>`. Routing repair still refuses initial
  publications, which have no parents.

## Publication

An initial map has no base tree or group index. Instead of one insert per route,
publication:

1. verifies every child's permanent birth reservation, then their admitted
   intents against one inventory observation, each with at most 16 reads in
   flight;
2. builds a balanced AVL tree bottom-up from the ordered routes, splitting at the
   median so sibling heights differ by at most one, and creates its pages with
   the same window;
3. builds the hash-radix group index in one pass. With no deletions, its shape
   depends only on the key set, so it equals the index built by inserting the
   same keys one at a time.

The journal, operation index, head create or CAS, pin and confirmation are
unchanged. Every page is content-addressed and deterministic. A retry rebuilds
identical pages, so an interrupted publication resumes only its identical first
head, and a lost response is reconciled through the operation index. A competing
initializer still loses the head create or CAS. Replacements keep their existing
sequential path.

One operation deadline still bounds the whole first publication. Paging removes
the record bound, but publication time still grows with the route count, and the
intent and its tree pages are held in memory in proportion to it. Very large maps
need a longer `operation_timeout_ms` (at most 60 s).
