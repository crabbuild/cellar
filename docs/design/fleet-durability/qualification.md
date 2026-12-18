<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Fleet durability acceptance and rollout

Purpose: Define the tests, failure evidence, deployment decisions and recovery actions required to ship protected Fleet durability.

[Technical design](README.md) · [Implementation plan](implementation.md) · [Delivery queue](tasks.json)

**Acceptance gates.** Case identifiers below name required outcomes.
Consult the [task evidence](tasks.json) for recorded results. Production claims apply
only to the exact workload, storage provider, fault model and artifact
tested. Keep failed and blocked runs with their original limits.

## Reproduction path

Run from the checkout under the [build rules](../../../AGENTS.md) and
[qualification guide](../../19-testing-qualification.md). Verify the
workspace volume on this development Mac before Cargo work. Stop if its
shared target path is off the workspace volume. These commands exercise
existing targets after a runtime change.

```sh
df -h ~/.cargo/targets/
cargo nextest run --locked -p cellar-logic --tests --test-threads=1
cargo nextest run --locked -p cellar-main --all-features --lib --test native_log --test native_log_protocol --test native_replication --test native_replication_reload --test native_node --test-threads=1
cargo clippy --locked -p cellar-logic -p cellar-main --all-features --all-targets -- -D warnings
cargo format --check
cargo check-layout
python3 tools/check_native_dependencies.py
python3 tools/docs/check.py
python3 docs/design/fleet-durability/plan.py check
```

Add pure integration tests in `crates/cellar-logic/tests/`. The logic
crate disables its library test harness. Extend the existing named native
targets where possible. Assign new native binaries in
[the shard inventory](../../../tools/native_test_shards.py) and run its
`check` command. Add tests for the affected admin, console, CLI, SDK,
language and feature configurations as those surfaces change.

Use the [existing disposable Fleet harness](../../../tools/perf/README.md#writes-in-flight-and-ambiguous-responses)
with a fresh candidate image from that guide and isolated storage. This
is the container control run. The [native fault cuts](../../../tools/perf/README.md#native-follower-recovery-cuts)
cover local recovery before replay. Follow the [release runbook](release-runbook.md)
for the local matrix, provider adapter and isolated canary rehearsal.
See the [current release decision](fd-14-15.md) before scheduling a rollout.

```sh
python3 -m unittest discover -s tools/perf -p 'test_faults.py'
python3 tools/perf/faults.py --image "$IMAGE" \
  --cells 128 --concurrency 16 --max-resident 16 --max-cached-routes 8 \
  --max-requests 128 --shutdown-ms 60000 \
  --scenario bucket fleet isolation peer-partition
```

Require a new output location for each run. Never reuse live volumes,
credentials, leases, application data or production bucket prefixes.
The [10,000-cell report](../../../tools/perf/results/2026-10-12-embedded-10000-reference.md)
and [recovery timing report](../../../tools/perf/results/2026-10-18-counter-relay-recovery.md)
are historical controls. Their full-audit times cannot establish a
first-request objective for a new candidate.

## Independent oracle

Journal each command ID, normalized input digest and intended requirement
before submission. Store the client log outside the failure domain under
test. Use an application receipt committed atomically with each mutation.
Capture the observed owner, epoch, follower set, fault interval and verified
coverage separately. A log message, handler entry or local commit cannot
classify a client response as successful.

Before any replay, audit the original state. Every acknowledged operation
and every response consumed successfully by the loss proxy must have its
original receipt under the promised failure model. A genuinely ambiguous
operation may have occurred zero or one time. A definite pre-submit refusal
must have no effect. Check counters, ordinal continuity and payload digests.
Do not turn a missing acknowledged receipt into a pass by retrying it.

After that audit, reconcile eligible ambiguous operations with their original
IDs and inputs. Check another read, a new proven write and a retained
restart. Require exact receipts, no duplicate effects, only one serving
owner per epoch, fenced stale outputs and complete joined shutdown reports
for surviving nodes. For deliberate proof destruction the expected outcome
is blocked recovery. Never include those cases in a recovery success rate.

## Acceptance cases

Each row requires a positive control and an injected failure or invalid
input. Run the core transitions deterministically, then prove the adapter
boundary with real files and transports. Record the actual selected proof.
A test that accidentally used the bucket cannot qualify a follower cut.

| Case | Action | Required observation |
| --- | --- | --- |
| F01 | Run default Fleet and Bucket controls. Lose a reply after successful output. Corrupt a saved receipt in a copy of the trace. | Original receipts survive before replay. The auditor rejects the altered trace. |
| F02 | Hold both data upload paths, confirm one follower proof, kill the owner and withhold the only follower disk. Restore it. Repeat with an unreadable retained bundle. | No successor, seal or destructive cleanup while proof is missing. Valid evidence restoration permits retry. Corruption remains blocking across repeated scans. |
| F03 | Allow the adapter wait to succeed, then revoke ownership or fence the activation. Exercise shared barriers, cancellation, missing samples and process restart. | No stale output. Adapter, barrier and delivery counts have distinct denominators. Missing or reset samples do not display healthy zeroes. |
| F04 | Vary installed width from zero through two and minimum from one to two. Delay one fsync, fail marker publication, inject short and reordered replies and a late completion after swap. | Only a complete eligible set earns peer proof. Otherwise require bucket plus current ownership. Reused epochs, short prefixes and stale markers fail. |
| F05 | Exercise both startup APIs, policy mismatch, duplicate hosts, stale zones, missing profile, changed disk and same-width replacement. Start with too few legal peers. | Invalid configuration refuses. A legal but undersupplied fleet uses bucket proof. No ineligible assignment earns credit. Existing API callers still compile. |
| F06 | Hold PUTs, fill ship, upload and follower disk pools, cancel entered workers and drop waiters. Mix one oversized row with small cells. Restart mid-bundle. | Checked high-water values remain within each cap. No hole earns ticket credit. Eligible small work and controls progress. Joined shutdown releases every reservation. |
| F07 | Race two reservations at the final byte and row, cross the age threshold during apply and before output, evict a dirty cell and complete a late upload. | No double refund or overcommit. A tripped wait requires bucket proof. Stopped tails remain covered. Normal peer grants resume only after drainage. |
| F08 | Disable data uploads alone, then isolate all store access. Separately partition peers while keeping the store usable. Heal in different orders. | Limits bound additional peer credits. Lease expiry fences the owner. Bucket fallback preserves ownership checks. Verify each acknowledged receipt before replay. |
| F09 | Concentrate traffic on two receivers, saturate one, introduce a slow disk and then oscillate load around the threshold. | Hard placement survives. Receiver reservations reject overflow. Valid moves respect cooldown and drain. Record incoming skew, fallback duration and change count. |
| F10 | Interleave two recruits, a partial reservation, freeze, renewal, delayed CAS success, owner death and stale retries. Exhaust the reservation map. | Every publishable assignment remains represented. No new reservation after freeze. Unknown results retain obligations. Reusing a request with changed input fails. |
| F11 | Retire a node holding another owner's only witness and its own cells. Kill the coordinator before and after each durable step. Lose the exclusion reply and attempt restart. | Resume the same intent. Block on missing evidence or restart risk. Only the exact excluded disk with zero obligations receives a terminal receipt. Replacements remain protected. |
| F12 | Crash during uploads, takeover and fold. Interrupt the recoverer, corrupt a checkpoint hint, delay a claim heartbeat and inject an older owner's completion. | Preserve recovery authority, exact history and no stale releases. Time recovery phases independently and verify new writes. |
| F13 | Hold ownership counts equal while skewing work. Pause a receiver, expire samples and pin hot cells using requests or alarms. | No active or pinned cell moves through dormant balancing. Bound churn. Report residual imbalance and compare latency with weighted-count control. |
| F14 | Replay sparse, bursty and saturated traces with token changes, delayed listings, long upload stalls and failed conditional writes. | No cached authority shortcut. Reconcile request counts, amplification, oldest coverage and tail latency against fixed batching. |
| F15 | Send a bucket-required mutation through a peer. Win the peer race, lose a reply and retry under a weaker requirement. Withhold a required predecessor witness. | Verify per-cell coverage, ownership and retained minimum before success. No repeated mutation. Missing history still blocks startup. |
| F16 | Run the deployment campaign with both peer transports, verified fault injection and original request deadlines. | Every applicable safety case passes on the candidate. Resource and service objectives pass independently. Missing stages or evidence block promotion. |
| F17 | Attempt incompatible startup, interrupt a canary deployment, disable optimizations and restore service from retained history. | Incompatible nodes refuse. No profile downgrade or mixed authority. Reconcile receipts and new writes before reopening traffic. |
| F18 | Benchmark a disposable warm copy against ordinary hydration. Supply stale, incomplete and corrupt images. | Measure latency and extra resources. Never activate from the copy alone. Record the decision and unsupported failure modes. |
| F19 | Model a transfer interrupted around source seal, effect transfer and target publication. Replay stale routes. | No dual writable histories, lost receipts or duplicated pending effects. Document any counterexample and withhold implementation approval. |

## Deployment campaign

Declare the supported envelope before the first measured run. Use identical
resources, workload seeds and fault schedules for reference and candidate.
Run at least three paired repetitions in alternating order for each timed
comparison. Save raw observations and sample counts. A tiny number of crash
trials warrants individual times, not percentile claims.

| Stage | Proposed minimum exercise | Promotion gate |
| --- | --- | --- |
| Deterministic | Enumerate event permutations at each reservation, activation, coverage, seal and freeze edge. Include overflow, duplicate, dropped and stale events. | All assertions pass. Retain minimal failing traces. |
| Local processes | Three processes with independent directories, real syncs, local RustFS, 128-cell receipt controls and 10,000-cell recovery. Exercise daemon and embedded paths. | Both append transports, Fleet, protected Fleet and bucket-only controls. No bypass or missing fault witness. |
| Independent hosts | Six hosts across three zones, two per zone. Place one owner and two followers in different zones. Remove a zone during writes. Separately lose an owner and one follower with the other retained. | Reconcile every protected success. Require bucket proof when only two zones remain. Measure degraded availability separately. |
| Elasticity | Grow from five to ten hosts and return to five with legal three-zone placement throughout. Reboot a donor and kill a coordinator during draining. | No orphaned obligation or deletion permission on a nonterminal operation. Verify all terminal receipts and all remaining owners. |
| Soak | At least 24 hours of independent arrivals, skewed hot cells, sparse wakeups, growing values, background alarms, outbound events and store stalls. Repeat on each claimed provider. | No leak, uncontrolled backlog, missing receipt or silent policy weakening. Pass the predeclared performance and cost gates. |

Include an explicit deployment drill for permanent loss of all required
witnesses. Recovery must stop and retain evidence. Preserve a separate
bucket-only control with no outstanding predecessor dependency and verify
its entire restoration after all local disks are discarded.

## Evidence and release decision

Before starting, freeze the reference and candidate commits, lockfile,
artifact hashes, platform and storage profile, network and zone layout,
effective policies, build commands, seed, sample duration and numeric
objectives. Agree on thresholds for each workload with the deployment
owner. A missing threshold leaves performance qualification open.

| Measure | Definition and decision |
| --- | --- |
| Safety | Zero missing acknowledged receipts under the declared model, duplicate effects, stale outputs, premature removals or invalid history admissions. Any violation stops the release. |
| Exposure | Record peak reserved plus credited uncovered rows/bytes without double counting, age at peer grant, time above age limit and time to recover. No grant may cross its configured limit. |
| Resources | Record per-pool charged peaks, refused admissions, actual RSS, physical disk, file descriptors, worker counts and post-join balance. Require all configured caps and deployment headroom. |
| Availability | Measure from fault injection through detection, first affected verified read and proven write, recovery of the predeclared active set, and full ledger verification. Include stalls, errors and unresolved requests. |
| Performance | Record offered and completed operations, p50/p95/p99 end-to-end and proof wait, throughput, fallback fraction and recovery traffic. Compare under the same successful operation mix. |
| Cost | Count requests by class including retries, stored byte-hours and transfer bytes. Normalize by successful mutations and by idle cell-hours separately. Apply the declared provider prices and retain unpriced counts. |

Keep immutable manifests, raw per-attempt results, fault witnesses, resource
samples, audit output, stop reports and checksums outside the source tree.
Commit only sanitized summaries and stable evidence references. Record
failed attempts, exclusions, exact scenario IDs, reviewers and the decision.
A blocked safety case cannot be waived by faster timings. Run the whole
campaign again if the candidate changes.

## Rollout and stop procedure

1. Run observability and shadow placement on disposable infrastructure.
   Compare the non-enforcing decisions against real proofs. Keep current
   policies for control runs.
2. Use marker 1 and a coordinated hard cutover for changed persistent or
   wire shapes. Start an isolated fresh fleet and prefix. Reject mixed
   builds and unregistered disks. Do not reuse a prefix with untracked
   follower dependencies. Existing data conversion requires separate work.
3. Enable a canary for a bounded new workload with its own identity space.
   Verify topology, exposure, resource budgets, recovery and retirement
   before increasing load. Keep one compatible, tested recovery build.
4. Stop expansion on any safety violation, missing audit data, budget
   breach, repeated reconfiguration, persistent fallback or missed
   objective. Pause optional balancing and batching. If proof admission
   is uncertain, close new writes, join work and preserve every disk,
   receipt, lease, bundle and reservation.
5. Restore the required witness or infrastructure, reconcile outstanding
   intents and recover predecessors under the same policy. Use an earlier
   build only if it enforces the same protocol and record shapes. Otherwise
   repair forward on the compatible build. Verify the original ledger,
   a new write, ownership uniqueness and shutdown before resuming.
   Never roll back by deleting logs or weakening the configured minimum.
