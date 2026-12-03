<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Cell-group implementation handoff

Purpose: Current implementation checkpoint, evidence transfer and next executor steps.

## Current CG-17 handoff through main `01bac7db2`

Formal acceptance remains **0/32**. The runner inventory schedules 592
JavaScript and 592 Python cells.

### Implementation closeout

The implementation goal uses focused evidence for the highest-risk public
paths. The full matrix, formal case acceptance and the release default stay
in their existing plans. Keep the closeout changes together in
[PR #314](https://github.com/crabbuild/cellar/pull/314).

1. **Invocation settlement.** Both independent RustFS split-leader cuts
   passed at materialized Quorum on `5fe54ea8b`. The separate source and
   target kills proved the original receipts, definite capacity refusals
   and unchanged committed target data. Use the same-group physical result
   and the existing S3 and WAL-focused controls for the other recovery paths.
2. **Container ownership.** Supervised Destroy passed at both materialized
   Quorum and extent-backed S3. The leased WebSocket committed its 1006
   callback in both profiles. The extent S3 rerun at `a447425ee` proved the
   callback at 56,939 ms and relay exit at 86,657 ms, inside the original
   90-second window. The source-pinned verifier checked both SIGKILLs
   and the intervening restore to RF3 in the Docker journal. The materialized
   Quorum rerun stopped before any voter started. The guest manifest check
   expired after 35 seconds, and the untimestamped controller log recorded
   the post-publication listener message. A materialized retry is queued
   with timestamped controller output and the original deadlines. The
   recreated Colima guest lacked the cached voter and controller images.
   The queued retry rebuilds those images at their original source revision.
   Keep volume recovery at its design milestone.
3. **Guest adapters.** Node and bundled V8 passed the exact SQL
   child-reply-loss cut on independent Docker voters and RustFS at
   `df736fd19`. Each run verified one ledger record across two groups at
   one-cell materialized Quorum. At `a3f603f2b`, Node passed the buffered
   and finite-stream named Fetch cuts at the same physical profile. Both
   drivers now select 16 retry profiles per runtime across namespace modes,
   image forms, durability minima and occupancies. S3 matches the target's
   flushed receipt to the receipt the origin authenticated. A third voter
   independently holds and restores a covering archive and checks the
   original retained child. Physical S3 runs and the additional Quorum
   runs remain due. A Node run of the two-cell extent Quorum profiles is
   queued in both namespace modes. The hosted CPython admission test passed
   typed overload, cancellation and fresh admission in the original term.
   Track the remaining runtime scenarios in the 1,184-cell inventory.
   The recreated Colima guest used 2 GiB and killed the Node and V8
   compilers during alarm image builds. The dedicated profile now uses
   8 CPUs and 16 GiB. The alarm rerun is queued at the original revision.
   The packaged named shutdown diagnostic fills three guest ingress permits,
   checks typed HTTP 503 overload, then closes and joins the exact held
   connections. It verifies permit and byte release and fresh admission.
   It also parks a named child after its first checkpoint, records its
   identity, stops and restarts the retained target, then reads the original
   interruption and proves fresh target admission. The Node/RustFS
   materialized Quorum run is queued. The managed standby diagnostic now
   measures, starts and admits a fourth packaged guest host, checks the
   two original RF3 groups and joins all four processes. Physical standby
   evidence remains due. The `--managed-leader` guest diagnostic now
   exercises the five-fault schedule through both guest groups. It checks
   the original committed prefix after SIGKILL, ordinary Fetch refusal
   from the physical minority, catch-up, both exact membership changes
   and retained restart with a fresh standby boot. The Docker journal
   binds each cut to the original processes. Physical evidence for this
   diagnostic remains due. Canonical shutdown still needs
   coverage of the remaining declared budgets.

Main #312 adds separate local and forwarded binding-proof admission. Both
lanes now contribute to the shutdown retained-call count and to the reported
controller budgets. The recorded physical runs below keep their original
source revisions.

1. Finish exact invocation settlement. Main includes the private source read
   limit, indexed target reservation and in-place expiry. The retained and
   live native drills on the private-limit revision reached the source arm
   and committed the target reservation, then expired before callback entry.
   The controller fixture has two ordinary slots. The parent and child
   retain both while the child asks for its exact source proof. Authenticated
   source proofs have dedicated node and namespace admission. Private target
   routing also has bounded namespace admission so a local reservation can
   acquire its command slot while the route is retained. The retained-restart
   fixture uses two ordinary slots at both levels. Main includes opt-in
   RustFS checks at Quorum and S3 with full target receipt and client counts
   (#313). The `binding-capacity` suite runs them with distinct prefixes.
   The source reserves the destination row and arm bytes before admitting
   the target. When the target history is already resolved, Prepare and
   reservation-open share one source checkpoint. At a fixed SQLite page cap,
   the arm updates the reserved fields in place. The live writer retains
   the request bytes and the durable intent stores its identity and digest.
   The preallocated compact reference preserves the packed row width through
   claim and settlement, including overflowed rows at the 512-byte, 4 KiB
   and 64 KiB page ceilings. The source pins the ordinary recovery receipt at
   insertion and clears the prior pin in the same transaction that advances
   the intent. This removes the separate pin index. The first durable RPC
   checkpoint now reserves the exact system client row in the same transaction.
   Its first private receipt consumes the floor. Settling the final obligation
   releases an unused floor. This cuts over the shared client layout and
   counts the floor against the existing client limit. Receipt-free expiry now
   preserves the packed row width by storing the exact step and original due
   time together in the terminal checkpoint. This reuses overflow pages and
   removes the active due-index key. An admitted target now also preserves
   row width when entering or sealing its tentative receipt. Entry erases
   the claim, while sealing retains the exact claim and original due time
   for private reconciliation. A fixed-width destination key also allows
   pre-arm cleanup to remove a zero predecessor without relocating overflow
   pages for a long cell name. The key retains the source epoch and lane and
   uses the canonical target history digest. Source intent confirmation
   keeps the variable-length body in a rowid table with bounded identity and
   due indexes. Its exact deletion removes the row without promoting a
   variable-width interior cell. All 58 focused SQLite tests pass. Bundled
   SQLite controls passed 42,912 capped destination deletions and 32,184
   capped intent confirmations across supported page sizes and auto-vacuum
   modes. Capped expiry and target entry and seal controls also pass. At
   a full 1 MiB image with 64 KiB pages, claim, settlement and confirmation
   retained their ordinary receipts. Effect discovery now rotates its first
   choice on each pass through a group so a repeated ordinary refusal cannot
   keep due invocation or binding recovery behind the same last committed
   operation. Five focused scan tests pass. Unresolved intents now reserve
   fixed-width receipt rows on the exact source maintenance stream. Each
   recovery transition exchanges its next placeholder for the committed
   receipt in the same transaction. The physical pages count against the
   existing receipt allowance. An unrelated maintenance write must preserve
   the remaining placeholders or roll back. Capped controls exercised two
   interleaved intents, an unrelated binary result and a refused stale
   transition. All 74 focused receipt, capacity and effect tests passed.
   Cellar and its downstream admin crate passed metadata checks on `3520d2ebb`.
   Initial destination preparation and ordinary business results still
   need space. At full receipt, client and byte limits, a proved pre-arm
   abort observes vacancy without allocating a target row. Armed vacancy
   refuses and preserves the original obligation. Legacy retirement can
   still prove an existing receipt or an expired floor. A full-image result
   write rolls back pending changes. A target without a committed checkpoint
   can be sealed. A target with a committed checkpoint returns the exact
   `Interrupted` outcome and retains its committed changes. WAL capture
   ceilings and independent owner-loss evidence remain due. Cellar and the admin
   crate passed a metadata check on the retirement change at `233b61cdb`.
   The hosted RustFS receipt and client capacity tests passed at both minima
   after the oracle checked reuse of the one released settlement slot. The
   routed full-image tests also passed at both minima. Each child used all
   128 KiB, committed one checkpoint and attempted a valid 32 KiB result.
   After retained restart, public receipts proved the original parent and
   exact one-checkpoint child interruption. The committed counter and image
   size both survived. The local RustFS leader-stop fixture also exercised
   orderly shutdown of the original leader host at both minima. It required
   the same surviving voters to prove a higher term and settle the exact
   original parent and one-checkpoint child. Quorum passed on repeat. One
   S3 repeat reached the source arm and tentative target receipt but timed
   out before the child's first committed checkpoint. The exact S3 case
   passed in isolation on rerun with the original five-second deadline.
   In those S3 runs the parent requested S3 and the child was admitted
   at Quorum. The `binding-capacity` suite now includes a separate hosted
   leader-stop case that proves S3 at both ends. Ordinary target commands
   requesting Quorum received S3 receipts under the durable namespace
   policy. The child's first checkpoint reached S3 in 256 ms after apply.
   The exact parent and one-checkpoint child settled as `Interrupted`
   after the old host stopped. This case and the mixed-minimum control
   both passed against owned local RustFS. The fixture shares one host process.
   The extent-backed S3/S3 case and its materialized control passed a
   second local RustFS run. Both selected receipts carried extent image
   commitments in the new term for the extent case. The target preserved the
   full 128 KiB image and protected receipt bytes, refused a fresh client,
   reused one released settlement slot and refused the next ordinary receipt.
   A separate managed materialized Quorum development run on RustFS used
   three independent voter processes. The driver seeded nine receipts,
   observed the full 128 KiB target and one committed child checkpoint from
   a follower, killed voter 2 in term 3 and confirmed voter 0 in term 4.
   Public reconciliation timed out after 60 seconds. The two survivor disks
   retained the exact terminal child with one checkpoint and the unfinished
   parent with two checkpoints. Both survivor logs retained the source claim
   at term 4 index 20 and the target terminal repack at index 21. The source
   settlement and confirmation placeholders were unused, and neither log
   recorded a source settlement proposal or a later term. The recovery path
   could report a stale cut during receipt settlement as a lost SQL pool.
   A stale cut now retains the admitted producer for fresh reconciliation.
   A closed SQL pool or storage engine triggers node-wide failure. The
   first run used native fixture `ac2928a0a` and verifier `3f84e4f3`.
   The independent rerun at `aaf73768` reached a higher term after SIGKILL
   and returned the exact two-checkpoint parent and one-checkpoint child
   receipts through both surviving voters. It verified the unchanged
   128 KiB target and replayed an original prefill receipt. The next
   fresh-client probe received HTTP 504 with an ambiguous flag around
   the typed overload. The worker now reports an overload as definite when
   it can prove the RPC never entered. The dispatcher still retains any
   ambiguity from earlier attempts, including after a committed checkpoint.
   The next independent RustFS run at `4cb1e2966` passed with managed
   materialized Quorum and two occupied cells. It verified the exact parent
   and child receipts through both surviving endpoints, the unchanged 128 KiB
   image, definite refusals at the client and receipt ceilings, and reuse of
   exactly one released receipt slot. The killed voter exited with SIGKILL,
   and both survivors joined with exit zero. This cut used the same-group
   proof lane. The forwarded diagnostics enroll two cells per group and
   place Probe and CapacityTarget on different leaders. The third voter must
   locally expose the full target checkpoint before the selected source or
   target leader is killed. The other group's original leader must retain
   its term. The driver checks the original interruption receipts, capacity
   refusals and reused receipt slot, followed by the full final image on a
   target follower. These cuts prove forwarded child execution. The source
   proof can still use a follower with fresh quorum authority.
   Both split-leader runs at `3d2d92346` observed the full target on a third
   voter, killed the selected leader and recovered the original parent as
   `Interrupted` with three checkpoints. The source opened the reservation
   after a separate Prepare checkpoint. The fixture expected the two
   checkpoints of the combined Prepare and open path and stopped before the
   capacity and slot-reuse checks. It now samples reuse of the applied target
   history on the original source before the cut and requires the exact
   checkpoint count for that path. The same-group control passed again.
   The independent fixture is part of the runner as
   `--probe binding-capacity --platform development --entry sql-binding
   --scenario leader --namespace managed --only sql-binding-leader-mmq2`.
   For separate source and target cuts, replace the probe selector with
   `binding-capacity-forwarded-source` and `binding-capacity-forwarded-target`
   in separate runs. Supply the same revision's CLI, primitive coverage voter
   and `native_cell_groups_primitives` binaries and an isolated RustFS.
   Both corrected cuts at `5fe54ea8b` passed on three independent local
   voters with RustFS in 31.8 seconds (source kill) and 30.5 seconds (target
   kill). In each run the killed voter exited with SIGKILL and the two survivors
   joined cleanly. The original parent and child receipts, 128 KiB image,
   client and receipt refusals, and reuse of one freed receipt slot all passed.
   Independent S3, receipt-byte and WAL capture limits remain open.
   A separate direct SDK test now exercises the WAL capture limit. It
   rewrites already allocated SQLite pages against a 32-page fixture
   limit, with a small command result and unchanged image size. A bundled
   SQLite control measured 44 dirty pages for that rewrite. Capture
   refused the final mutation before proposal. The original checkpoint
   and stored bytes remained identical, and a same-ID retry observed
   definitive `Interrupted` with one checkpoint. Hosted materialized and
   extent Quorum cases passed with the development store. The routed
   materialized Quorum case passed on the same type of store. It reached
   the original child's capture attempt and resolved both original
   identities as `Interrupted`. The target advanced exactly three versions
   for reservation, the first child checkpoint and retirement. The oversized
   final turn made no commit, and the target retained its original seeded
   data and first checkpoint.
   The managed SQL leader case passed at materialized Quorum and extent
   S3 on independent local voters and owned RustFS. A read from a separate
   voter observed the child's one committed update before the runner killed
   the owner.
   A higher-term successor returned definitive `Interrupted` for the
   original parent, with two checkpoints and no duplicate child commit.
   The fixture resolves the SQL history before the parent starts, so
   prepare and reservation-open commit together before the arm. The
   driver and verifier require that exact count. The full development
   case also passed minority refusal, voter catch-up, standby replacement
   and retained restart through SDK, native and Axum in both profiles.
   Independent capacity limits and Docker qualification remain due.
2. Extend the 48 Docker SQL `retry` cells to cover public SQL and KV recovery.
   Main can begin, seed and abort unmanaged replacement. The follow-up adds
   SDK promotion and finish and a fixture that checks the stable roster and
   bookmark readback after the promoted voter restarts on its original disk.
   The native fixture reached public preflight and panicked while the route
   check read the caller's ambient clock. The SDK now runs that directory
   lookup under the receiving node's execution domain and original deadline.
   The pinned native fixture then reached joint consensus with exactly the
   expected members in a different order. The fixture compares exact
   sorted rosters and passed promotion, finish, replay and retained restart
   with the same disk, engine identity and bookmark. Independent Linux
   voters and RustFS still need this replacement run.
   The independent Docker/RustFS run at `18d379fe3` reached standby
   replacement in the materialized Quorum and extent S3 cases. Retained KV
   access then failed on a get and a delete, respectively. The next physical
   retry can trace canonical SQL and KV SDK dispatch, callback entry and
   return, and the final proof or typed refusal without logging request
   bodies. The extent S3 clock case reached the rewind, then the voters
   fenced on expired node leases. This revision predates the clock-step lease fix (#301). All 15
   focused lease readback tests pass on the current revision. The older
   physical evidence is in `cellar-cg17-kv-rearm-lab-V5Vann/report`.
   In the independent Docker run at `a5c5ad62a`, extent S3 required a
   5,564 ms rewind against the fixture's 5,500 ms bound. Materialized
   Quorum reached rewind, then the native read missed the remaining
   positive window. The extent S3 Queue clock case passed and the report
   cited its three cells. The KV fixture now makes one coordinated voter
   clock step within 5,500 ms. It keeps separate before/after samples and
   checks each concurrent public read against its own original expiry. The
   original receipt replay and request deadlines still apply. Retained
   timing shows serial peer confirmations consumed 2,051 ms. The coordinated
   rerun at `3fbadecee` passed managed materialized Quorum with one occupied
   cell per group on Docker and RustFS. The pinned verifier independently
   checked SDK, native and Axum, with 35 records and 16 events per
   path. The extent S3 run completed the first coordinated rewind and
   absent readbacks. A native readback of a rearmed key then returned an
   ambiguous deadline refusal before the second clock step. The next
   extent S3 run adds ingress and read phase traces under the same deadlines.
   A separate Linux run on `33531a087` missed the native absent read on
   extent S3 and completed a materialized Quorum read after the original
   expiry. The corrected fixture's source is still queued.
   Bookmarks, sessions, TTL and large values still need physical coverage.
   A retained real RustFS EventStream activation trace reached native work
   and captured the exact active catalog at index 5 before the caller
   deadline. Upload, independent
   verification and publication followed the deadline. The immutable catalog
   images distinguish this S3 readiness wait from the earlier Quorum
   preparation-only failure. The native integration target now provides
   `trace_cold_event_stream_quorum_activation` and
   `trace_cold_event_stream_s3_activation` for separate node-0 traces under
   the original deadlines. The first uses the development store and the
   second uses owned RustFS. Both select materialized images. The offline
   replay verified the retained catalog images and rejected an early-upload
   control. Run each named diagnostic separately to capture its phase logs.
   On `004aacbdc`, the Quorum fixture first failed host assembly because
   three 4 MiB directory caches left too little of the 16 MiB namespace
   bank for binding recovery. Three 3 MiB directory caches fit that same
   bank. The corrected fixture passed cold node-0 activation in 467 ms of
   the original three seconds. The corrected S3 fixture with locally owned
   RustFS and the same pinned host passed in 1,049 ms. Independent voter
   recovery and the full EventStream workload remain due.
3. Use the Docker bridge and independent voter kill driver from #306 to
   exercise leased port owner loss and invocation relay revocation across a
   term change. The driver now stages only the voter executable for these
   probes. The voter and controller images share one Rust build and retain
   their independent image identities, committed source manifests and
   executable checksums. The first pinned Linux port build at `86fc7ebed`
   failed at `cellar-container` with Rust `E0275` before any voter could
   start. The unmanaged repair now holds a transport guard interface.
   The original routing mutex still covers standby validation, the deadline
   check and the append. On macOS, the failing downstream Axum mount and
   `cellar-container` passed at their existing recursion limits. The Linux
   rebuild for `3fbadecee` ran out of time waiting for the shared lab
   before it could start Docker. The replacement built both Linux port
   images at `cf0e63611`, including the previously failing
   `cellar-container` build. An argument error in the shell launcher
   stopped it before voter startup. The corrected launcher reused the
   same immutable images for the 28 diagnostics.
   Independent unmanaged materialized fetch passed at Quorum and S3.
   Docker killed each term-2 leader with exit 137. The term-4 Quorum and
   term-3 S3 successors fetched through their original generation and
   listener. Both providers observed exactly two hits and public
   Destroy removed their resources. Extent-backed Quorum also passed.
   Extent-backed S3 reached the successor fetch with the original
   generation and listener. Its subsequent Destroy expired under the
   five-second deadline before either provider journal recorded a Delete.
   The controller and Docker journals both retained a completed running
   inspection for that invocation. Their ownership marks stayed on the
   confirmed running binding at revision 2. Both surviving voter disks
   retained the original Destroy receipt with two committed checkpoints
   and the binding at revision 3 with deletion pending. The final receipt
   was interrupted. This was verified by reconstructing the exact
   `Probe:p0` images from their extent manifests, checking their Merkle
   roots and extent digests, and reading SQLite in immutable mode.
   The successor sealed the second checkpoint's verifier image about
   1,041 ms before expiry. That file timestamp establishes when the
   verifier had reconstructed the image. It leaves the time of the
   selected S3 proof and provider activation unresolved. The retained
   archive heads at indexes 14 and 15 reference the exact image with
   the terminal interruption at cell mutation index 14. The extent-S3
   rerun captures the archive controller and SQL publication phases
   under the same deadline.
   Both retained heads had zero provider maintenance tasks. The original
   port fixture registers the container adapter alone. The opt-in
   `primitive_port_probe.py --destroy-recovery` fixture registers fenced
   supervision. It holds maintenance on the initial owner, proves the exact
   pending intent at the selected minimum, and checks the original Engine
   resource is still live before killing that owner. It requires a
   higher-term quorum and matching Docker events that order the original
   resource deletion after the voter death. After proving the pending intent,
   the probe uses only peer and process controls and read-only observations.
   The ordinary Destroy case keeps its original deadline and success
   assertion. The supervised case still needs a physical run.
   Eleven baseline leased WebSocket, generation, close and provider-restart
   runs returned the public upgrade receipt after the provider handshake.
   The separate framework Open callback then expired with an ambiguous
   result. The materialized generation logs show the original Open ingress
   identity repeatedly received `Execution(Uncertain)` at both minima.
   On that error path, the relay attempts a 1012 close before returning
   without starting the frame pump.
   The selected archive heads on all three voters in 11 affected runs
   retain the exact original Open as terminal `Interrupted` with one
   checkpoint at its selected minimum. The original lease row remains,
   and application state records no Open, frame or Close callback. The
   immutable inspection checked each selected manifest page and file
   digest or extent root before reading the framework receipt and
   application state. Deriving the first provider operation from the
   original command and binding identified its exact `container.running`
   Inspect in each checksum-verified controller journal. Its deadline
   matched the receipt's original due time. The controller marked every
   Inspect submitted and unresolved. The last controller journal writes
   were 14,448 to 14,933 ms before those deadlines. The Docker backend
   recorded none of those operation identities. The initial invocation-scoped
   TCP and WebSocket exchange passed at both minima. The held invocation
   finished before the transfer witness. The driver now
   retains the early HTTP status and typed failure. At both minima,
   outbound Start returned HTTP 504 before the interception checks.
   Checksum-verified retained journals matched each original operation.
   The controller recorded the outbound Create and the held
   invocation's provider Inspect as submitted. The Docker backend
   recorded neither operation. More than 14.6 seconds remained on each
   Create and more than 29.7 seconds on each held Inspect even after
   the public response and at the controller's SIGTERM. Both exceeded
   the fixture's 10-second Docker cap. Open uses the 15-second node
   callback policy for the equivalent provider inspection.
   The fixture now takes the Docker cap from the controller's existing
   30-second limit. The public operation deadlines and wire transport
   timeout still apply. The corrected controller linked against the
   pinned dependencies. Its Linux campaign is queued on the same lab.
   The driver supports both image forms and durability minima, verifies the profile
   with every voter and requires matching SDK receipts.
   The hosted port fixture now drops an actual completed WebSocket upgrade
   reply. It compares the exact recovered receipt and requires one provider
   handshake, no published application socket and no pending operation after
   a higher-term claim. The fixture passed a Rust metadata check. The
   independent generation probe now checks that replacing start and destroy
   each remove the old Engine resource, listener and relay and commit exactly
   one abnormal close. Its focused runner checks passed. Both new cases still
   need real Engine runs from their source revision.
   The provider-restart probe reopens the original controller journals and
   listener with the same mTLS permissions. It requires the original
   listener and relay processes to stop and an exact 1006 close callback
   through the unchanged voter cohort. The probe verifies public Destroy
   against the reopened provider and the exact two controller lifetimes in
   the Docker journal. The Rust metadata and focused driver checks passed.
   A compiled controller also reopened against a loopback Engine fixture.
   It accepted the original voter certificate with the original server pin,
   preserved its private manifests, and refused a changed Engine identity
   before binding. The real Engine run remains due.
   The shared `Port::upgrade_websocket_with_tags` SDK method validates tags
   before provider submission and stores them with the leased session. The
   independent leased driver checks the original tag and attachment across
   leadership and has the container verify an automatic reply before it
   echoes the next application frame. A separate clean-close driver checks
   exact peer- and cell-initiated 1000 close callbacks and their Engine-side
   frame witnesses. The pinned Cellar, downstream adapters, native voter and
   hosted port target passed Rust metadata checks. Five bounded wire controls
   passed against the fixture script. Both updated drivers need a real
   Engine run.
   A separate RustFS port case holds archive PUTs from an inbound WebSocket
   callback in both S3 image modes. It checks a public committed read while
   the gate is closed, observes no write for the original provider session,
   and resumes the same socket to receive the peer's exact confirmation.
   The hosted Docker target passed metadata checks and the peer script
   accepted the requested frame and refused changed bytes. Runtime evidence
   against Linux Docker and RustFS remains due.
   The outbound probe has dedicated image targets for the Linux egress helper
   and curl scaffold. The probe configures the remote controller and checks
   HTTP and HTTPS through the public SDK before and
   after killing the installing voter. It requires rejection of the old
   rules, a fresh CA and the same running Engine application. The physical
   run remains due. The volume design specifies how old-host fencing, physical
   mount identity and archive-cut selection survive retries and controller
   loss. Capture and restore implementation and fault evidence remain due.
   The V8 and CPython storage probes are in the runner. A focused CPython
   lifecycle fixture checks same-cell writes after the guest parks and context
   revocation on cancellation. The portable CPython package now passed the
   same fixture through normal guest fetch and storage, with the retired
   context returning `ContextExpired/not_committed`. A separate Docker probe
   checks the authenticated owner before the fault and requires the same
   history at a higher term, both committed writes and the peer group's
   original readback. Its physical run remains due. The hosted V8 fixture
   passed the same-cell writer check and retired the parked context after a
   higher-term election.
   The packaged runtime driver stages and verifies Node, V8 and CPython.
   All three passed the parked-callback owner-loss cut with independent
   local processes and owned RustFS. Each run killed the exact owner while
   its response was pending, then verified both writes and the untouched
   peer group through a higher-term successor. Both survivors shut down
   cleanly. In the CPython 3.14.6 run, the same storage history moved from
   member 1 in term 2 at apply index 7 to member 3 in term 3 at index 11.
   The local runs used unmanaged materialized Quorum. Docker journal and
   cgroup evidence remain due.
   The hosted V8 and Node shared-group overload tests passed at materialized
   Quorum with host `004aacbdc` and the development store. Three voters
   shared one process. Both runtimes preserved the typed nested refusal
   through follower ingress, returned HTTP 503 with `x-cellar-overload` at
   full application admission and shut down with no live invocations or
   retained bridge bytes. The fixture uses the adapter library's Rust
   recursion limit for the Axum service bound. A separate parked-callback
   run on that host reached the stale-context refusal, then
   returned HTTP 500 on its final public state read. The identical binary
   passed that read on eight further runs, four with a focused bridge trace.
   The same hosted RF3 lifecycle test now
   runs on Node 24.13.1 and passed with the original deadlines, authority
   checks and final committed state.
   Report assembly verifies feature-specific
   executable and package digests, with Node, V8 and CPython storage package
   checks. The hosted Node test used two independent Raft groups and passed
   after dropping a committed response, verifying the target state through
   another voter, moving leadership and replaying the original receipt.
   The Node, V8 and CPython storage probes now provision two groups. The
   hosted CPython 3.14 run passed the lost-reply, cross-voter readback,
   leader transfer and original-result checks. It exercised the declared
   initial snapshots, batch reads, default reads, marker writes and deletion
   through the packaged facade. The compiled retry driver supports four
   unmanaged Quorum profiles each for Node, V8 and CPython. Node and V8
   exercise the same scheduled JavaScript cells. The driver checks authenticated
   membership and root occupancy on all three voters, and records all four
   JavaScript or nine CPython storage symbols. Eight V8 and CPython verifier
   runs passed against local fixture endpoints. Node's profile selection and
   joined shutdown evidence checks pass in the runner tests. The hosted
   CPython extent Quorum test passed with two occupied cells per group and
   a real leadership transfer. The private guest archive observer now holds the
   exact cut selected by the local quorum proof and restores it in separate
   storage before reading the named cell. Hosted CPython with real RustFS
   passed a materialized S3 lost-reply run. It recovered the original and
   later cuts from different voters, refused mismatched stage requests,
   and replayed the original result through public ingress. The extent S3
   counterpart returned HTTP 500 in the peer-cell setup before the first
   archive observation, then recovered both cuts on one repeat with the
   identical binary. A traced recurrence returned the explicit S3 checkpoint
   before the terminal receipt reached its separate S3 proof. The terminal
   foreground archive job captured the cut with about 210 ms left of the
   original five seconds. Public ingress returned the typed unknown outcome.
   The compiled retry driver supports unmanaged Quorum and S3 with either
   image form and one or two cells per group for CPython, Node and V8. It
   binds the original and later S3 observations to distinct voters and the
   matching public results. In JavaScript, each cut needs both `apply` and
   `sync` results. The one-cell materialized S3 Node and V8 plans passed
   the report verifier against local fixture voters, with the driver's relay
   dropping the successful reply. The planner and verifier checks cover
   all four unmanaged S3 profiles. The same runner now selects all sixteen
   shared storage retry profiles for Node, V8 and CPython across managed
   and unmanaged groups, both image forms, both minima and both occupancies.
   The managed runner measures the three guest voters and provisions both
   groups through the Fleet CLI. At S3 it opens the fleet-bound namespace
   and checks the restored cuts against fresh quorum membership. The voter
   targets passed metadata checks. The compiled driver and report verifier
   passed loopback reply-loss checks for the twelve managed Quorum and
   twenty-four managed and unmanaged S3 runtime and profile combinations.
   Actual Docker/RustFS guest runs, the remaining language fault drivers and
   forwarded Queue at extent/S3 remain due. The original hosted Node
   extent/S3 diagnostic at `bf85192ce`
   stopped in SQL setup. With the unrelated setup, cron and fetch checks
   isolated, the diagnostic started the `queue.send` source checkpoint with
   65 ms left in the same five-second ingress budget. The request expired
   before proving Queue submission. The materialized Quorum
   control reached the forwarded SQL callback and broker settlement, then
   failed its public state readback. An archive timing run showed a
   background publication racing the foreground proof for the same target
   reservation cut. S3 reservation dispatch now takes the existing
   foreground scheduling guard for the original attempt lifetime. A
   separate Node extent/S3 isolation probe used the development object store
   and a host artifact whose reservation path lacks that guard. Its public
   Queue send returned in 4.071 seconds. The forwarded guest SQL callback
   ran, and the broker's terminal receipt reached S3. The public delivery
   count still timed out. The shared bindings test target now uses the
   recursion limit required by the Axum service bound. The pinned `004aacbdc`
   host took the reservation guard. The compound write still exhausted its
   deadline after proving the KV reservation and before Queue submission.
   The isolated Node extent/S3 run on that host returned the public send
   in 3.699 seconds, acknowledged one delivery attempt, drained both queues
   and observed the same single SQL delivery on two public reads. It used
   the development store. Both named Node and V8 isolation tests passed on
   that host and store. The V8 public enqueue returned in 1,574 ms, drained
   the broker and DLQ, and confirmed one delivery on both public reads.
   The named CPython test passed the same checks with a 1,321 ms enqueue.
   The isolated extent/S3 checks now also pass with owned local RustFS on
   host `004aacbdc`. The `javascript-queue-s3` suite selects the Node and
   V8 cases, and `python-queue-s3` selects CPython. Each used ordinary guest
   enqueue, a forwarded callback, a separate SQL group and two public SQL
   reads around the broker drain observation. Each saw one delivered row
   and an empty DLQ within the original deadlines. Node finished in
   24.95 seconds, CPython in 18.03 seconds and V8 in 15.61 seconds.
   The three voters in each case started in one process. Independent
   voter process runs remain due. The full hosted Node binding fixture on
   that host and RustFS passed both materialized and extent-backed Quorum
   configurations. Both S3 configurations returned HTTP 500 on the first
   combined SQL, KV and Queue write. Neither reached the leader transfer.
   A materialized S3 trace reproduced the first round with the original
   five-second ingress deadline. SQL returned its child result at 1,547 ms
   and KV at 3,239 ms. The Queue child submitted at 4,763 ms after its
   source arm was proved. The fetch deadline expired at 5,000 ms before
   its receipt was returned. The Queue-group archive upload completed
   after that cutoff. This trace reached target submission, later than
   the earlier failure before Queue entry. A second baseline run also
   failed the first combined write after Queue submission.
   A local experiment on the same host source uploaded a full foreground
   cut in its own generation without reading the predecessor graph.
   Independent verification of each newly published cut remained enabled.
   Queue returned its receipt in 4,407 ms and 4,809 ms on two runs. The
   first public write finished at 4,942 ms. Its separate state read then
   timed out after submitting the final KV get. The second run expired
   before the parent fetch returned. Both runs used owned RustFS with the
   original five-second deadline. The byte-bounded variant was tested on
   host source `279f9eaae`. One run expired during the first combined
   write. The repeat returned HTTP 500 during initial SQL setup after
   the child returned. Both used owned RustFS. These runs used different host
   source from the first experiment. The variant stays outside the
   branch, and the full compound binding scenario remains open.
   Archive allocation planning now chooses the intent from one registry
   observation. It retains the acquire preflight and binds the intended
   predecessor and revision before the existing conditional write.
   The counted object-store check measured one read each of identity and
   registry state. It also proved that a follower's bootstrap intent
   expired after a competing publication and that the selected cut
   remained acquirable. A parentless upload now validates its pending
   ticket with one read of each control object. An upload that inherits a
   parent still rechecks the ticket after reading the parent graph.
   The Node materialized S3 repro on the allocation-planning change
   still returned HTTP 500 at the original five-second deadline. The
   trace proved the Queue source checkpoint at 4,463 ms and never
   observed Queue submission before the cutoff.
   New archive publications now decode the exact root bytes fetched
   after the conditional create. The verified tail and recovered state
   still bind the root before the publishing CAS. A focused in-memory
   object-store control used the production readback code and measured
   one GET after a normal create, a concurrent create, or a lost PUT
   reply. Missing and altered bytes refused. Cellar metadata passed.
   The full archive publication test and compound Node S3 rerun remain
   due.
   The Node fixture now has separate
   `rustfs_node_first_compound_round_materialized_s3_trace` and
   `rustfs_node_first_compound_round_materialized_s3_warmed_trace`
   selectors. In the warmed control, the public guest paths enroll KV
   and settle one separate Queue message before issuing the same compound
   write under its five-second deadline. The two runs compare the effect
   of warming these bindings. Both selectors linked and listed on the
   pinned host `cf0e63611`. The paired runtime measurement waits for the
   active Linux campaign.
   A hosted CPython 3.14.6 fixture used generated RPC from a guest caller
   cell to a guest provider in a separate RF3 group. After the target advanced
   to a higher term and accepted a later write, replay returned the original
   64-bit result, changed input returned the typed conflict and a separate
   read confirmed the current value. It passed on materialized Quorum with
   the development store and separately with owned local RustFS. The
   `python-dependent-typed-rpc` suite selects the RustFS case.
   V8 through native ingress and Node through Axum passed the same
   two-history, original-receipt and typed-conflict checks against owned
   local RustFS at materialized Quorum. The
   `javascript-dependent-typed-rpc` suite selects both cases. Node/Axum
   also passed the hosted dependent RPC check at extent-backed S3 in
   14.782 seconds with the development store. In isolated host-native
   RustFS, a dependent increment returned `Ambiguous/unknown`. The
   traced rerun returned `DeadlineExceeded/unknown` on the initial
   provider read before dependent dispatch. Group archive cuts exceeded
   the five-second public request deadline. The instrumented repeat
   passed in 34.506 seconds with the same limits, including the higher-term
   write, exact original receipt replay and changed-input conflict.
   Repeatability under the public deadline remains open.
   The `python-named-service-cancellation` suite exercises a native cell
   calling an ordinary packaged CPython provider through named
   `Context::service` and `Fetcher::fetch_with_signal` on Axum ingress.
   An independent read observed the committed source checkpoint while the
   provider waited. The caller received the original abort reason, the guest
   observed one cancellation and joined its callback, and a fresh call
   returned the expected bytes. The hosted materialized Quorum case passed
   with the development store and independently with local RustFS.
   The `javascript-named-service-cancellation` suite uses the same native
   caller and checks exact V8 and Node guest cleanup while a real loopback
   HTTP response is held. Each guest observed one typed
   `ContextExpired/unknown` from the held SDK operation and ran its cleanup.
   The origin connection closed before a fresh request succeeded. Native
   V8, Node through Axum and the Python regression all passed against
   local RustFS at materialized Quorum.
   The hosted `python-guest-deadline` check passed on owned RustFS at
   materialized Quorum with host `004aacbdc`. A packaged CPython callback
   parked after its checkpoint and a neighbor published the second marker.
   The original HTTP call returned at the five-second ingress deadline.
   The callback joined, bridge admission drained, the retired context
   refused a write with `ContextExpired/not_committed`, and a fresh
   same-cell write and read succeeded under the same leader and term.
   The `javascript-guest-deadline` suite passed the same hosted case
   for bundled V8 and packaged Node on owned RustFS. Both returned the
   sanitized HTTP 500 at the original ingress deadline, rejected the
   retired Storage handle with `ContextMismatch/not_committed`, retained
   both markers and accepted a fresh write in the same term. Both runtimes
   joined with no live bridge permits or retained bytes.
   The same fixtures now measure park and resume counters around one
   successful packaged guest invocation. It checkpoints a marker, waits for
   an explicit guest release and commits a final mutation after reacquiring
   the writer. An independent same-cell read checks the first marker while
   the callback is parked. That read and the stateless release take no
   checkpoints of their own. Pinned metadata and the JavaScript package
   build passed. Live counter measurements remain due.
   The packaged guest owner-loss driver accepts both namespace modes,
   image forms, minima and occupancies. It checks two exact occupied RF3
   groups before the kill and again on the survivors. At occupancy two,
   it writes both additional cells through ordinary ingress and verifies
   their original results after the failure. Driver controls passed
   across all 16 profile combinations, including refusal of a mismatched
   minimum or moved group. The physical profiles and exact S3 archive-cut
   evidence for lifecycle acceptance remain due.
   The hosted `python-axum-websockets` suite passed on owned RustFS with
   host `004aacbdc` at materialized Quorum. The ordinary Axum `CellarService`
   preserved the surviving Python Room sessions, their ordered frames and
   replicated metadata across leader movement. The stopped owner produced
   1006 for its session, and reconnect and typed polled refusal passed.
   The `javascript-axum-websockets` suite also passed the same hosted
   materialized Quorum scenario on owned RustFS with V8 and Node on host
   `004aacbdc`. Both retained the original sessions and attachments through
   leader movement, verified the 1006 close from the stopped owner and
   reconnected. The three voters in each run started in one host process.
   The remaining Axum profiles and independent process faults still need
   evidence.
   The hosted `python-filesystem-leader` check passed both the development
   store and owned RustFS at materialized Quorum on host `004aacbdc`.
   Through Axum, a CPython cell committed a checked file and Storage
   batch, renamed the open file, and preserved its inode. After the
   group leader stopped, both surviving ingresses returned the original
   8,195 bytes, file and directory stat fields, cell history and business
   marker. Writing through the retired descriptor returned
   `ContextExpired/not_committed` with zero completed bytes.
   The `javascript-filesystem-leader` suite passed the same Axum
   readback on owned RustFS for V8 and Node. Both retained the inode
   and exact bytes after member 2 stopped in term 2 and member 1
   became leader in term 3. JavaScript's retired descriptor returned
   `ContextMismatch/not_committed` with zero completed bytes. All three
   runtimes passed with the shared filesystem test oracle at hosted
   materialized Quorum.
   The hosted `python-cron-leader` suite passed on owned RustFS at
   materialized Quorum with host `004aacbdc`. It stopped the voter owning
   the armed cron occurrence. A successor held the same cron cell and
   occurrence in a higher term before the scheduled minute. The forwarded
   CPython callback committed one keyed effect in a separate SQL group.
   The history recorded attempt 1 as `failed_no_retry` and armed the next
   minute. No application request triggered recovery. The three voters
   started in one host process.
   The hosted `python-alarm-leader` suite passed on owned RustFS and
   the development store at materialized Quorum on host `004aacbdc`.
   Two distinct CPython cells set alarms for the same time and deleted one.
   After the group leader stopped, a successor took over before the due
   time and ran the original remaining alarm without application ingress.
   The independent observer saw its first checkpoint, and a public read
   verified the completion marker in the original cell history. No callback
   fired for the deleted alarm. Both runs stayed within the 20-second
   observation window and joined shutdown.
   The packaged SQL diagnostic now selects Node, V8 or CPython for
   unmanaged materialized Quorum. An ordinary guest cell calls
   `Context.sql("DB").query` against a separate reserved SQL group.
   A real dropped success response is followed by independent readback,
   a later write, replay of the original application key and rejection of
   changed input. Node, V8 and inventory-bound CPython 3.14.6 each passed
   with three independent local voters and owned RustFS. All three CPython
   voters joined shutdown. The CPython run used the standard runner startup
   allowance after a shorter local diagnostic allowance expired on the third
   voter. The SQL probe finished in 4.88 seconds on host `004aacbdc`.
   The updated diagnostic keeps table setup and state reads in the
   stateless worker so the named guest starts its first SQL binding lane
   on the dropped-reply write. The authenticated observer verifies the
   fresh source and enrolled target before that write. It then reads the
   exact original child receipt at Quorum before and after a later write,
   compares the returned row and receipt digest, and requires
   `CommandConflict` for changed command bytes under that child identity.
   The updated witness passed for packaged Node 24.13.1, bundled V8 and
   CPython 3.14 on three hosted voters at materialized Quorum with the
   development store and host `004aacbdc`. The relay dropped the completed
   public HTTP response in each run. The selected receipt retained its
   original result after a later write and refused the changed-input
   read.
   A separate hosted Node 24.13.1 probe built from `21d729087` with an
   isolated test overlay exercised loss at the framework child boundary.
   Three hosted voters used materialized Quorum and the development store.
   The guest and SQL groups had different leaders. The target matched the
   original `__sqlQuery` child by command, input digest, source node, target
   replica and cell history. After proving its committed terminal receipt,
   it closed the authenticated connection before sending reply bytes. The
   original public request returned the committed result. The source's
   positive receipt lookup matched the dropped reply's result hash before
   the independent observer ran. That observer confirmed one row, an
   unchanged receipt after a later write and `CommandConflict` for changed
   input under the original child ID. The exact selector passed in 7.30
   seconds. A mismatched digest produced no matching command reply or
   receipt observation and the original SQL request succeeded in 8.59
   seconds. The independent RustFS fixture still needs the child reply
   fault for Node, V8 and CPython.
   The Docker SQL diagnostic now waits on its authenticated group observer
   so startup cannot enroll the named guest source before the driver proves
   it absent. Runner controls cover all three guest runtimes.
   The independent driver is available as `--probe guest-sql-child-reply`
   with `--runtime Node`, `V8` or `CPython`. Build the corresponding
   `primitive-node`, `primitive-v8` or `primitive-python` image from the
   same committed revision with `QUALIFICATION_SQL_REPLY_LOSS=1` and pass
   its immutable ID to the runner. Select `javascript-sql-binding-retry-umq1`
   for Node or V8 and `python-sql-binding-retry-umq1` for CPython. The
   authenticated fixture arms both processes on a matching plan, sends
   one public request and compares the target's discarded result with the
   source's recovered receipt before a third voter reads the exact child.
   This driver records diagnostic results. Independent RustFS runs remain
   due before adding this fault to the acceptance matrix.
   The named-cell package now exercises buffered `fetch` and finite
   `fetchStream` against a separate guest group. Hosted Node reproduced
   `UnsupportedCapability` at the guest's `response.start` before the
   native receipt path could drain its body. The guest bridge now admits
   start, write and finish while the native result bound and original
   deadline govern the producer. Hosted materialized Quorum runs on Node,
   bundled V8 and CPython dropped the successful streamed public reply
   and transferred target leadership. Both original results survived.
   The receipt observer in the hosted Node cluster matched the first lane's
   sequences one and two, verified unchanged hashes after the target
   moved and a later write committed, and proved changed input conflicted
   under both child IDs. The packaged Docker diagnostic plans all sixteen
   named retry shapes for each runtime. The [exact guest named Fetch driver](language-adapters.md#exact-guest-named-fetch-retry)
   instead drops the authenticated child replies on distinct group leaders.
   It binds the recovered buffer and stream to their original identities,
   observes their exact receipts from a third voter, and checks the final
   peer write count. Its two unmanaged materialized Quorum cells require
   independent RustFS runs.

The [packaged guest alarm probe](language-adapters.md#packaged-alarm-owner-loss)
now has hosted positives for Node, V8 and CPython. Run its independent
materialized Quorum diagnostic after the already queued child-reply and
binding-capacity cuts. Preserve the exact callback-before-ingress witness and
check the original and deleted alarms at the same deadline.

The separate hosted writer fixture at `07f5b814` passed on Node, V8
and CPython with owned RustFS. Each sampled one parked writer before
release and one resume after completion. The separate callback
expired under the configured five-second deadline while the group
kept its original leader term.

The independent Engine port campaign at `3f5f8906b` sealed 28 reports.
Fetch, leased generation and explicit close passed across both image
forms and durability minima. Leased owner-loss cleanup and provider
restart failed in all four configurations. Supervised Destroy retained
the original pending intent through SIGKILL and successor election in
both selected configurations without removing the original resource.
The first three invocation-relay and outbound cases failed. The
extent/S3 reports for those two cases were missing when the runner exited.
The invocation-relay observer only counted the WebSocket relay's
`nc` command line. The invocation TCP relay uses `nc -v` to report its
connection acknowledgement. The observer now verifies the exact command
line and start time for either process. A synthetic Engine process table
reproduced the missing TCP relay and passed with the corrected observer.
The outbound diagnostic now samples the confirmed Engine scaffold
after installing and exercising the original rules in the original term.
The former sample preceded the first confirmed provider claim. A
synthetic confirmation restart reproduced the old identity mismatch.
The live cut still requires the same PID and start time, old-rule
refusal and a fresh CA in the successor term.
In the Destroy run, the successor reached its first failed maintenance
attempt about 60 seconds after the held voter's refusal. The fixture now uses a
two-second inspection interval so the successor can retry during the original
90-second observation window. Framework logs identify the fenced stage and
typed controller failure. Failed port reports preserve whichever close or
relay observation completed and sample the verified Engine resource before
teardown. The provider restart path stopped and joined the original
scaffold, then started it again while reasserting the saved running claim.
Controller recovery now restores that fence with the scaffold stopped.
The scoped fake Engine regression passed stopped readback, fresh
activation, live term transfer and Delete after a second reopen.
The WebSocket fallback now counts the exchange time
inside each retry interval. With a 60-second initial delay and three
five-second exchanges, the third result formerly arrived at 95 seconds.
The corrected cadence gives an 85-second budget for those steps.
The materialized Quorum Engine rerun at `df736fd19` passed provider
restart and the invocation-scoped TCP and WebSocket relay diagnostic.
The restart observed a new Engine process, then a stopped scaffold and a
closed socket before Destroy. The invocation relay cut preserved the
provider listener process and generation across leadership transfer,
removed the old relays and completed fresh exchanges over both protocols.
Outbound interception also passed after SIGKILL. The successor observed the
same Engine PID, start time and generation, refused the old rules and
installed a fresh CA in the higher term before Destroy.
The leased WebSocket owner-loss cut still failed. It observed relay removal
at 89,978 ms and frames zero through three with no close before the
90-second deadline. The provider container remained running. The successor
proved one intermediate checkpoint about 57 seconds after the kill. The
callback outcome was absent from the captured log. The next run will log
native callback outcomes and record when it last read the socket state.
The supervised Destroy cut also missed its deadline. Its higher-term
successor retained the original Pending Delete and repeatedly reached the
provider operation with `ConflictingRequest`. The fence stopped the exact
Engine resource, but the controller rejected Delete before reservation.
Native callbacks admitted up to 300 seconds, while the controller allowed
30 seconds per operation. Both local and remote controller grants now cap
new operations at the earlier of the invocation deadline and the controller
limit. Reconciliation reads the original operation and its stored deadline.
A regression gives the public maintenance call 45 seconds while retaining
the controller's 30-second limit. It requires one Delete receipt for the
exact staged resource and bounds its deadline. The hosted local and
mutual-TLS controller regressions both passed at `c1088715a`, with each
running both image forms and minima on the development store.

The independent Engine runs at `c1088715a` passed supervised Destroy at
materialized Quorum and extent S3. The higher-term successor removed the
original Engine resource 7.073 seconds and 6.904 seconds after Docker recorded
the respective voter deaths. Both survivors joined cleanly in each run. The
extent S3 leased WebSocket run committed one 1006 callback at 57,170 ms and
observed the relay gone at 89,988 ms. Materialized Quorum committed the 1006
callback at 57,873 ms, but its final relay sample was still positive at
89,923 ms. The provider previously began its bounded join only when the lease
expired. The join now has a three-second allowance inside the original
90-second window. Physical reruns with the allowance remain due.

Pinned Rust metadata checks passed for Cellar and its downstream admin crate
after breaking the archive client type cycle and with both the resolved-target
checkpoint and compact receipt layout at `8a191b48b`. The native binding and
unmanaged replacement runtime evidence is recorded above.

CG-15 owns combined fault and load qualification. CG-16 owns the public
default switch after CG-17 qualification.

## Prior CG-17 handoff through main `ca24c2440`

Main includes the forwarded SQL refusal fix (#287), V8 and CPython storage
voter candidates (#288), target receipt and client reservation (#290), and
public KV revision and expiry coverage (#291). Formal acceptance remains
**0/32**. The reviewed inventory still schedules 592 JavaScript and 592 Python
Raft cells.

1. Finish exact invocation settlement. PRs
   [#292](https://github.com/crabbuild/cellar/pull/292) and
   [#296](https://github.com/crabbuild/cellar/pull/296) address the private
   source proof limit and first-checkpoint due index. The retained fixture's
   source proof was 1,295 bytes against a 1,024-byte public request limit. An
   isolated SQLite control exhausted the previous due index at the page
   limit. Twelve scoped receipt tests passed with the reserved index key.
   General expiry, physically large results and independent owner loss under
   combined count and byte pressure still need closure.
2. Make public SQL and KV the shared physical test fixture. Extend the 48
   Docker SQL `retry` cells into independent leader loss, minority refusal,
   catch-up, replacement and retained restart on RustFS. Cover bookmarks,
   sessions, TTL and large values through ordinary SDK, native and Axum entry
   points. Reproduce startup and read failures within the existing deadlines.
3. Exercise provider and guest ownership across process loss. The existing
   port and interception tests cover hosted RF3. The next physical cut
   separates voter, socket owner and provider controller. Review the proposed
   volume contract against restore and retention evidence.
   PR [#297](https://github.com/crabbuild/cellar/pull/297) adds a V8 storage
   diagnostic to the Docker runner. Its 120 runner and coverage tests passed.
   Docker execution, forwarded Queue and extent/S3 fault coverage, guest
   lifecycle and the full 1,184-cell language schedule remain due.

Use the same physical controls for the remaining public primitives. Preserve
each family's independent result, effect, byte or expiry oracle. CG-15 owns
combined fault and load qualification. CG-16 owns the public default switch.

## Reserved dependent-call dispatch checkpoint

The [follow-up to #281](https://github.com/crabbuild/cellar/pull/290) on
main `fe32495d9` connects the
[reservation protocol](unfinished-invocations.md#increments) to ordinary
dependent commands. The source proves prepare, reservation-open and arm
checkpoints. The target obtains a fresh proof of that arm and uses the reserved
receipt and client rows in the business transaction. Separate authenticated
operations clean up an aborted reservation or retire an armed child.

Isolated SQLite runs passed 11 source state-machine tests and 10 target
receipt tests. The target tests cover full receipt and client counts,
an SQLite page limit, rollback, duplicate results and in-place retirement.
Two isolated wire checks passed for arm-bearing command frames and exact
retirement observations.
The 64 primitive coverage verifier tests passed with the SQL owner-loss
oracle updated to expect all three source checkpoints.

The follow-up also reserves the unfinished owner's logical slot on the
tentative row. An isolated SQLite control reproduced the new maintenance
receipt exhausting the page limit and confirmed that exact armed retirement
can interrupt the original due child in place at that limit. The added
retained-restart RF3 case fills the target's receipt and client budgets and
asserts the original parent outcome and child business state.

Native integration and the independent process-kill cut at full target
capacity remain due. First-checkpoint due-index growth, large result pages
and general invocation expiry still need physical byte-cap coverage.
Formal CG-17 acceptance remains **0/32**.

The retained-restart fixture twice stopped before the reservation committed.
Each retained voter image reproduced a 1,295-byte source proof. The
dispatcher checked that private request against the fixture's 1,024-byte
application limit before checking the 2,048-byte proof limit. The same
failure prevented callback entry in the uncapped receipt fixture. The
dispatcher now selects the private limit for authenticated prepare reads.
The native rerun still uses the original checkpoint deadline.

## Current CG-17 handoff through main `f10a22fbf940`

Written on 2026-12-02 for the next session. Next focus: finish CG-17, then
CG-13, CG-15 and CG-16.

Main includes the family changes in #275 and #276, private binding
reservations in #278, qualification fixture repairs in #280, and the source
dispatch checkpoint in #281. The [full family priorities](#full-family-priorities)
and [remaining work](remaining-work.md#priorities-after-276) cover the next
implementation and qualification cuts. Each scoped record retains its
original source.

- The invocation-port campaign stopped its lab VM and released its lock. The
  VM's disk and Docker build cache were kept.
- Main CI for `4ce2ba59d` was queued or pending at this checkpoint. #271 also
  merged while its pull-request checks were pending.
- CG-17 accepts **0/32** formal cases. The runs below are implementation
  evidence, not acceptance.

Merged since the [2026-12-01 audit](remaining-work.md#audit-on-main-4135487d6--2026-12-01)
(#252):

- WebSocket increment 4 (#255).
- Auxiliary increments:
  - increment 2, with its RustFS record (#256, #258);
  - increment 3, Worker Loader (#263);
  - increment 4, TCP sockets (#270).
- Container:
  - interactive exec (#253);
  - ports (#264);
  - the port-session design (#266);
  - the generation and term fence split, leased relay sessions, and the shared
    `Port::upgrade_websocket` path (#273);
  - the proposed [provider-volume recovery design](provider-volume-recovery.md)
    (#273).
- Language adapters:
  - the design (#254);
  - JavaScript WebSockets (#265);
  - Python cells (#269).
- Runner:
  - increment 2 (#259, #262);
  - increment 3, the Docker platform, with `minimum_durability` on
    `RaftFleetNamespace` (#271).
- The unfinished-invocation design (#267), its decisions (#268), and retrying
  dependent calls with their original identity (#273).
- Joined managed-stop ownership and gate diagnostics (#274).
- CI and test budget fixes (#260, #261).

### Read first

These sources are canonical. This handoff does not repeat them.

- [`AGENTS.md`](../../../../AGENTS.md) for build, test and evidence rules, and
  [shared local builds](../../../19-testing-qualification.md#shared-local-builds).
- [Remaining work](remaining-work.md), including the
  [CG-17 closure priorities](remaining-work.md#cg-17-closure-priorities).
- [Progress](progress.md) checkpoints, newest first, and the
  [32 acceptance oracles](primitive-acceptance-cases.md).
- The increment lists:
  - [WebSocket sessions](websocket-sessions.md#increments);
  - [container sessions](container-sessions.md#increments);
  - [container port sessions](container-port-sessions.md#increments);
  - [language adapters](language-adapters.md#increments);
  - [unfinished invocations](unfinished-invocations.md#increments);
  - the [primitive runner](primitive-runner.md#delivery).
- The [auxiliary APIs](auxiliary-apis.md) contract.
- Tools:
  - [`plan.py`](plan.py), with [`baseline.json`](baseline.json) and
    [`primitive-inventory.json`](primitive-inventory.json);
  - [`primitive_coverage.py`](../../../../tools/multi-raft/primitive_coverage.py);
  - the [multi-Raft tools README](../../../../tools/multi-raft/README.md), for
    `cell_groups.py` suites, the RustFS lab in `local.py` and the runner;
  - `tools/docs/check.py`.

### Current audit

The [remaining-work audit](remaining-work.md) reflects the adapter and runner
updates through main `f10a22fbf940`, which joined managed-stop work and added
gate diagnostics. A fast-forward-only pull confirmed this worktree already
includes that revision. Main supersedes the local
`codex/cg17-atomic-kv-expiry` worktree.

#273 delivered port-session increments 1–3, the first unfinished-invocation
increment and the provider-volume design proposal. #274 joined managed-stop
work in the host. The language lifecycle increment can exercise that path
with guest invocations in flight. The [remaining sequence](#remaining-work-in-the-users-order)
tracks the changes in this worktree and their open qualification.

Main `6b3c200b3` adds the bounded TLA+ models in [qualification](qualification.md#bounded-tla-model-checking).
The branch includes that revision. The Docker minority probe retains its
earlier pinned source `35ce038d9`.

### Evidence from the #273 branch

- Docker term fencing passed the native exec fixture in both image modes and
  both durability minima. The standalone physical test passed after correcting
  a reused fixture operation ID.
- The port fixture covers a receipted upgrade, raw bytes across term changes,
  and the public adapter's committed `Open` and first message. Its first rerun
  passed three of four configurations. A repeat passed both S3 configurations.
  The Quorum failures came from the fixture's `PublicState` command returning
  ambiguous `Unavailable` while observing the new session. The fixture now
  observes the same committed state through a linearizable query.
- These are native development checks. The formal CG-17 acceptance count
  remains 0/32. The original deadlines and P0 RustFS gate requirements remain
  in force.

### Docker reruns after #273 merged

On `4ce2ba59d` with the RustFS fixture wiring in this follow-up, the standalone
Docker backend test passed in 7.6 s. The exec-session test passed all four
configurations in 92.8 s, and the port-session test passed all four in 77.3 s.
Both RF3 tests used a host-native process with the in-memory object store and a
real Docker Engine. The fixture stopped a voter node in process. This run
keeps the formal CG-17 count at 0/32.

The `native-docker-sessions` campaign at `b34cc72e2` passed both real RustFS
tests and all eight configurations on `cellar-multi-raft-p`. The exec fixture
took 115.8 s and the port fixture took 124.0 s. The run record and original
logs are retained outside the repository under `cg17-sessions.7oMFab/evidence`.

### Invocation-scoped port follow-up

The current worktree adds `Port::connect` and `Port::connect_websocket` over
the claim-bound provider relay. It checks TCP connect acknowledgement, orders
provider writes under the invocation's source proof and closes the transport
with that invocation. The pinned Docker scaffold returned a response after
the client half-closed its TCP write side. All 66 `cellar-container` library
tests passed and the native Docker exec fixture passed all four configurations.
The first port-fixture run hit the invocation deadline in all four
configurations, after both TCP opening receipts settled. The fixture now
checks read EOF and explicitly closes the half-open socket. The native rerun
passed all four configurations in 83.8 s, including the polled WebSocket
exchange and refusal when a later invocation tried to reuse either handle.
Both native fixtures used the in-memory object store and a real Docker
Engine.

The `native-docker-sessions` campaign on `eb69666a4` passed both real RustFS
fixtures and all eight configurations. The exec case took 98.7 s and the port
case took 90.4 s. The run record, native logs and original RustFS output are
retained under `cg17-invocation-ports.kE4WzN` on the workspace volume. The
campaign used one host-native process for three voters. The full lease and
owner lifecycle, independent-voter failure and formal acceptance gates remain
open.

### Outbound interception checkpoint

The SDK now stages a deployed service route and canonical target in the
shared cell image under the binding's exact execution claim. The adapter can
reserve the original `Configure` receipt before provider entry. The SDK proves
the staged row and business writes together and rechecks the current term,
group and binding around installation. The leader-side callback accepts an
opaque capability issued to the trusted adapter. It checks the replicated rule
and proves the source at the namespace minimum before service I/O. The
controller bridge now admits a distinct receipt-free call after `Configure`,
under the exact claim. Its mailbox carries bounded HTTP requests and replies.
The helper can clear its targets after an acknowledged empty revision, keeping
the namespace available for successor rules. All 37 `cellar-egress` library
tests passed at the mailbox checkpoint and all 38 passed after adding provider
network isolation. The Docker backend now has opt-in helper, proxy and CA
custody, with native and RustFS RF3 fixtures for the HTTP and HTTPS paths. The
native RF3 executable built after rebuilding Cellar's incremental state
following a pinned compiler panic. All 68 `cellar-container` library tests
passed.

With pinned helper and curl images, the real Docker RF3 interception fixture
passed all four configurations with the in-memory object store in 67.21 s and
all four with real RustFS in 106.35 s. Each test covered both image modes and
both namespace durability minima. It checked HTTP and trusted HTTPS before
and after leader transfer, refusal of the old rule and successful successor
installation. The voters ran in one host process. The lab stopped the backend
and VM and released its lock. The original logs, executable and helper source
hashes and run record are in `cg17-outbound-callback.mahwc1mf` on the workspace
volume. This is scoped development evidence. Independent failure, broader
public-path coverage and formal acceptance remain open.

The Docker operation journal now records whether an outbound `Configure` can
have reached the helper. Reopen durably refuses the original operation if its
entry marker is still present. An operation whose entry was admitted retains
its pending outcome until authority can reconcile it. The focused reopened
journal and callback receipt gate tests passed. A live provider also seals the
original operation when its policy or resource inspection fails before the
helper entry barrier. The focused Rust component case passed with a failed
Engine inspection, exact replay and the independent pending receipt.
The standalone Docker owner-kill case kills a
separate process that holds the controller and backend journals. It withholds
the provider response after the backend commits it and checks that the
controller still lists the original operation as pending before the kill.
The exact Engine process must survive the owner kill. Backend reopen joins
it, controller reopen settles the original receipt, and replay returns its
exact bytes without a second file mutation. The revised case still needs
its Rust check and isolated Docker run.

The [volume recovery design](provider-volume-recovery.md#transferring-the-retention-hold)
now specifies when the provider can release an upload hold to the archive
owner, how an original operation survives a term change or lost reply, and how
the replacement provider proves installation before exposing the fresh mount.

The seven focused library tests passed. They cover the route budget,
replacement and stale-claim pruning, transaction rollback, guest SQL refusal,
retained execution claims and the Fleet deployment route's existing epoch
gate. The native RF3 refusal fixture also passed in both image modes and
both namespace minima. Adapters without interception authority refused before
provider preparation, and application writes still committed.

The native RF3 callback smoke passed in 33.64 s on the Docker test executable
above, across both image modes and both namespace minima. A fixture adapter
installed the rule and delivered buffered requests to a deployed service.
The test checks a wrong hostname, two identical
requests that each reached the service, refusal of a superseded rule, refusal
of the old term after leader transfer, and delivery after reinstalling on the
successor. The run used one process for three voters and an in-memory object
store. Its original log is under `cg17-outbound-callback.mahwc1mf` on the
workspace volume.

### Evidence still owed on merged work

Never push to a merged branch. This has happened twice already: #267's
decisions needed #268, and #269 received a stray commit after it merged.
Record post-merge evidence in a follow-up PR from a fresh branch off main.

1. **#271, runner increment 3.**
   - The original image build stopped at step 9 of 10. The follow-up at
     `8c0b576d3` built the image and passed all 16 SQL `retry` configurations.
     See the [runner checkpoint](#runner-verification-checkpoint).
   - Repeat the slice on current source after integrating the receipt owner.
     The `leader` scenario still needs standby slots and a physical driver.
2. **#270, TCP sockets.**
   - Before main was merged into its branch, `3a79010a5` passed native RF3 4/4
     and the RustFS campaign 4/4.
   - Owed at the merged head: the Fleet and library test runs, strict Clippy,
     native RF3 and the RustFS campaign.
   - Then replace the "Pending" line of the
     [TCP checkpoint](progress.md#cg-17-shared-group-tcp-sockets-auxiliary-increment-4).
3. **#269, Python cells.**
   - Owed: the RustFS run, `cell_groups.py --suite python-websockets`.
   - Commit `0f31a2769`, the Clippy record, is only on the merged branch
     `claude/cg17-python-shared-cells`. Cherry-pick it.
   - Not run, per the
     [Python checkpoint](progress.md#cg-17-python-cells-on-shared-groups-language-adapters-increment-3):
     the Axum `CellarService` ingress, process kills, owner partitions, Linux
     and the CG17-08 lifecycle matrix.
4. **Older gaps.**
   - WebSocket: the stale-term refusal of renewals has unit coverage only.
     Owner partitions and independent voter processes are unqualified.
   - Assets: ownership units, and direct native and Axum Assets ingress.
   - The RustFS variant of the critical-section and HTML test.
   - The container session lifecycle still needs independent voters and a real
     SIGKILL. The scoped in-process RustFS rerun is recorded above.

### Unfinished invocation checkpoint

The worktree adds a receipt owner state and a pinned invocation deadline. The
committed effect summary tracks unfinished receipts, and the shared effect owner
settles the original receipt once the deadline passes and its journaled children
settle. The command and receipt paths expose a typed `Interrupted` result
after proving the settled row at the required durability. Shared class digests
bind the receipt schema cutover. The library and native RF3 test target
type-checked. Owning tests and the retained and live binding recovery fixtures
cover the new outcome, including the parent of a committed EventStream Ack.
The native retained named-binding recovery fixture passed both image modes
and both required durability minima in 151.09 s. The live materialized Quorum
fixture passed in 15.79 s. Both used one process for the three RF3 voters.
The retained fixture also passed all four real RustFS configurations in
215.58 s, with three voters in one process. The original logs and RustFS run
record are in `cg17-invocations.qg3t68` on the workspace volume. The Rust
ledger producer passed the independent verifier. The focused nextest run had
22 passes and two failed fixtures. The S3 EventStream Ack fixture failed its
live materialized configuration at catalog archive activation, where all three
voters reported no ready leader before the deadline. Its other three
configurations passed. The SQL recovery fixture reached settlement but still
expected an ambiguous retry in all eight profiles. It now checks the typed
`Interrupted` result from both receipt lookup and resend and keeps its
independent SQL row and callback counts. The corrected SQL fixture passed all
eight configurations in 243.78 s. The separate S3 EventStream Ack rerun passed
all four configurations in 86.15 s. Both reruns used three voters in one
process and the in-memory object store. `corrected-sql-and-ack.json` binds the
results and their logs. The original failures remain in `nextest-retry.log`.

The published cell summary now separates unresolved child intents, which block
parking, from unfinished parents, which contribute a wake deadline. Receipt
lookup and re-execution can resolve an earlier ambiguous result using a
definite `Interrupted` proof for the original command ID. Dependent retries
also handle a forwarded `NotLeader` as retryable and preserve a definite
pre-entry origin refusal. The same-identity fault cases, park and wake with
RustFS, and the `leader` runner scenario still need evidence. The first
checkpoint now reserves a receipt slot and the private owner's client slot.
Dependent recovery also reserves room for the source claim, settlement and
confirmation. A failed target attempt retains the original claim receipt and
its durability proof requirement for the next turn. The host library and
native RF3 test target type-checked with the source-side changes. The target
can prove an existing terminal receipt with a private linearizable read and
archive coverage at the S3 minimum. A seal for an untouched sequence may
still need two ordinary receipts, and recovery must fit the byte quota. The
four focused source claim and recovery tests passed, along with ten retention
tests and three owner-capacity tests. The target read and wire rejection tests
are queued.

The sealed target receipt now retains the exact source claim digest. The
target writer and its quorum read refuse a different claim while the seal
is retained. The source only advances a destination sequence from its exact
predecessor and verifies that the selected intent still owns the busy lane.
Named binding commands use private host and peer purposes at target admission.
Ordinary command and Event entry refuse a binding client identity, and the
authorized immutable receipt path is still available. A private target command
can now allocate a tentative child receipt and any new client row in the same
transaction as its own proof receipt. The fixed-width terminal transition has
an owning storage oracle at the receipt, client and page caps. Recovery now
checks a fresh source quorum image before target retirement. The exact intent
must still hold its lane and reference the previously proven claim receipt.
The same bounded reader distinguishes a prepared intent from a reselection,
expired intent or completed settlement. A focused SQLite test exercised these
transitions. A private peer query now verifies the exact prepare and target
request, with a live source recheck after S3 coverage. The private target
receiver runs that query under a bounded turn tied to the target term. It
retains the turn after command admission and can read an existing reservation
without spending another receipt. The private sender also routes and retries
the original reservation, with a distinct authenticated reply for its proof.
The ordinary source callback now publishes its destination sequence with an
explicit dispatch checkpoint. Expiry before that checkpoint closes the
intent using its proven source claim without touching the target. The source
prepare reader distinguishes this ordinary preparation from an open
reservation attempt. Connecting the sender, durable reservation arm and
abort, and the dedicated target terminal proposal are still due.

The #281 dispatch-checkpoint runtime probe failed both selected native tests
with `GroupQuarantined`. The second source checkpoint persisted binding phase
6. The apply summary still accepted only phases 0 through 5, so every voter
refused to project the image. The writer and apply summary now share a phase
bound. Replaying the summary query against the retained voter images confirms
that the corrected projection keeps the original pending count and wake time.
The rebuilt ordinary named-binding RF3 case passed both image modes and
durability minima. Its companion unused-sequence case hit the parent's
original deadline before the test could enter recovery. Retained images
showed the second source checkpoint, the target seal and source recovery
confirmation. The parent remained unfinished. The binding task now returns
an explicit capability refusal without retrying business entry. It retains
any ambiguity and leaves the original intent for recovery. Both cases then
passed on the rebuilt in-process RF3 executable. The revised unused-sequence
case observed one refusing callback before autonomous retirement.

### Language adapter bindings and services checkpoint

JavaScript and Python now accept a stateless Raft service declaration through
`Source::raft_primitives()`. Their composed Registries use the existing
SQL, KV, Queue and cron adapters with configured namespaces. The shared
language binding fixture now provisions the guest, SQL, KV, Queue and cron in
separate RF3 groups. The V8, Node and CPython cases exercise buffered and
streamed child fetch, binding mutations and forwarded Queue delivery across a
guest-group leader transfer. The cron oracle checks the completed occurrence
and its guest-written KV value through different voters. The
`javascript-bindings` and `python-bindings` suites select the real RustFS cases.
The typed RPC fixtures use the existing generated Counter clients and provider
registrations. They exercise exact i64 values, replay and conflict behavior at
the new leader, and an independent read. `javascript-typed-rpc` and
`python-typed-rpc` select those real RustFS cases. The V8, Node and CPython
library feature checks and the typed RPC target check passed. The three typed
RPC fixtures also passed all twelve native configurations, with three voters
in one process and the in-memory object store. The first binding runs exposed
insufficient KV wire, decode and retained metadata budgets in the fixture.
In the corrected five-namespace run, V8 reached the Queue delivery oracle
in all four native configurations and recorded zero deliveries. Node and
CPython reached the same failure in three configurations each. Their extent/S3
profiles returned a handler error on the write and state read, respectively.
The fixture now captures a broker peek on delivery failure to distinguish
visible, leased and missing messages, and supports callback tracing. The
original runs and rebuilt native results are retained in
`cg17-invocations.qg3t68` on the workspace volume. The JavaScript and Python
binding targets type-checked with their failure diagnostics. Rebuilt V8 and
Node tests each failed all four profiles. Six profiles traced three broker
callbacks and later had no message in the broker and no matching SQL delivery.
V8 extent/S3 instead returned HTTP 500 on the state read. Node materialized
Quorum failed during node startup. This narrows the repeated delivery failure
to the callback and settlement sequence. A subsequent V8 trace follows the
original callback's SQL child through source proof and target resolution to
an immediate submission error. The ordinary route rejects timeouts over one
minute, while the default durable callback can have five minutes remaining.
In the old executable, the debugger observed a 296-second KV binding window
at the routing layer's 60-second rejection branch. The follow-up caps the
child's original dispatch window before resolution or submission. The binding
fixture passed on CPython in all four image and minimum profiles in one RF3
process after the change. The first JavaScript rerun hit a compiler incremental
fingerprint failure during the build. The inventory and verifier
now plan 1,184 language cells, 592 per language, using guest-facing SDK symbols
and hashed language SDK sources. The full listed matrix has 6,056 required
cells across 2,920 executions. Deploying the language packages and producing
their ledgers remain open.

Follower-routed adapter admission now preserves a typed overload through
the command wire. An overloaded command keeps its unknown mutation outcome,
including after earlier checkpoints. The V8 fixture passed with the guest
permits held across the follower route and verified joined close. The standalone
[guest storage packages](../../../../examples/primitive-guest-storage/README.md)
exercise two independently named cells, application operation-ID replay, and
leader transfer through a shared RF3 fixture. JavaScript type checking and
local behavior smokes passed for Node and bundled V8. The shared JavaScript
fixture type-checked with both features. The CPython package passed a local SDK
smoke using a stubbed host backed by SQLite. The runner can stage the Node
archive from the committed application and runtime SDK. The verifier checks
the archive contents against the verified source and requires a separate voter
executable. The standalone Node voter and unmanaged provision mode type-checked.
The Docker runner can build the verified Node package into its diagnostic image,
start three native voters with the read-only package and drive the ordinary
guest API over HTTP. The scripted checks cover independent cells, exact replay
and conflicting reuse. The CPython RF3 storage target type-checked. The physical
Node diagnostic, guest RF3 storage runs and V8 and CPython Docker staging remain
open.

### Runner verification checkpoint

Assembled reports bind and replay the raw Docker journal as part of final
verification. The verifier checks the observed process and provider faults
and rejects a missing or altered journal. The image manifest is compared with
the committed Git archive of the named source revision, so generated local
guest bundles cannot change the source hash.

The Docker SQL `retry` campaign at `8c0b576d3` passed 16/16 executions and
48/48 `check-run` cells with independent voter containers and real RustFS.
It covered managed and unmanaged namespaces, materialized and extent images,
Quorum and S3 minima and both occupancies. Each execution exercised SDK,
native and Axum ingress across two groups. The total execution time was about
34 minutes. There were no retained startup restarts. The assembled report
has diagnostic status, and the formal CG-17 count remains 0/32. The recorded
image predates the receipt capacity follow-ups. The pilot, full report, build
output and journals are under `cg17-sql-docker.3etAGTiP` on the workspace
volume. Colima `cellar-multi-raft-p` stopped and released the lab lock.

The Docker launcher now records a fourth, stopped standby. The lab smoke
used the pinned `8c0b576d3` image and verified one CPU, 3 GiB with swap
disabled, a clean measurement exit and a later daemon start on the same
container. The daemon reached its configuration check with an empty disk.
The smoke used no Raft group. The record and ordered Docker journal are under
`cg17-standby.zncm9tkm` on the workspace volume. The verifier requires the
replacement standby's labelled start after the follower has caught up. The
SQL minority probe now drives the leadership handoff, process kill and network
partition, then checks all three public paths for refusal and unchanged state
after catch-up and retained restart. The managed replacement probe qualifies
the measured standby and replaces the reconnected follower through the
public fleet APIs. It restarts and requalifies the killed voter after the
first stable roster changes, so settlement can observe that retained seed
owner. Neither probe emits an acceptance marker. The managed movement still
needs its physical run. The public unmanaged replacement preflight reads the
current quorum roster, checks the requested membership revision and validates
the standby against the selected route. Durable standby admission, seeding,
catch-up, promotion and retained restart remain open.
The native directory and public primitive targets type-checked with the
replacement preflight and target reservation.

The first unmanaged operator increment can admit and abort one nonvoting
learner through the SDK. Check the original term, membership revision,
deadline and standby identity in the Raft owner immediately before append.
Return the exact admission only after a fresh quorum observation. The archive
gate accepts stable unmanaged cuts with an aborted or completed repair. The
recorded learner's node and previously allocated member IDs remain excluded
from the replacement roster. The external fence still has to cover every
old writer. Confirm physical recovery from such a cut before qualifying
learner admission. Static transport still needs to install an advisory
learner route from the committed roster before the existing seed protocol
can run. Exercise an old-term request and two competing requests at the same
revision.

The SQL probe reopens the actual returned primary bookmark through a
different voter and checks it again after catch-up and retained restart.
With occupancy two it compares the original database with an independently
enrolled neighbor. The runner can also provision a KV namespace and run the
`kv-public-binding` diagnostic. It checks SDK, native and Axum operations,
including pagination, metadata, a streamed value over 1 MiB and the declared
TTL window. The diagnostic checks are excluded from acceptance assembly.
The focused planning and verifier tests passed. The native probe target and
coverage binary type-checked. The SQL and KV runtime results are still due.
The KV revision fixture seeds both namespaces through public `Namespace`
writes and independently checks their bytes after accepted and refused
operator edits, leader transfer, and retained restart. It keeps the existing
request deadline and still needs its runtime result.
A separate native fixture pins the node wall clocks around a committed relative
TTL. It reads point values, metadata, bulk values and listing one millisecond
before expiry and at expiry, with a persistent control in each namespace.
The new fixture still needs its runtime run.

The held-child Docker pilot at `bfb95113b` observed a genuine leader SIGKILL.
The original SDK request stayed unresolved, and a detached voter self-fenced
when the RustFS-backed node lease expired. The pinned SQL minority probes at
`35ce038d9` also failed. The managed probe exposed a native write deadline
reported as a SQL refusal because shared ingress retains the typed dispatch
error behind an `Arc`. The example now preserves the unresolved result for
that type. The Docker runner uses an internal RustFS bridge alongside the
execution bridge, and the fault verifier identifies the execution bridge
before accepting network events. Physical reruns with the corrected topology
and current example remain due. The runner exposes `sql-minority` with three
voters and `sql-managed-replacement` with a measured fourth slot. These
diagnostics preserve the journals outside the acceptance report.

### Remaining work, in the user's order

**P0, public adapters** (cases 9–13, 19, 23 and 32):

1. Container port sessions, in the order of their
   [increments](container-port-sessions.md#increments):
   - Use the generation and term split, leased relays and long-lived
     `Port::upgrade_websocket` from #273. The in-process native and real
     RustFS reruns passed. Qualify the full lease and owner lifecycle with
     RustFS, independent voters and a real SIGKILL.
   - Increment 4 in #275 implements invocation-scoped `Port::connect` and
     `connect_websocket` over a claim-bound relay. The native and real RustFS
     RF3 fixtures passed both image modes and both durability minima at
     `eb69666a4`. Run the remaining lifecycle and independent-owner oracles
     against the integrated implementation.

   After them:
   - [container sessions](container-sessions.md#increments) increment 3,
     outbound interception. The opt-in Docker implementation in #275 passed
     scoped native and RustFS RF3 development runs with the pinned helper and
     curl images, including the per-run CA and term change. The independent
     owner kill and formal public-path gates remain open.
     The RF3 fixtures take `CELLAR_DOCKER_BACKEND_SOCKET`,
     `CELLAR_EGRESS_ENGINE_IMAGE` and `CELLAR_DOCKER_OUTBOUND_APP_IMAGE`.
     The application image must provide `/bin/sleep`, `/bin/sh` and
     `/usr/bin/curl`.
   - The [provider-volume recovery design](provider-volume-recovery.md) now
     specifies exclusive capture, archive retention and a durable install
     bound to the actual replacement mount. Implementation and recovery
     qualification remain in its delivery sequence.
2. Unfinished invocations, in the order of their
   [increments](unfinished-invocations.md#increments):
   1. Qualify the original-identity retries merged in #273. Inject both a
      lost reply after the child commits and a target leader move before
      commit. Independently verify a single child mutation in each case.
   2. Finish the durable receipt owner under saturated target budgets.
      The private route in #278 can reserve and recover the exact tentative
      child. Connect ordinary calls to the source arm and pre-arm abort,
      then prove receipt consumption or in-place retirement on the target.
   3. Validate the public `CommandFailure::Interrupted` result through retry
      and receipt lookup, including the namespace durability proof, on the
      completed settlement path.

   Integrate the remaining changes to increments 2 and 3 together. Repeat
   the 16-execution Docker SQL `retry` campaign from the integrated source,
   then verify the settlement oracle under `leader` and run `check-run` on
   both ledgers.
3. Language adapters, from their [increments](language-adapters.md#increments):
   - 4. Run and finish the binding, child fetch, forwarded cron and typed RPC
     fixtures for V8, Node and CPython, in both image modes and both minima.
   - 5. Return a typed overload result from JavaScript and exercise the
     guest lifecycle over main's joined-stop path. Cover expiry, cancellation,
     capacity, leader loss and shutdown, and measure guest parks and resumes.
   - 6. Build the language application and driver packages and run the
     1,184-cell hybrid now scheduled by the inventory. It requires the full
     applicable matrix for WebSockets, cell storage, alarms and filesystem,
     and `retry`, `leader` and `shutdown` for the forwarded bindings.

**Auxiliary follow-ups** in the broader CG-17 backlog:
   - SSE and other long-lived streams, as a follow-up. Today, streamed
     responses drain before the receipt.
   - Review the proposed [facet image layout](facets.md). Facets keep refusing
     until child databases are covered by the replicated image, archive and
     recovery closure.

**P0, close the current gate failures.**

- The three open native failures in the
  [P0 rerun record](progress.md#p0-gate-reruns-and-leaderless-name-discovery-probes--2026-11-30):
  - EventStream initial activation past its 3 s deadline;
  - Axum SQL managed startup failing with `Raft storage: Closed`;
  - a loaded public SQL read with no response.

  Both original gates passed on `4ce2ba59d` and with the managed stop change.
  On `8f3913515`, the traced EventStream and original Axum SQL tests passed
  again under ambient load and bounded disk-sync contention. All three
  intermittent failures remain open.
  For EventStream, run `fresh_catalog_activation_joins_enrollment_without_ingress_command`
  with `RUST_LOG=cellar::raft::enrollment_timing=trace`. The diagnostic joins
  ingress polling, metadata admission, SQL lane acquisition, controller entry,
  group and member selection, and the return of history by creation ID.
  The original catalog and broker enrollment use Quorum. Preserve the
  three-second deadline while comparing those phases with the failing gate.
- The managed stop reporter seals its queue and joins admitted work before
  the Node closes Raft. The cancelled join waiter, retained-boot, directory
  shutdown, pending SQL proposal and signed maintenance tests passed.
- On `8f3913515`, the original RustFS HTTP/service/generated RPC (97.8 s),
  EventStream (54.3 s), and Cache/response-body (58.3 s) gates passed in
  separate runs using the existing debug test binary. A separate RustFS
  Axum SQL diagnostic passed in 139.6 s. All runs used the original budgets.

**P0, full family semantics** (cases 2–8 and 21–30), detailed under
[Full family semantics](#full-family-semantics):

1. SQL sessions, and KV TTL and revisions with clocks (cases 26 and 30),
   through runner increment 4.
2. Queue batches, DLQ and leases (cases 4 and 28).
3. EventStream replay and pruning (cases 5 and 28).
4. Workflow cancellation, compensation and deployment changes (cases 6, 23
   and 29).
5. Filesystem and payload GC (cases 25 and 27).

**P3, combined recovery** (cases 14–18):

1. Runner increment 4: SQL and KV under `retry`, then under `leader`.
2. Runner increment 5: each family's scenarios.
3. Then every stateful family through:
   - leader death;
   - quorum loss;
   - replacement;
   - split and merge;
   - park and wake;
   - archive outage;
   - restoration from zero voters.

**Evidence admission** (cases 1, 12–13, 19–20 and 31–32):

- the compiled export and feature audit;
- real `primitives_*` acceptance drivers;
- the coverage ledger.

**CG-13:**

1. The managed Docker replacement engine.
2. Development runs on a reduced catalog, in both image modes.
3. The 36-deployment campaign, its verification and its evidence record. The
   required 256-cell `rustfs_disaster` profile has never run.
   - It needs about 28 GiB of guest memory and 6–9 hours, with every other
     VM stopped.

**Evidence custody:**

- The CG-01 record and all 13 DONE-task evidence directories are missing from
  the development machine.
- `plan.py validate`, `preflight`, `ready` and `show` refuse on CG-01 first.
- Only reruns of the unchanged gates can restore custody.

**CG-15 and CG-16:**

- CG-15 repeats the combined matrix with the crash, load, disk-loss, 24-hour
  and independent-domain profiles. The independent-domain profile needs
  separate hosts.
- CG-16 then covers release qualification, the default switch, legacy removal
  and the supported envelope.

### Full family semantics

No family is complete yet: each has scoped passes, and none of the 32 formal
cases is accepted. Full semantics means each family passes its formal cases,
2–8 and 21–30, through ordinary public APIs on shared groups. Results,
receipts and restored bytes must stay exact through leader kills, movement,
park and wake, clock jumps, retention expiry and deployment changes. The
oracles are in [primitive-acceptance-cases.md](primitive-acceptance-cases.md),
and tasks CG17-04, CG17-05 and CG17-06 in [tasks.json](tasks.json) own them.

#### Full family priorities

Ordinary bindings now commit source prepare, target reservation and source
arm before the child can run. The highest-risk shared gap for cases 21, 22 and
24 is settlement at full receipt and client capacity. The
[RustFS capacity follow-up](https://github.com/crabbuild/cellar/pull/313)
reproduced a deadline before the business checkpoint in both minima on its
diagnostic source. Quorum retained the source arm and target reservation.
S3 retained the reservation and had yet to prove the arm. The follow-up's
main-based build also hit Rust E0275 in the archive settlement client
`Send` bound. Raising the library's recursion limit passed that check but
exposed the same cycle in the downstream admin crate. Unmanaged repair
proposals now carry the transport's synchronous append gate. The runtime's
request type no longer embeds the transport and its controller and worker
routes through that proposal. The gate still holds the standby view through
the append. The capacity fixture
traces the source decision and minimum at the target and keeps typed query
refusals, deadlines and archive failures visible to the controller. Compare
reservation-open, target reservation, arm and callback checkpoint in a single
run before choosing a settlement fix.

The selected native binaries built at `6e093ca88`. At that revision, the
retained-restart capacity drill still returned an ambiguous deadline before
the target business checkpoint in memory and with RustFS at Quorum. The
target reservation and source arm committed in the native run, but the
target's armed-source read repeatedly returned `Runtime(Overloaded)`. The
same refusal blocked EventStream Ack after retained restart. Both commands
can retain the two ordinary controller slots while the proof read asks that
budget for a third. Private source proofs now have separate limits at the
controller and namespace dispatcher for locally initiated and forwarded
reads. Private target routing also reserves its own dispatcher capacity
while it waits for a system command or source proof. The host charges all
three dispatcher byte reservations against its namespace limit. The capacity
fixture keeps two ordinary slots at each admission point. The isolated
dispatcher checks held both ordinary slots and one complete local proof
while admitting a complete forwarded proof and target route.
The in-memory `547c47c83` run reached the target checkpoint and resolved
the source after retained restart. Its final probe then used the receipt
slot released by completing the original reservation. All three retained
target images showed 12 receipts and 3 client identities after that probe.
The fixture now uses a zero-delta command to fill the released slot and
requires the following ordinary command to refuse.
Run the physical fixture on both minima and rerun EventStream Ack with the
existing deadlines and independent source proofs. The unmanaged replacement
drill reproduced
a panic in directory inspection when called outside an execution domain.
The preflight and begin path now poll that inspection in the owning Raft
domain under the original deadline. Rerun replacement, then verify durable
arm, exact child settlement and parent output proof with independent source
and target process loss. Managed RustFS enrollment and activation also need a
clean baseline. Capture catalog, lease and publication progress using the
same profile and deadlines as the family fault drills.

A loopback HTTP timing probe at `6e093ca88` captured the EventStream startup
deadline during an outstanding RustFS PUT. Most catalog reads returned in
under a millisecond. One completed write took 1.5 s, and several others took
hundreds of milliseconds. The Workflow repeat progressed past startup and
later hit its public status deadline while waiting for the stream step.
After the failed read, two retained voter images contain all 33 chunks and
the waiting state. The stream writer now groups each existing checkpoint's
chunks and byte accounting in one SQLite transaction. The checkpoint still
precedes the next batch or suspension on input. Run the status and stream
drills over both image modes to check the original deadline, exact chunk
ranges and the retained generation fences.
Fleet catalog commits now prepare immutable journal and table pages
concurrently after recording the exact request. Both paths and the existing
authority check precede the single root CAS. Run the held-page regression
and repeat both RustFS startup paths within their original deadlines.

1. Reproduce Queue delivery with the production callback budget (cases 4, 24,
   28 and 30). The constrained `retry` pilot at `b16ef646a` reached the broker's
   ordinary DLQ transfer and recorded a definite `Routing(InvalidRequest)`
   before the source drained or the planned fault began. That revision
   predates the child route timeout cap merged in #275. At `9aea7d4ad`, the
   native receipt fixture passed both image modes using the production
   callback budget. Repeat on the constrained runner, then cut the
   broker-owned destination reply across groups and join the evidence with
   partial batch settlement after SIGKILL and lease expiry.
   The constrained Docker/RustFS `queue-retry-mmq1` run at `9aea7d4ad`
   passed the Queue test on SDK, Native HTTP and Axum across three groups.
   The original verifier refused the same voter's retained restart because
   it required a second exit after the verified kill. Rechecking the frozen
   output and Docker journal with the corrected verifier passed all three
   cells, with 92 records across the three ledger views. The original attempt
   manifest has SHA-256
   `6ad3b5f0ae73b21222697a3d92522a2632e127bb43b51a7e50971d600407035f`.
   Pair that fault with broker-owned DLQ reply loss and compare identities,
   generations and DLQ contents before and after receipt expiry. The
   first constrained `queue-clock-mmq1` run stopped before the fault when a
   Native HTTP metrics read returned `Query(VersionUnavailable)`. A repeat on
   the same image at `9aea7d4ad` with read tracing passed SDK, Native HTTP
   and Axum. The independent verifier accepted all three cells and their
   Docker journal, with 91 ledger records across three groups. The profile
   covered the offset changes, process suspension, leadership transfer,
   delayed delivery and expired lease recovery. The attempt manifest has
   SHA-256 `29053bd843920840bd35553b17079c8d58fdc16e318bc54418853950fac80cfc`.
   The constrained managed extent/S3 repeat at `a5c5ad62a` also passed
   SDK, Native HTTP and Axum. The independent verifier accepted all three
   cells and the Docker journal across three groups, with 91 ledger records.
   Its attempt manifest has SHA-256
   `e9ba39b717f188860efe5939dcd03f7cba50dec68984ea71816e7c248522b9b5`.
   Other clock profiles still need runs. The first metrics refusal remains
   recorded at its original deadline.
   Paused queues now keep the cleanup wake for a purged delivery whose callback
   loses ownership before settlement. The focused successor test checks that
   the row is reclaimed after the original lease expiry with the queue still
   paused and no delivery or DLQ effect. The target type-checked at `3e2c9dac4`.
   The pinned `6e093ca88` tests passed paused lease cleanup after leader
   transfer in memory and with RustFS. Its receipt-expiry runs stopped
   during managed group readiness in memory and group startup with RustFS.
   Two repeats with the same binary passed in-memory receipt expiry in both
   image modes. The RustFS repeat refused with `fleet catalog: Unconfirmed`
   before the receipt exercise. The Queue fixture now records the exact
   activation stage and captures controller, SQL and archive progress for
   the failing group before shutdown.
   The broker now fits pending DLQ and redrive transfers to the
   destination's native request limit before claiming a batch. Each
   acknowledged prefix settles its original transfer IDs. An individually
   oversized transfer retains its original ID and retry wake. Run the
   focused wire regression and confirm expiry and settlement on RustFS.
   Shared Queue mutations now keep a clock floor in the broker image. A
   successor uses it before testing lease expiry or scheduling a delayed
   delivery, retry or retention sweep. The retained regression observes
   expiry exactly at the deadline and refuses the same lease after reopen
   with the clock one millisecond earlier. Read-only inspection leaves the
   floor in the selected image unchanged. Each transfer claim also tests
   retention at the newly captured Queue time. A previously selected row that
   expired while another batch was in flight remains available for sweeping.
   The source includes its retention deadline when scheduling maintenance,
   even while a later retry is held by an earlier claim.
   At `576c567c7`, the managed extent/S3 and materialized/Quorum Queue clock
   profiles passed on SDK, Native HTTP and Axum. Their attempt manifests have
   SHA-256 `603984762904701bc308d995eb8e420e6cd050fa123e969c128f124db0c069ca`
   and `f6773102c3eba677b4a026982ba8a0df5da3388161bc98f846263827407d9509`.
   The managed extent/S3 and materialized/Quorum retry profiles each passed
   with 92 ledger records and three groups across the same paths. They include
   the SDK callback-owner kill, lease expiry and recovery of the original
   batch members. The attempt manifests have SHA-256
   `cd78f17921f8c6499a13cb2669cb8ad52c470aa270674796542683cd235edfd7`
   and `8e348a0c154a4f29a9a8ac94acd6d8abfd60dd47f4f7bc15fde15373cff64f57`.
   The in-memory `547c47c83` public redrive test reached the operator but
   returned HTTP 503 after `UnsupportedCapability` during target dispatch.
   All three retained images still held the ten original DLQ messages. The
   storage deployment had only the DLQ's ordinary binding. The broker now
   resolves cross-deployment redrive through the destination consumer's
   declared DLQ edge and the selected owners of both queues. Rerun public
   redrive under the original limit and verify each original message ID.
   At `60fa45666`, the managed redrive fixture refused at host admission,
   before sending a Queue request. The new private dispatcher reservations
   exceed the fixture's 16 MiB namespace budget with three default
   directory caches. The Queue and EventStream fixtures now configure
   2 MiB caches within the original node budget, keeping the existing
   request, callback and invocation limits.
2. Resolve EventStream's startup and recovery failures (cases 5, 24 and 28).
   At `d6d1b1664`, the standalone Ack drill passed three of four in-memory
   Quorum profiles. Materialized live transfer failed during initial catalog
   enrollment. The combined retention drill reached committed Ack, restarted
   the extent-image voters and timed out waiting for autonomous settlement.
   The rerun at `9aea7d4ad` passed all four in-memory Quorum Ack profiles and
   the combined retention drill in both image modes. The three RustFS tests
   at the same revision stopped at catalog admission, initial resource
   activation or voter startup. None reached the Ack or retention fault.
   A later RustFS retention attempt refused while reserving named service
   group zero under the five-second fixture budget, before EventStream
   activation. First-group admission now overlaps the three immutable-root
   voter capacity proofs and still requires every proof before claiming
   a group identity or committing the fleet root. Use
   `RUST_LOG=cellar::raft::first_group_admission=debug` to identify the
   stage of any repeat refusal under the original budget.
   Isolate initial enrollment before the next replay run. Then join broker
   reply loss and a leader kill with one destination effect, byte-identical
   replay, slow-consumer retention and the subscription generation fence.
   The expanded retention drill also checks coordinated retirement refusal and
   force retirement of the whole resource across broker and catalog leader
   changes. The catalog verifies the old ID's terminal receipt before
   admitting a new ID under that name. A deleted row with no matching
   receipt refuses the name handoff. Isolated SQLite checks reproduced early
   admission under the old rule and verified the corrected refusal, reopen
   and exact old receipt. The pinned Rust test at `3a4a4398b` failed on
   `UnsupportedCapability` when its private SQLite fixture first scheduled
   reconciliation. The fixture now installs the callback capability that
   the native catalog class receives. It checks that the successor's retained
   deadline has a new work generation and that the predecessor's work cannot
   clear it. A compiled registry can declare a revision-one
   successor with `raft_event_stream_successor` before the first deployment.
   The compiled declaration binds both incarnations into the namespace
   contract. After retiring the predecessor, a fresh deployment selects the
   exact successor in `event_streams`; a named binding can then resolve it
   through the retained catalog. The successor requires the exact predecessor's
   terminal receipt before any broker provisioning. Existing UUID-specific
   bindings still address their original incarnation. Run the retained RF3
   fixture on both image modes and RustFS, and verify freshness, stale cursor
   and Ack refusals, and first publication through the new binding.
   Append capacity refusals now retain bounded pruning progress for a batch
   that can fit the stream. The focused SQLite test shows a one-row sweep
   surviving `StreamFull`, the producer prefix staying at its original
   sequence, and the same batch succeeding on retry. Repeat that cut across
   independent voters before qualifying replay and pruning.
   Replay and subscription fetch now charge each record's padded Base64
   and structured reply framing before copying payloads. A shorter page
   resumes at the first omitted offset. Reads and leases refuse when the
   selected retained interval is missing a record, including an absent
   suffix before the advertised tail. Pruning also refuses a missing
   offset in its bounded eligible prefix and preserves the retention
   floor and counters. A per-producer pruning watermark now commits with
   the deletion. Append replay requires byte-identical retained events
   and refuses missing bytes unless that lane's sequence was pruned.
   Older development broker images lack the watermark and refuse the
   new broker contract. All native test targets type-checked at `0d317c11e`.
   The focused library run at `f415cb563` passed all 20 selected EventStream
   and Queue tests.
   The same binary passed all 106 family unit tests on a rerun. The first
   broad run stopped when the broker admission test exceeded its deadline.
   Broker preparation and catalog reconciliation now return a definite
   refusal as soon as either branch fails. The success path still requires
   both proofs. The regression holds each opposite branch pending.
3. Complete increment 4 and close the signed KV retry gap (cases 2, 22, 26
   and 30). Preserve the 48 constrained SQL retry cells from `313acc57b`.
   Constrained pilots also passed managed materialized/Quorum SQL `leader` at
   `1eb92fe98` and managed extent/S3 KV `retry` at `c06bd071b`, each at
   occupancy one on SDK, Native HTTP and Axum. Finish the
   [constrained matrices](primitive-runner.md#constrained-kv-retry-and-retained-readback).
   The exact-boundary native TTL fixture stopped before serving because it
   omitted the node payload bank required by the ordinary KV class. The
   fixture now uses the same payload limits as the other public KV drills.
   At `547c47c83` startup still refused before a public request. The fixture
   also needs the other KV drills' 16 KiB input limit to admit the host's
   8 KiB external-wire descriptor contract. Include cross-voter SQL bookmarks, rollback and history-qualified KV
   revisions. Carry absolute TTL and a rearmed value across clock rollback,
   replacement and retained restart. The managed materialized/Quorum clock
   pilot at `c06bd071b` stopped with all three voters self-fenced on node lease
   expiry and produced no TTL result. Isolate lease renewal and the effect of
   clock offsets before attributing the failure to KV. The runner now
   brackets both public TTL readbacks with the successor's wall and monotonic
   samples and checks those windows against the original and rearmed public
   list results. The positive drill now issues the three ingress paths in
   parallel within each phase and refuses a rewind greater than 5,500 ms
   before changing the clocks. It still requires all three absent readbacks
   before their captured expiry. A constrained rerun and a separate
   physical lease-expiry refusal remain due. The signed operator path has
   an opt-in edit identity bound to the target history, client,
   sequence and retry horizon. It reconstructs the original input and checks
   for a durable receipt before publishing external bytes. The constrained
   Docker/RustFS `kv-operator-revisions-leader-mmq2` pilot at `d3d52fea6`
   passed the signed admin path at managed materialized/Quorum occupancy two.
   It checked the same-identity result and conflicting-input refusal after a
   lost reply, voter replacement and retained restart. The independent verifier
   admitted one cell with four ledger records, two groups and eight fault
   observations. The attempt manifest has SHA-256
   `8b0cdad8726cd85da803db6f00280b310611931f362ac6328ee0b96c7303cb78`.
   The admin retry driver now loses the signed reply through one voter,
   observes the commit through another, and replays the same request through
   the third. Its verifier requires the matching signed edit, recovered
   revision, external value digest and changed-input refusal. Run the
   constrained retry matrix and the remaining leader profiles.
   The pinned `a5c5ad62a` managed extent/S3 clock attempt reached the rewind
   guard. It needed 5,564 ms to cover every original TTL and refused at the
   5,500 ms bound before applying that rewind. The materialized/Quorum
   attempt applied its rewind, then missed the Native HTTP readback window.
   The runner now uses the original owner's post-commit clock and the public
   list's rounded expiration to bound idle waiting. One pair of successor
   samples brackets all three concurrent readbacks after the rewind.
   It keeps the original rewind cap and requires the whole readback batch
   to finish before the earliest original expiry.
   The pinned `33531a087` Docker/RustFS extent/S3 pilot reached idle expiry
   and applied all three backward clock offsets. Its journal records 1,964 ms
   between the first and last offset. The Native HTTP read reached the
   resource query after the rewind and returned `Runtime(DeadlineExceeded)`
   at its original 15-second limit. The receiving and fallback voter logs
   also show query deadlines. This run produced no TTL absence result.
   The managed materialized/Quorum pilot returned its three absent values
   after the earliest expiry. Its first clock sample was 148 ms outside
   the required interval. That run could not establish durable absence.
   The clock pilot now uses the coordinated voter control from
   [the adapter recovery branch](https://github.com/crabbuild/cellar/pull/314).
   It stages all three offsets in one guest operation and verifies each
   voter independently. The original rewind cap, TTL deadlines and common
   readback interval still apply. The test refuses an elapsed window before
   sending its absent reads. KV read tracing records routing, ReadIndex,
   SQL selection and archive authority under each original query deadline.
   The rebuilt managed extent/S3 run at `647a36fae` observed the successor
   advance its applied index after all TTLs and sampled its rewound clock
   before the earliest original TTL. The concurrent absence batch stopped
   when the native get through voter 1 returned HTTP 503 with
   `Raft runtime: DeadlineExceeded`. Voter traces passed ReadIndex and
   SQL within 5 ms in both the original and routed attempts, then
   expired waiting for S3 archive authority. That failure left the clock
   bracket and durable absence unverified. All three voters joined.
   A trace rerun at the same revision obtained S3 coverage at index 88 and
   returned the original Axum value after the rewind. The idle check only
   observed an advance in the applied index. The trace left the Axum key's
   committed expiry cutoff unverified. The runner now checks all three
   exact keys in one committed image selected by a fresh quorum read on
   the successor. It rewinds only when each row is absent or its original
   expiry falls within the stored cutoff. The independent verifier requires
   that witness before the clock change and still checks the three public
   readbacks and the original time window. Run the same physical profile
   with this stronger expiry check. Enable `cellar::raft::kv_expiry=trace`
   for the sampled wall time, selected cutoff and staged sweep counts.
   The same campaign then refused the signed retry entry before provisioning.
   The Python runner admits the signed retry entry and case 26 selects its
   registered native operator driver. At `28848bdfc`, both constrained signed
   retries passed on Docker with RustFS. Managed extent/S3 and
   materialized/Quorum each ran at occupancy one. The independent verifier
   confirmed four ledger records, two groups and six fault observations
   per profile, including lost reply, exact receipt replay, conflicting
   identity refusal and independent revision readback. The attempt
   manifests have SHA-256
   `fc7af1a089b17e909db5084e6320b479fd686ece8dd5e48e671ed764f6f46cb2`
   and `1f277e37c04a22472673b4ae9e3b716b2b0813654d74159f2ef2c5dc69360ee0`.
   The ordinary KV matrix and coordinated clock rerun remain open.
   A bounded KV expiry sweep now commits its cutoff with its deletions. A
   rewound successor applies that cutoff to reads and revision conditions
   while later maintenance reclaims the remaining rows. New relative TTLs
   use the later of the owner clock and the committed cutoff. The shared KV
   initializer digest binds the cutoff contract to a compatible deployment.
4. Qualify Workflow's external boundary (cases 6, 23, 24, 29 and 30). At
   `ef6931a71`, real RustFS passed live transfer and retained restart in both
   image modes for pending compensation, callback fencing and refusal of a
   changed definition over pending work. The follow-up separates handler,
   definition and binding-removal refusals and reloads the original contract
   from a fresh registry over the retained journal. It also leaves a provider
   effect committed while the Workflow result is still pending. The successor
   uses the same compensation key to read the provider receipt before
   reporting completion. The key test passed in isolation. The journal, stream
   selector and restart selector now use exact UTF-16 step names, matching
   provider key identity. Old unescaped replacement-character entries cannot
   identify the original step and refuse callback replay. The shared Workflow
   contract digest changes so retained incompatible roots refuse startup.
   Workflow status, history, stream opens, existing chunk reads and restart
   now share the terminal retention deadline. The focused gate tests
   reproduce history, stream and restart access at the deadline on the old
   code. The corrected gates refuse while the cleanup alarm still owns
   reclamation. The native fixture holds that alarm and checks recreation
   under a fresh generation. RF3 retention and restart remain due.
   Restart now keeps selected streams and reclaims discarded chunks in
   bounded alarm turns before re-entering the Workflow. The cursor and byte
   accounting commit with the deletions. The restart command pages through
   selected step results and drops the old generation by key range. A full
   restart can retire the generation without decoding any of its payloads. The isolated SQLite checks used
   the production collector and clone codec to cover rollback, reopen,
   retained chunks and a second restart that discards previously kept data.
   Native and RF3 restart checks still need to run.
   Run the two owner
   cuts on both image modes, then kill an independent process during the exact
   pending step and verify the provider receipt or generation fence,
   and exercise a supported deployment transition with the same durable work
   and stale-executor checks. Include undeploy/redeploy with pending queue,
   stream and cleanup obligations when qualifying the deployment contract.
   Absolute sleep now checks its configured horizon only on first admission.
   A focused replay probe reproduced the old refusal after a clock rewind and
   verified that a pending step keeps its original deadline. A new sleep
   beyond the limit still refuses. Run the RF3 successor clock drill on both
   image modes and with RustFS, then extend case 30 to retries and independent
   Docker voters.
   Event waits now compare the committed event timestamp with the stored
   deadline before deciding whether the step timed out. The public fixture
   commits an event before expiry, delays its callback past the deadline,
   and checks the original payload and one completion after replay.
   On `547c47c83`, the materialized event test encountered
   `Transport(Authentication)` while polling status after the handoff.
   The materialized sleep test observed the original voter's clock sample
   where it expected the successor's. The retained images show that the event
   and alarm claim could advance the version before the successor ran the
   handler. The sleep fixture now observes the rewound successor's sample
   and the following committed waiting state. It checks that the eventual
   autonomous wake uses the original deadline. At `60fa45666`, the
   materialized fixture reached that Waiting state. All three retained
   images show the promised deadline and an unclaimed alarm at that time.
   The fixture had started its five-second wake observation while the
   original sleep was still pending. It now starts that window at the
   retained deadline and checks when the autonomous callback actually ran.
   All three retained event-wait images show a completed step and instance
   after node-zero public status failed with `Transport(Authentication)`.
   The previous synthetic jump approached the deadline with a 500 ms
   margin and added one clock tick. That can exceed the signed version's
   documented 500 ms issuer lead. The fixture now checks local completion
   and requires the same status through a forwarding voter while the
   clock difference is within the allowance. It then checks refusal beyond
   the limit and reads the same completion after restoring the clocks.
   Rerun both native clock tests and carry the public checks into the
   independent process campaign.
   The step-result receiver now rechecks continuation authority before
   resuming the handler. Restart, termination or pause can win while an
   older step is running or its proof yields the writer. Compensation
   checks the same control cut before settling a returned failure, so a
   committed pause defers the recorded outcome to resume. The native
   fixtures exercise both cuts and verify no extra compensation attempt.
   Resume pages through the current step and compensation journals and
   shifts only pending deadlines. Queued event payloads stay outside the
   scan and completed step results keep their original bytes.
5. Prove public recovery of an older payload cut (cases 8, 25 and 27).
   The filesystem fixture at `0dbd70d78` restored file and business bytes
   from the older archive in both native image modes under the two-receipt
   limit. At `d6d1b1664`, the combined filesystem conformance passed on
   in-memory storage and RustFS, across both image modes and durability minima,
   including descriptor fencing and the fsync report gate. Repeat older-cut
   recovery on the combined source and pair it with ordinary external KV and
   Blob reads after replacement or deletion. The public KV missing/corrupt
   object test passed in memory in both image modes at `f799ca0c1`. Its RustFS
   repeat stopped at catalog startup or the ordinary large-value write before
   either fault. The older-cut run at `5792841ab` passed the public refusal
   and restored live reads in memory. It then timed out awaiting coverage of
   applied indices 45 and 46. The retained registry selected indices 37 and
   38 respectively. The pending generations had uploaded checkpoint chunks,
   an index and a tail for cuts 39 and 40. Neither had written a root. The
   archive publisher treats missing and corrupt payloads as terminal for that
   registration. The combined run also injected both faults, so restoring
   foreground reads alone could leave its archive owner stopped. Continue to
   capture per-voter publisher status and stages to determine the exact cause.
   The `public-kv-payload-recovery` RustFS suite runs the public refusal and
   positive older-cut tests in independent fleets. The runner checks all six
   image and durability outcomes before crediting both cases.
   The older-cut test covers both image modes and both durability minima,
   replaces the live value and verifies the original allocation after
   collection. It hides only that allocation from the restored row's reader
   and requires a missing-payload refusal before successful readback. The final
   gate needs fresh voters to serve the old cut and collection around live
   readers, pending uploads and other retained cuts.
   The collector now charges an initial retirement against its per-pass
   limit even when the payload is missing. A completed tombstone with no
   bytes leaves that slot available, and a late PUT at its exact allocation
   remains collectible. The isolated collector regression advanced three
   missing allocations with a limit of one per pass and reclaimed the late
   PUT. The archive collector now carries the same retirement limit across
   its indexed payload namespaces. Its regression puts a missing allocation
   first and requires the second namespace's body to remain until the next
   pass. A scan that observes a confirmed pin now rechecks the exact
   ownership record if its payload read sees a missing object. A durable
   retirement means another pass released the allocation after the scan
   began. A missing payload for a live allocation still refuses.
   Archive generation collection returns a limit error before deleting when
   it cannot finish its bounded inventory. An unordered listing can otherwise
   repeat the same live objects and hide later garbage on every pass. The
   retained-root fixture checks that an undersized pass issues no deletes,
   then collects the retired root with a complete inventory and recovers the
   selected root. A focused object-store probe reproduced the incomplete
   success and verified that the revised pass refuses before deletion. An
   inventory exactly at the limit deleted the retired object and kept the
   selected, pending and above-watermark generations. Large archive inventories
   can carry the same provider listing and verified root mark across bounded
   turns. No turn deletes until the listing ends. A registry change between
   turns cannot remove a root from that mark or make a generation above its
   watermark collectible. A new scan can retire roots released during the
   previous inventory. The retained-root fixture checks these boundaries with
   one object per turn. External-payload ownership can also continue across
   bounded turns, with a fixed registry mark for an indexed namespace. The
   collector joins each turn before refunding its operation slot and checks
   current pins by CAS before deletion. The older-cut KV fixture runs collection
   one ownership record at a time before reading the retained bytes. The public
   native and RustFS protocol runs remain due.
   Filesystem collection now uses the persisted inode version and oldest
   truncate cutoff to give both orphan cleanup and discarded ranges a turn.
   The direct SQLite regression reproduced a stalled 64 KiB orphan on the
   previous collector. It passed with the new ordering after reopening the
   database, with a one-chunk budget, a pinned directory chain, fresh
   truncates and a rewrite newer than every retained cutoff. All 17 owning
   filesystem storage tests passed at `a65c9e9b2`. Shared-group maintenance
   and public older-cut qualification remain due.

The shared run still owes the case 21 storage-owner and no-fallback checks,
cases 3 and 22 interrupted callbacks, nested transactions and output gates,
and cases 7, 24 and 30 alarm and cron rediscovery without traffic. Reuse the
process and clock fault schedule where it preserves every family-specific
assertion. The scoped passes leave formal acceptance at 0/32.

Shared alarm installations retain the original deadline and the current
delivery deadline across a claim. Ordinary handlers receive the delivery
deadline, while cron uses the original armed occurrence before its first
checkpoint. A known alarm failure can advance the delivery deadline without
moving the original occurrence. Cron rearming after a rewind keeps the
settled occurrence as its lower bound. The changed private work contract
requires matching voters and a fresh compatible namespace. The retained RF3
alarm fixture now checks the exact original deadline after recovery.

The local follow-up based on `4ce2ba59d` extends the SQL retry driver with
cross-voter bookmark resumption, failed session rollback and cross-database
batch refusal. The in-memory RF3 SQL binding and operator checks also passed
for native HTTP and Axum in both image modes. The Queue fixture checks the
exact outstanding batch member after leadership transfer. Its campaign record
preserves the per-case RustFS prefix and joins failed producer batches to
current-round delivery observations.
The in-memory RF3 Queue rerun passed both image modes with partial batch
redelivery, stale leases, active purge and lost DLQ replies.
The Native and Axum Queue fault drills also passed both RF3 image modes
against real RustFS. They recovered the lost S3 reply across separate Queue
and DLQ groups.
The EventStream fixture compares original encoded events after one bounded inbox
prune and checks that the prior subscription generation cannot acknowledge
the replayed lease. The filesystem fixture distinguishes linked entries,
unfinished reclamation and an open root descriptor before replaying the
quiescent erasure receipt. The four selected native RF3 checks passed for SQL,
Queue, EventStream and filesystem on 2026-12-02. Docker runner evidence remains
outstanding.

Follow-up filesystem coverage rewrites inside a discarded range, checks the
allocated-byte delta after collection and reads through an unlinked open
descriptor. The Workflow compensation drill closes the old callback owner
at a retained RF3 restart. It checks that the successor resumes the pending
attempt without instance traffic, preserves the completed compensation and
refuses cancellation for an earlier instance generation. The first materialized
run passed. The first extent run reached public cancellation but did not reach
the held compensation within its observation deadline. A materialized repeat
also missed that deadline after entering both charge attempts. The status still
reported active work. A later materialized run reached retained restart, then
the fixture timed out before the old installation's persisted callback lease.
The restart observation now follows that original lease bound. The fixture
then passed in both in-memory RF3 image modes, including the stale-generation
cancellation and the non-repeated completed compensation. The namespace
registration test also passed rejection of changed Workflow code against the
retained schema. The compensation drill now attempts startup with a changed
definition while work is pending and requires a typed contract mismatch
before opening the retained voters with their original definition. The revised
drill passed both image modes with in-memory storage and real RustFS.
The native filesystem check also passed with the discarded-range rewrite and
sparse-hole assertions enabled. The in-memory all-voter disk-loss gate passed
both image modes. Its fixture restores a sparse file from the archived SQLite
image before collecting the discarded chunks and checking their allocation and
the remaining bytes. Both image modes also passed against real RustFS.
External payload archive recovery and GC passed both modes with in-memory
storage and real RustFS. The fixture keeps an independent equal-content upload
present while it collects the old allocation.

The primitive voter application now provisions a separate KV target and
exercises ordinary KV bindings through SDK commands, native HTTP and Axum.
Case 26 now has an opt-in inline KV text write identity pinned to the enrolled
incarnation and a Native and Axum lost-reply driver. The first development
run against RustFS passed unmanaged materialized/S3. Managed extent/Quorum
replayed the original result, but the changed-input retry timed out. Three
embedded profiles also timed out on the changed-input retry when the staged
or forwarded refusal carried ambiguity. The ingress now checks that a fresh
receipt read proves the conflicting input before reporting a definite
`CommandConflict`. The rerun passed all four embedded profiles and both
HTTP adapters against real RustFS in all 16 native development runner
deployments. That covers 32 cells across both image modes, namespace modes,
durability minima and occupancies. A separate unmanaged
materialized/Quorum check killed the serving KV leader after losing the
original reply on each HTTP adapter. The successor returned the original
identity and preserved the independently observed value and expiry. One
remaining voter refused strong reads and writes. Retained restarts restored
the original results. The ordinary KV retry driver now runs puts, metadata,
all read types, bulk calls, a continued cursor and a streamed value through
SDK, Native and Axum. It compares the returned data and committed state through
another voter. The first RustFS development campaign passed 13 of 16 deployments
and 39 binding-path cells. Managed materialized/Quorum at occupancy one returned
an ambiguous 504 on an SDK get, and managed materialized/S3 at occupancy two
returned the same status on an SDK list. Both failures occurred before the
retry phase. Unmanaged extent/Quorum at occupancy one returned `NotReady` when
the retry phase requested the KV history for a stateless write. All three
failed profiles passed a repeat with exact SDK command IDs and per-path fault
records. Together the two campaigns have passing development runs for all 16
deployments and all 48 binding-path cells.
The ordinary matrix, the admin revision scenario and the complete runner
`leader` scenario, including standby replacement, remain open.
The dedicated real RustFS revision gate passed both materialized minima and
extent/Quorum. Its extent/S3 profile timed out on the ordinary operator edit
at the other KV namespace before it reached the identified write. The isolated
repeat passed all four profiles within the original deadlines. Pinned inline
reads and operator inspection now format revisions with the same logical history
digest, including the cluster, namespace, cell and incarnation. The revision
unit test and the inline read checks for zero appended mutations and current
archive and quorum proof passed with that change.

For the `leader` driver, the voter fixture now accepts a leadership transfer
guarded by the observed term and current membership revision. The development
launcher can reserve a fourth managed host and use the compiled CLI to admit
its capacity after the initial RF3 groups form. A managed materialized/Quorum
RustFS drill transferred both groups, killed their leader with SIGKILL, observed
new elections and read the original KV value through a survivor. With only one
voter serving, the native strong read and write both refused. A repeat admitted
the standby on its own disk with no attached groups. The retained follower's
first restart refused a reused process identity. The fixture now allocates a
new process generation on each managed boot. A fresh drill used that generation
to restart the killed voter on its retained disk, catch up both groups and read
the original value through the restarted voter. All four daemons shut down
cleanly. A separate follower pause tripped its node lease, so the Docker network
partition and reconnection remain open. The verifier requires the joining
process's start event for a replacement.

The managed fixture now exposes exact fleet reservation and reconciliation
through the operator listener. In the first RustFS replacement drill the
probe group joined the standby, but the secondary KV move stalled because
the aggregate observation on the removed probe member returned `NotFound`.
The fixture now serves per-group observations. The repeated materialized
Quorum drill settled both moves, including an unconfirmed turn reconciled
under the same reservation. Fresh quorum observations on member 4 reported
voters 1, 2 and 4 with no learners or outgoing voters and the original group
incarnations. The joined voter read the original KV value and replayed the
same SDK receipt before and after a retained restart. All four daemons shut
down cleanly. An extent/S3 SQL drill also settled both moves and supplied
quorum membership from the joined voter. The original bookmark resumed with
the same rows after the leader kill and again on the joined voter. The SDK
write replay returned the original S3 receipt and independent inspection
found one operation record and one row. An extent/S3 KV drill cut committed
replies on SDK, Native and Axum before killing the leader. On the joined
voter and after its retained restart, the SDK replay returned the original
receipt. Both HTTP adapters recovered their original write identity, value,
metadata and absolute expiry. Changed input under the original identity
returned `CommandConflict`.

The runner now accepts numbered physical actions from the test's private
mailbox. A native RustFS drill refused an unplanned process identity, killed
the planned leader and a second voter, and observed refusal of strong reads
and writes in the minority. The first recovery attempt waited for one
retained voter to open its ingress while the other voter stayed down. It
missed the node-directory deadline. The repeat launched both retained voters
before waiting for catch-up. It then started the standby through the same
mailbox, replaced both groups' member, and replayed the original receipt
after a controlled joined restart. The Docker path checks container and
network labels, restores the slot's original bridge address, and remeasures
the started voter's effective cgroup limits.

The exact case 14 driver now uses these controls for managed SQL and KV. It
holds successful replies across leader failure, checks minority refusal and
post-election catch-up, and reads the finished replacement membership through
the joined voter before and after restart. Controlled retained starts wait for
the host's rooted ingress before starting the next voter. Group readiness is
checked after the retained voters can reach each other. This keeps concurrent
boot registrations from racing on the fleet catalog revision. The report
verifier now checks each cited execution's Docker journal independently.
The real RustFS trace reproduced a post-restart KV list timeout through an
original voter. The joined leader returned `CommandOriginRefused` because the
standby's startup skipped its configured namespace origin grants. The fixture
now observes each configured peer's current boot and installs the same explicit
grants on the standby, including when it restarts as a joined voter.
The managed materialized/Quorum reruns at `313acc57b` passed all six
case 14 development cells in real RustFS. Both groups caught up and held the
replacement membership through a retained restart. The original voter passed
its forwarded KV list, both families reconciled their exact request identities
through the joined voter, and SQL resumed the original session bookmark. All
four processes joined cleanly in each execution. Constrained Docker evidence
and the other case 14 configurations remain open.

Both managed extent/S3 attempts at that source failed at occupancy one.
KV reached the Axum streamed put and its independent native read exceeded
the original 15-second
binding deadline before fault injection. SQL reached minority operation
refusal after the leader kill, but the fixture reported the pinned read's
shared dispatch deadline as a typed SQL refusal. The fixture now classifies
that source as unresolved. A fresh run is needed with the same deadlines.
The verifier now requires the initial, joined and retained quorum membership
cuts for both group histories, plus the joined process's Docker restart.

The constrained SQL `retry` run at `313acc57b` passed all 16 profiles
and independently verified all 48 SDK, Native HTTP and Axum cells. The
[runner record](primitive-runner.md#constrained-sql-retry-matrix) pins the
retained report and the next constrained SQL leader attempt. That attempt
passed held-child reconciliation after the owner kill. The bridge cut then
expired the second voter's node lease during the minority check. The
corrected pilot uses a retained restart for that voter. A Raft-only
partition, the full SQL leader matrix and constrained KV remain open.

The Docker suspension smoke check froze one owned cgroup, thawed the same
PID, and joined an independently suspended process after cleanup thawed it.
The verifier checked both pairs against the Docker daemon journal. A
two-process Linux probe then applied +2,501 ms, -2,501 ms and zero offsets
through the private mailbox. The selected process kept its PID and monotonic
progress, and its peer observed zero throughout. Both exited cleanly.
The exact primitive driver still needs to exercise durable timers.

The case 30 embedded clock drill injects distinct UTC samples at the caller
and receiver, moves leadership to a voter with an earlier clock, and checks
for autonomous reclamation after a bounded jump across expiry. The initial
fixed-clock controls exceeded signed reply tolerance. A large jump triggered
the node lease self-fence. The bounded-jump variant keeps the default TTL and
lease policy. The first materialized/S3 run timed out on the post-expiry
operator read. The repeat
passed all four in-memory RF3 profiles across both image modes and both
durability minima.

**Prerequisites that block every family:**

1. The [unfinished-invocation owner and outcome](unfinished-invocations.md#increments),
   increments 2 and 3. Dependent retries can resolve a lost child reply while
   the source invocation is live. The local shared effect worker now discovers
   expired parent checkpoints and settles them after child confirmation. Both
   in-memory RF3 Quorum image profiles passed the owner-only binding drill.
   Public `Interrupted` now uses the exact command and receipt proof paths.
   Both in-memory Quorum image modes passed local and forwarded binding
   replay. The in-memory EventStream Ack drill passed all eight image,
   minimum and live/restart profiles. The real RustFS S3 drill missed its
   original activation deadline in three profiles. In the fourth, the parent
   timed out before the committed Ack fault was reached.
2. Startup refusals under load. The primitive voter now retries transient
   first-group startup failures against the configured history within the
   existing provisioning deadline. Campaign verification under load and
   initial catalog provisioning reconciliation remain open. See the runner's
   [development status](primitive-runner.md#development-status).
3. The runner produces the evidence. The first constrained lane passed all 48
   SQL binding `retry` cells at `313acc57b`. Increment 4 still needs constrained
   KV `retry` and SQL/KV `leader` results. Increment 5 carries the same checks
   into the other families. See the [SQL campaign](primitive-runner.md#constrained-sql-retry-matrix).
4. The three P0 native failures, all inside these families: EventStream
   initial activation, Axum SQL managed startup and the loaded public SQL read.

**SQL sessions and KV** (cases 2 and 26, with 22 for nested transactions and
30 for TTL clocks):

- On main:
  - sessions use one primary bookmark through the ordinary binding;
  - KV expiry commits through `kv/raft_expiry.rs`;
  - real RustFS SQL passed 3/3 and KV 2/2 functions at `1b6dfb3f7`.
- Needed: the full public Database, Session and KV binding surface, not
  `CommandContext.sql` stand-ins:
  - batches, migrations and rollback;
  - bookmarks under the binding's read policy;
  - rejection of foreign or stale minimum-version tokens;
  - KV revision conditions, metadata, TTL, bulk operations, list cursors and
    large values, each before and after movement and restart.
- The managed admin driver now observes a lost-reply conditional edit before
  SIGKILL and compares the same history-qualified revision, bytes and expiry
  after replacement and retained restart. The edit uses a value one byte
  beyond the inline limit. The verifier requires its original revision,
  length and digest before the kill and after restart. The driver requires
  conflict on the original condition and checks the current condition with
  expiry removal. With an identified edit it also requires replay of the
  original success and refusal of a changed input under that identity. The
  constrained runtime gate remains open.
- Qualification: runner increment 4.
- Retire `codex/cg17-atomic-kv-expiry`, which main supersedes.

**Filesystem and payload GC** (cases 8, 25 and 27):

- On main: filesystem and payload storage on shared groups pass their scoped
  checkpoints.
- Review the proposed [shared-group filesystem and payload qualification](filesystem-qualification.md)
  before implementing the remaining gates. It covers:
  - the existing filesystem conformance profile on the shared backend;
  - descriptor lifetimes: never persisted or borrowed across leaders or cells;
  - rename and unlink with open handles, offsets, directory cookies, sparse
    chunks and quotas;
  - bounded revision-aware GC;
  - `delete_all` refusing live entries, pins and unfinished reclamation;
  - sync and fsync faults with `NotApplied`, `LocallyCommitted` and `Unknown`
    outcomes.
- Payload GC:
  - keep four kinds distinct: external KV and Blob objects, Blob bytes in SQL,
    SQLite filesystem chunks and provider volumes;
  - inject faults before and after the upload, the reference commit and the
    archive publication;
  - collect against every live image, retained cut, reader, transfer and
    pending upload;
  - restore real bytes from an older cut, and fail closed when content is
    missing.
- The [provider-volume recovery proposal](provider-volume-recovery.md) covers
  the external provider's separate checkpoint and restore contract.

**Queue** (cases 4, 28 and 30; [remaining scope](queue-durable-work.md#qualification-and-remaining-scope)):

- On main:
  - `queue-primitives` passed 12/12 real RustFS configurations: ack, retry,
    DLQ, purge, retention replay and a lost S3 DLQ transfer between groups;
  - transfer payload identity passed 3 cases in 6 configurations.
- The Native and Axum real RustFS drills cover partial batch acknowledgement
  after leadership transfer, refusal of old lease settlement, active purge
  and a lost reply from the independent DLQ group in both image modes. The
  native receipt-retention rerun passed autonomous expiry after purge and
  replay after that expiry.
- Needed for full qualification:
  - the same fault oracles with independent process failure and replacement;
  - fixes for the failed load runs: producer 15's ambiguous expiry and the
    cold DLQ start with an S3 minimum;
  - leases and delays under clock jumps;
  - deployment changes, movement and wake.
- Seed this from `codex/queue-c16-qualification`. It is in a local Codex
  worktree, not on origin, and holds `primitive_compare.py` failed-batch
  evidence, Queue case isolation in `cell_groups.py` and a Queue C16 failure
  record.

**EventStream** (cases 5, 24 and 28; [qualification boundary](event-stream-durable-work.md#qualification-boundary)):

- On main: publication, subscriptions and the outbox run on shared groups.
  Linux passed 11 binding, Consume and Ack functions in 34 configurations; the
  macOS gates still fail.
- A traced real RustFS native replay/pruning run again timed out during initial
  activation. Catalog enrollment consumed 1.965 s of the original 3 s budget.
  The catalog status read was still pending when the deadline elapsed, and
  archive coverage for its next cut arrived afterward. Replay and pruning were
  outside the part of this run that executed. The new retention drill
  exercises a required consumer protecting two expired events, a one-offset
  prune, a typed stale cursor and byte-identical replay of the retained
  event. It uses the SDK to delete and recreate the drained subscription.
  A replayed deletion and an old Ack must leave the new lease unchanged.
  A valid cursor obtained before deletion reads the next event at the
  retained tail. Runtime qualification is pending.
- Needed:
  - initial activation within its 3 s deadline;
  - checkpoint and receipt pruning;
  - delete and recreate;
  - slow consumers and retained-reader GC;
  - name-only selectors and operator catalog routing;
  - grant changes across deployments;
  - stale subscription generations;
  - a reply lost after commit, redelivered with a byte-identical identity.

**Workflow** (cases 6, 23, 29 and 30; [remaining gates](workflow-durability.md#qualification-and-remaining-gates)):

- On main: the lifecycle fixture passes 8 configurations at `c6e9f7e95`,
  covering compensation, retries, streams, voter replacement, and park and
  wake. The new live transfer drill holds compensation until the old
  callback drops and the successor resumes the same attempt. The retained
  variant exercises a changed deployment over the pending compensation.
  The native runs passed both drills at `671db0bc4`. They exercised
  materialized and extent images. Independent-process kills and the
  real-RustFS variants remain open.
- Needed:
  - cancellation and compensation across a leader kill, with stale settlement
    refused;
  - kills before and after a step result is persisted;
  - unknown external steps reconciled or reported unresolved, never rerun
    under a new identity. This needs the unfinished-invocation owner;
  - definition and deployment changes with pending steps;
  - sleeps and retries under clock jumps.

**Cases shared across families:**

- 2, 3, 21 and 22 need a public Storage, SQL and KV run that proves the real
  shared activation, group history and output boundary. Hold a nested
  transaction after its first private write, transfer leadership, and verify
  that no partial state is visible and the old continuation cannot settle.
- 7 needs alarms and cron to preserve the same occurrence identity after
  leader failure, parked wake and retained restart. Cancellation and rearming
  must fence completions from earlier schedule generations.
- 24: after a kill, or park and wake, pending work resumes without client
  traffic.
- 28: every receipt kind keeps its documented retention through pruning,
  expiry, purge, delete and recreate, movement and archive recovery. The kinds
  are command, inbox, queue-transfer, stream-ack and workflow receipts.
- 29: every framework schema is inventoried. Each change either has a
  supported path with pending queues, steps, streams and cleanup, or is refused
  before activation.
- 30 requires separate timer oracles for KV TTL, Queue leases and delay,
  Workflow sleeps and retries, and cron. The test-only Docker image can shift
  an individual voter's wall clock while its monotonic clock advances. The
  runner verifies the offset readback and suspension journal. The KV driver
  checks the original TTL and SDK receipt after a leader transfer, then waits
  for expiry without KV traffic and reads after a backward clock step. The
  Queue driver reads the persisted due times and active lease through the
  signed operator path, then checks autonomous delivery and next-generation
  lease recovery under the original message ID. The constrained KV and Queue
  runs and the Workflow and cron drivers remain open. See the runner's
  [faults](primitive-runner.md#faults).

**Order:**

1. Reproduce the managed extent/S3 KV baseline deadline in the constrained
   runner. Separate enrollment, payload pinning, archive proof and the
   independent read in the retained trace. Complete KV `retry`, then SQL and
   KV `leader` across both groups, including replacement and retained restart.
2. Prove unfinished parent and child identity after a lost child reply and
   owner failure on RustFS. Establish the exact replay or proved `Interrupted`
   outcome before porting provider-step failure to the Workflow driver.
3. Port Queue and then EventStream to their exact runner cases. Reuse the
   before/after-horizon oracle for Queue transfer, inbox and stream-ack receipts.
   Queue must settle each original batch member after lost DLQ replies.
   EventStream must preserve original event bytes and fence stale generations
   after pruning. Keep EventStream's cold activation budget in the gate.
4. Finish the KV revision and clock cases, then reuse the per-voter clock
   schedule for Queue, Workflow and cron. Qualify Workflow cancellation during
   compensation and startup with compatible or refused changes while work is
   pending.
5. Run shared-backend filesystem conformance and the three typed sync outcomes.
   For payload GC, prove that an older retained cut restores its exact bytes
   and that recovery refuses when required content is missing. Cover preserved
   readers, transfers and uploads before proving reclamation.
6. Review the compiled export inventory alongside the driver work. Its 20
   entries still leave 2,795 exports unclassified. Formal admission requires
   passing coverage and scope review on the same source and binaries.

**Open decisions for the user:**

1. Clock faults. Choose whether formal qualification uses the test-only
   voter-image shim or one VM per voter.
2. Queue `max_concurrency`. Shared groups run one callback at a time per
   broker per node. Either build real concurrency, or record that ceiling as
   the supported contract. CG-16 forbids narrowing support without saying so.
3. Deployment changes. For each family, which schema and deployment changes
   are supported, and which are refused before activation (case 29).

### User decisions

- **Workers:**
  - At most three building workstreams run in parallel.
  - Each works in its own worktree and `claude/<name>` branch, and opens its
    own PR.
  - The user merges. Nobody force-pushes: resolve conflicts by merging
    `origin/main`.
  - When the coordinating session cannot start sessions in this checkout,
    workers run as background subagents.
- **Lab runs:**
  - Docker, RustFS and deadline-bound RF3 runs happen on the development Mac,
    one at a time, under the lab lock.
  - Record every failure, never retry it away, and keep original deadlines and
    oracles.
- **Settled:**
  - Streamed responses on shared groups drain before the receipt.
  - Language adapters follow #254's recommendations, with the hybrid of 1,184
    cells.
  - `minimum_durability` on `RaftFleetNamespace` defaults to Quorum. It was
    delivered in #271.
  - Unfinished invocations: the
    [five decisions](unfinished-invocations.md#decisions).
  - Container port sessions: [D1 to D6](container-port-sessions.md#decisions).
- **Still open:**
  - the runner's [decisions for review](primitive-runner.md#decisions-for-review).
    The lab host is effectively decided: the development Mac, serially;
  - the three family-semantics decisions under
    [Full family semantics](#full-family-semantics).

### Operational notes

- **Builds:**
  - Never export `CARGO_*`.
  - rustc 1.98.1 hit an incremental `verify_ich` ICE, so workers built
    non-incrementally.
  - Each worker used its own `--config build.build-dir=...` on the workspace
    volume.
  - Run long builds under `nice -n 10`.
  - If every compile fails in sccache, check the shared server's TMPDIR.
    Another checkout deleted it once, on 2026-12-02.
- **Lab lock:**
  - Take it atomically with `mkdir /Volumes/Workspace/crabbuild-target/cellar-lab.lock`.
  - Write an `owner` file inside it with your name, start time and purpose.
  - Remove the lock after VMs and voters stop.
  - Builds, Clippy and unit tests don't take the lock.
- **RustFS lab:**
  - Keep `COLIMA_HOME` short, because macOS limits Unix socket paths to 104
    bytes.
  - `rustfs.env` is private. Never print or commit it.
- **Capacity:**
  - The host has 12 CPUs and 32 GiB.
  - Swap reached about 97% with three workers running.
  - Other Colima VMs on the host belong to other work. Leave them running.
- **Conflict hotspot:**
  - Every PR that adds a harness suite or a checkpoint edits
    `tools/multi-raft/cell_groups.py`, `test_cell_groups.py` and `progress.md`.
  - To resolve: merge main, keep both checkpoints, take main's harness, then
    re-add the PR's suite to the keep-going, test-profile and show-output
    tuples and to the campaign loops.

### Next P0 work

Follow the [remaining public-adapter sequence](#remaining-work-in-the-users-order).
The receipt owner and public interruption result are prerequisites for the
Docker SQL campaign. Use its verified ledgers before expanding to the language
runner campaign. Run deadline-bound RF3, Docker and RustFS qualification
serially under the shared lab lock, and record formal acceptance when the
corresponding case oracles pass.

### Suggested Claude Code skills

- `diagnose` for RF3, RustFS or Docker campaign failures.
- `tdd` for contract-first increments, such as unfinished invocations
  increment 1 or the fencing split.
- `code-review` at low or medium effort before calling a PR ready. Build the
  evidence map that `AGENTS.md` asks for.
- `simplify` after each increment.
- `writing-guidelines` for design documents, progress checkpoints and PR
  bodies.
- `handoff` at the end of a session.

## Earlier Assets delivery and qualification

Start from updated main `b61c9c84f`: #220 contains shared Assets; #221 contains
the stronger WebSocket durability oracle and its separately scoped passes;
#222 supplies the compiler pin and shared-build instructions. Preserve their
changes instead of reapplying the superseded local WebSocket candidate.

Runtime `16d93a907` passes four actual RustFS Assets configurations and the
unchanged four-profile native rerun. Fleet asset/cache/host/stream regressions
and all four original real Cache profiles pass. Preserve the first native
Post4 miss and the failed original real RPC and EventStream cases. The new
Assets installation/generation and configuration unit tests remain unrun.
The combined real campaign is FAILED; no complete CG-17 case is accepted.
See the [source-specific checkpoint](progress.md#cg-17-deployment-owned-assets).

Next close current-main startup and original S3 completion with exact requests,
all compound calls and unchanged deadlines. Then finish auxiliary/streamed
adapters and full family/lifecycle contracts. Independent Linux-voter, combined
load/crash/reclamation/disk-loss and the required coverage ledger still precede
CG-15/16, default cutover and legacy removal.

## Earlier merged-source reader and public qualification checkpoint

Results and next steps are tracked in
[PR #219](https://github.com/crabbuild/cellar/pull/219), based on main
`e20e951a9`, on branch `codex/cg17-reader-qualification`. After its merge,
continue from updated main.
Main includes #215's leader-co-located WebSocket increment and #216/#217's
before-entry/after-checkpoint refusal classification. They are later than the
runtime qualified below. First run their owning controls, the new WebSocket
unit/RF3 tests and the unchanged original public workloads on a newly built
combined source; the older frozen executable cannot qualify these changes.

The reader repair is merged in [PR #214](https://github.com/crabbuild/cellar/pull/214).
Its qualification uses runtime `11b613525`, starting from main
`d20d5206b`, including merged #210/#213/#212. Immutable SQL readers preserve
typed `NotReady` when their selected authority is invalidated; they discard old
output and need fresh authority inside the original deadline. Command,
cancellation, closed-owner and retired-admission fences remain unchanged.
Do not add retries for genuine fenced `Unavailable` failures.

The owning RF3 controls reproduce the old terminal refusal 4/4 and pass 4/4 on
the rebuilt normal library. The original Cargo/native cohort completes
**7 passed / 4 failed**: six reader/lifecycle tests and four-profile Cache/body
pass; retained EventStream activation, typed RPC, extent SQL operator sequence
15 and all four alarm profiles miss original deadlines. The original RustFS
functions complete **0 passed / 3 failed**. RPC and Cache each pass their
materialized/Quorum profiles; remaining S3 completion and extent startup fail,
and EventStream fails initial activation. Later read/Consume/cold-credit checks
that were not reached receive no credit.
Preserve the extent startup's reported controller/log/inventory close errors;
backend/VM shutdown succeeds separately.

The next implementation boundary is checkpoint preparation/apply and startup
ownership, using the retained original identities and phase trace. Extent/S3's
first two typed calls consume 3,868 ms; the third source checkpoint is captured
but not applied/continued before the outer five-second deadline. Preserve all
three calls, explicit target sync, source/target proofs and physical joins.
Retain `follower_commit_metadata_joins_applied_root_publication` and the
held-work shutdown assertions when optimizing I/O.
Then finish WebSocket ingress-owned sessions across leader movement, polled and
outbound sockets, Axum/JavaScript paths and lifecycle recovery. The [shared Assets owner](progress.md#cg-17-deployment-owned-assets) passes four real RustFS profiles and the unchanged four-profile
native rerun; an earlier native Post4 miss remains retained. Its ownership units
and full ingress/combined lifecycle qualification remain pending. Loader/facet/HTML owners, remaining provider contracts,
complete family semantics and combined recovery coverage also remain required.
CG-15/16, default cutover and legacy removal remain gated.

The locked optimized build and strict affected library/two-target Clippy pass.
The full normal execution target passes 305 tests with zero failures and two
existing ignores (2,795.35 s). The owned RustFS backend/observer/VM stop and
join; exact source, binaries, voter disks and failed logs remain in the
checkout-owned `CG-17-read-authority-20261129-01` bundle. See the
[current checkpoint](progress.md#cg-17-selected-reader-authority) and
[closure priorities](remaining-work.md#cg-17-closure-priorities). No complete
CG-17 case is accepted.

## Earlier discovery and managed qualification checkpoint

That checkpoint used [PR #186](https://github.com/crabbuild/cellar/pull/186),
branch `codex/cg17-event-file-read-deadlines`, including main `7810ead24`.
Runtime `240d6e230` repairs missing outbound node process-view discovery.
One original inspection owns the bounded directory request and validates the
current enrolled boot/engine/process before RPC and response acceptance. Cached
calls stay direct. No membership, application authority or weaker backend is
created. The unchanged owning regression is red on `576ee6d8a` (production
`8c3435a5f`) and green after the repair; the receiver control also passes.

The full managed target on the new source is **FAILED: 34 passed, 6 failed,
15 explicit RustFS ignores**. Preserve all six: cold-router producer quiescence,
extent joint-restart leader wait, seeding-source terminal reconciliation,
replacement survivor/handoff verification, S3 seed lost-settlement reconciliation
and cold-capacity startup/cleanup. Both discovery controls pass within it.
A single unchanged cold-router comparison passes on the older executable in
44.10s; it neither waives the failure nor proves its cause. Keep original request
identities and do not label an ambiguous lifecycle mutation rejected.

`CG-17-outbound-inspection-green-240d6e230-3373` retains exact source/binary/logs,
the separately pinned comparison and all 27 explicitly reported closed failed
roots with a hashed inventory. The earlier red is retained separately. Trace
`group_client/close.rs` quiescence and controller retirement/physical joins before
changing closure behavior; never turn `Unobserved` into success by assumption.
The first failed fixed build executed no tests and receives no pass credit.

Separately, [Linux run 45517688951](https://github.com/crabbuild/cellar/actions/runs/45517688951)
passes **79/79 on `8c3435a5f`**, with portable upload and local custody verification
complete. Both full six-thread libraries pass 1,444 tests with two existing
ignores each; Container passes 48. All selected original EventStream,
Container/Sandbox, Queue C2/C4 and other primitive functions pass unchanged.
Bundle `CG-17-linux-current-8c3435a5f-3361` verifies the full source, all 3,612
required source-manifest inputs, 13 ARM64 executables, images and closed fixture files.
RustFS server objects and provider volumes are not exported by this runner.
It does not qualify new discovery code, independent voters or the full release.
Prior Mac original-deadline failures remain recorded.

Independent `ba4c8ab98` campaign `3351` passes 7/8 daemon configurations and both
actual fenced SQL all-voter-disk-loss drills. Extent maintenance resume remains
unconfirmed at its original 20s limit. Its daemon disks were lost when the VM
cleared guest `/tmp`; host logs and DR named volumes survive. The single unchanged
`3358` replay fails all three reached configurations (five not reached); its nine
mounted disks from three closed directories are exported before VM stop in
`closed-daemon-guest-disks-3359.tar.gz`. A separate scope correction preserves the
original retention report while fixing its misleading eight-directory label.
This is one physical host and a SQL S3 cut, not all-primitive/provider-volume DR.

The current-source [Linux follow-up](https://github.com/crabbuild/cellar/actions/runs/45537504606)
was dispatched for `240d6e230`: the original 79 selections plus both discovery
controls and the full serial managed target (82 selections total). It is not
yet qualified. The 15 opt-in managed RustFS cases remain separate, and a later
Linux pass cannot waive the recorded Mac managed failures.

The next priorities are the six managed failures and original-ID maintenance
reconciliation, then a current-source combined Linux/managed-RustFS/load/crash/
disk-loss matrix and complete provider/session contracts. The checked-in plan's
acceptance counts are unchanged. Default cutover and legacy removal remain gated.
See [the source-scoped checkpoint](progress.md#cg-17-cold-node-discovery-and-retained-linux-qualification)
for full failed cases, artifacts and qualification limits. The locked build,
strict all-feature/all-target Cellar/Container Clippy, formatting, layout,
dependency and documentation checks pass; the managed gate remains failed.

## Earlier EventStream and bounded file-read checkpoint

Earlier runtime `d393aa447`, following merged #184,
passes the requested original EventStream and S3 Container/Sandbox file-read
checks. Its full real campaign is still **FAILED, 12/13 functions**: materialized
S3 Sandbox Create9 and extent S3 DestroyJob8 expire at five seconds. All four
Container profiles and both Quorum Sandbox lifecycles pass. Keep those exact
failed S3 operations as the next priority; do not restart from the now-passing
file-read or EventStream diagnosis.

Two full six-thread Cellar library runs pass 1,434 tests each with zero failures
and two existing ignores. Container library passes 38/38; execution controller
passes 21/21; query, scheduling and park selections pass 16 checks. All original
source-proof refusal, S3 floor, Delete-input restoration, Start-output and actual
process-fencing controls pass. Current-source isolated Linux qualification is
still building at this checkpoint; older Linux passes do not qualify this source.

The implementation uses fresh-authority retries for transient EventStream
readers, one proven activation/inspection turn for bounded file operations,
combined controller reservation/submission debt, authenticated Event-only idle
Quorum coalescing and bounded streamed WAL verification. The WAL budget regression
is red before the optimization; all 17 integrity/extent/disposable checks pass
afterward. Every frame and prefix check remains. The park fixture joins pumps
before runtime shutdown and still reports every cleanup error. The recovery daemon
fixture declares Axum and passes strict all-feature checking.

Checksummed backend journals retain completed physical outcomes for Create9
and DestroyJob8. They do
not timestamp the entire public response path or prove its exclusive latency
cause. Never replay either mutation or clear its ambiguity from provider absence.
Use `profile_rustfs_native_sandbox_recovery` to measure target input proof,
physical work and parent S3 completion with the same oracles; retain failures
and rerun the original function after a production change.

The native and real bundles, inventory hashes and verified second copies are
listed in [progress](progress.md#cg-17-eventstream-and-bounded-file-read-follow-up).
The actual Docker/RustFS run retained all original 3s/5s requests, 3s maintenance
and 60s restoration limits on the 4-CPU/8-GiB owned VM; another VM was co-resident.
The first startup-only connection-close failure is retained, followed by a
same-30s-budget readiness retry. The owned VM is stopped and joined, with objects
and disks preserved. Evidence JSON stays outside the PR.

Full CG-17 acceptance and independent Linux-voter/load/disk-loss qualification
remain open. Default cutover and legacy removal remain gated.

## Earlier Outbox and merged-source qualification checkpoint

Merged [PR #184](https://github.com/crabbuild/cellar/pull/184) used
`codex/cg17-request-deadlines`. Runtime `10fb1775d` includes main `2a37acf6a`
(#185); the documentation conflict is resolved. The Outbox implementation now
proves its work claim, retry reservation and exact binding intent together
before dispatch, avoiding a claim-only Raft checkpoint. Mandatory source proof,
final output proof, operation identity and uncertain outcomes are unchanged.

The owning public RF3 control fails at the intended assertion before the
production fix and passes afterward. Current native and real RustFS controls
pass Quorum/S3 materialized-source profiles, including source archive refusal,
autonomous exactly-once recovery and unchanged destination records after replay
of the original Emit receipt. The test observer's unrelated-directory-sync race
has a separate failing-then-passing regression; it now observes only successful
sync of the exact image handle.

Both current full library runs pass 1,428 tests / zero failures / two existing
ignores with six threads. Locked build, strict all-feature/all-target
Cellar/container Clippy, formatting, layout, docs and native dependencies pass.
The selected native campaign passes 7/10 gates; its three failures are original
EventStream Consume in native, repeat and Axum at three seconds. Main #185's
two public Queue successor regressions and both archive controls pass.

The five-function real RustFS campaign remains **FAILED: 2/5 complete functions**.
Outbox and held-background foreground progress pass. EventStream Consume fails.
Container recovery passes 3/4 profiles; materialized S3 `docker-a Read5` fails
its original five seconds. Sandbox recovery passes both complete Quorum
profiles; materialized S3 `FileRead2` and extent S3 `Read5` fail. The latter
reads `/workspace/once` after original lost-Exec receipt visibility; it is not
status or another execution. Both current S3 Sandbox profiles consult original
receipts before failing. Preserve intentional lost-response cuts separately
from these unexpected deadlines. Requested-minimum and all refusal/output-fault
functions still require current-source combined qualification.

Evidence: `CG-17-outbox-merged-native-10fb1775d-3165` and
`CG-17-submission-seal-merged-outbox-10fb1775d-3159`, with verified second
copies, exact frozen binaries/source and retained failures. Earlier Outbox red,
observer red and pre-main185 RustFS bundles remain separate and verified.
A missing frozen artifact directory was recovered against original SHA-256
values; two attempted library repeats never executed and are recorded as such.
Both qualification labs are stopped; owned work has joined. RF3 remains
host-native in one process with a four-CPU/eight-GiB Docker VM and one-CPU/two-GiB
RustFS, not independent Linux-voter qualification.

The immediate implementation priorities are EventStream's target ACK/source
continuation critical path and S3 file-read proof/reconciliation costs. Do not
return cached ACK success, remove a needed source proof or bypass uncertain
mutator reconciliation. Then qualify the complete primitive API/recovery matrix
and independent Linux/load/crash/disk-loss paths. Default cutover, legacy removal
and CG-17's 32 full acceptance cases remain gated. Task acceptance counts are
unchanged. See [the source-scoped results](progress.md#cg-17-outbox-proof-and-main-185-qualification).

## Earlier archive and request qualification checkpoint

Continue [PR #184](https://github.com/crabbuild/cellar/pull/184) on
`codex/cg17-request-deadlines`, based on main `49828ff6b` (#183/#182). Frozen
runtime `a763e2f92` preserves the background archive interval after a quiet
completion. Its controller regression fails on production-equivalent
`df396e194` in 2.019 seconds and passes both forms after the fix: a Quorum apply
stays coalesced, then a new S3 write obtains real proof within five seconds
despite the 60-second background interval. Limits and same-group serialization
are unchanged.

All six native archive controls pass. Both full library runs use six threads
and pass 1,420 tests / zero failures / two existing ignores. Locked builds,
strict all-feature/all-target Cellar/container Clippy, formatting, layout,
dependencies and docs pass. Earlier failed library runs remain retained with
their original sources; the current full gate is green.

Ordinary EventStream still fails both original three-second Consume replays.
Retained serving-image files contain terminal ACK receipts and checkpoint 2 on
all three voters, but that inspection does not establish the persisted selector
or commit/response timing. Trace those boundaries; preserve the source proof
and the original ambiguous outcome.

The current real RustFS campaign is **FAILED: 3/8 complete functions and 16/22
Docker/Sandbox configuration markers**. Both Quorum Sandbox recovery/cleanup
profiles pass, as do all four Sandbox source-proof refusals and both Delete
input-proof profiles. Remaining failures are materialized S3 Container
`docker-b Destroy4`, materialized Quorum `Destroy2` after archive restoration,
materialized S3 Sandbox `FileWrite`, extent S3 retained receipt recovery,
requested-minimum `Create1`, and the required Start-output fault cut. Keep failed
functions failed; do not substitute earlier or isolated passing profiles.

Current evidence is `CG-17-quiet-archive-current-native-a763e2f92-3120` and
`CG-17-submission-seal-quiet-archive-fixed-a763e2f92-3116`, including 90 RustFS
roots and verified second copies. The fresh VM witness records 4 CPUs/8 GiB,
with RustFS limited to 1 CPU/2 GiB. RF3 voters are host-native in one process;
independent Linux/load/disk-loss qualification remains open. All owned lab work
stopped and joined; objects, voter data and independent controller journals stay
retained. See [exact results and source boundaries](progress.md#cg-17-quiet-archive-cadence-and-merged-source-qualification).

Next repair the ordinary EventStream and S3 completion paths. Audit repeated
checkpoint and verification costs before optimizing; fresh-object verification,
same-cell pending-output fencing and source/target durability cannot be relaxed.
Then complete primitive/recovery contracts and run the combined Linux/load/crash/
disk-loss matrix. Default cutover, legacy removal and CG-17's 32 full acceptance
cases remain gated; task acceptance counts are unchanged.

## Earlier SDK reply authority and managed recovery checkpoint

Merged PR #182 was based on main `0f3b18e79` after #181/#167.
Runtime `37d53e781` validates source authority after
each owned SDK poll and when a completed queued reply reaches its application.
The public cached-cell regression reproduces the old cross-invocation escape
and passes both image forms after the fix. Preserve original deadlines,
identity, receipts and ambiguity; a refused reply never authorizes replay.

The full library passes 1,417 tests / two existing ignores. Current native
filesystem, alarms and Queue functions pass both forms. Workflow fails extent
`create/delete-held` after large-stream operations at its three-second binding
deadline. Public EventStream Consume fails its original three-second deadline;
the separate full traced replay passes and does not clear that failure.

The seven affected real-RustFS Docker/Sandbox functions finish **FAILED:
5/7 functions, 19/22 configuration markers**. All four Container recovery and
all eight source-proof refusal profiles pass. Both Quorum Sandbox lifecycles
pass. Remaining unexpected five-second failures are materialized S3 `Create9`,
extent S3 `DestroyJob8`, and materialized interrupted `Delete2`. Requested-S3
cleanup custody and Start output/Ready recovery pass both forms.

Managed Workflow S3 voter replacement, durable streams, completed-step
non-replay, public park/wake and retained restart pass both image forms.
Follow-up `bf5056b33` changes only fixture retention; its unchanged drill also
passes and retains all eight closed voter directories. This is host-native RF3
with a standby and one Workflow group. Full independent Linux, multi-primitive
and zero-quorum qualification remains open.

Runtime `37d53e781` passes strict all-target/all-feature host/container Clippy,
formatting, layout, docs and native dependencies. The retention follow-up
passes its locked build, strict affected-target Clippy and formatting.
All owned runtimes and labs stop and join. Current evidence has verified second
copies; see [exact pins and custody](progress.md#cg-17-sdk-replies-retain-original-invocation-authority).

Next resolve the exact request deadlines, complete primitive API/callback and
session/provider coverage, then execute the combined managed transitions,
Linux load/crash/disk-loss and fresh-incarnation recovery matrix. CG-16 default
cutover and legacy removal remain gated. Task counts and acceptance requirements
are unchanged.

## Archive retirement baseline before SDK reply fencing

Earlier PR #182 was based on main `0f3b18e79` after merged #181 and #167.
Runtime `0adc0eb8d` preserves verification
cohorts, reuse/capacity handling and physical proof custody while adding one
bounded quiet-retirement lane. All owned test processes and the RustFS VM have
stopped and joined.

Baseline `0adc0eb8d` checks pass: optimized build, 1,411 library tests / two existing
ignores, strict all-target/all-feature Clippy, 76 runner tests, formatting, layout,
docs and native dependencies. Four real archive functions pass both images.
Native archive controls finish 53 pass / one fail / 45 ignored; original remote
enrollment still fails before the retained-S3 precondition, natively and on
RustFS. Preserve that distinction from a public deadline overrun.

Canonical Docker/Sandbox qualification is **FAILED: 6/10 functions, 18/25
markers**. Both extent Container and both Quorum Sandbox lifecycles pass.
Failures remain materialized Quorum Container Read5, materialized S3 Write2,
materialized S3 Sandbox DestroyJob8, extent S3 Start1, both requested-S3 initial
Start1 calls and extent S3 explicit Ready confirmation. All eight source-proof
refusal profiles and both interrupted-Delete profiles pass. Separate trace
successes do not clear these failures.

The archive-cut correction at `bd238f365` selects the exact parent group keys,
including extent deltas without unchanged scope bytes. All five owning tests and
six actual Docker/RustFS proof configurations pass. Production remains identical
to `0adc0eb8d`; ordinary deadline failures remain open.

The stopped native baseline has 25 passing functions, two EventStream failures
and 135 unrun functions. All 22 storage persistence/crash functions pass; the
unchanged independent Axum KV replacement passes after an explicitly uncredited
interruption. Diagnose extent-mode `Counter:event-sink Read6` returning ambiguous
`Execution(Refused(Unavailable))` after recovery and public Consume HTTP 503 with
an ambiguous ingress deadline. The diagnostic only captures the original Read
error before private execution maps its refusal; no retry/budget/identity/proof
rule changes. On `1b6dfb3f7` the exact read/outbox replay passes in 145.319s;
production is unchanged, so the earlier refusal is not considered fixed. The
activation/Consume deadline reproduces in 56.497s, after two child responses
return and source checkpoints complete. All three failed voter disks are sealed
in `CG-17-event-activation-1b6dfb3f7-2981`. Select a production repair only from a
causal owning regression.

The canonical real-RustFS public SQL suite now passes 3/3 functions and KV passes
2/2 at `1b6dfb3f7`. Native SDK/actual CLI and Axum, both images, SQL interrupted
binding recovery, large KV payloads, conditions/expiry, retained restart, archive
outage and quorum refusal retain their original assertions and budgets. Evidence
`CG-17-public-sql-kv-1b6dfb3f7-2979` has 6,145 verified files plus a verified
second copy. SQL's original wrapper fails only during final script packaging,
after the runner and shutdown succeed; its explicit repair changes no result.
These host-native results remain separate from the Linux campaign.

The public SQL/KV daemon now passes **4/4 independent Linux configurations** on
`41e68a7bf`: both image forms and Quorum/S3 namespace minima. Three voter
containers each enforce one CPU / 3 GiB with separate ext4-backed retained disks;
real RustFS enforces one CPU / 2 GiB. The independent oracle covers SDK/compiled
CLI, native/Axum daemon handlers, four logical cells in two groups, SQL rollback,
KV, renewed startup leases, retained restart, leader SIGKILL, archive-write
refusal/restoration, minority write/protected-read refusal and joined shutdown.
Source, original deadlines, IDs and budgets stay frozen. One VM does not prove
independent physical failure domains or the remaining primitive/release gates.

Evidence `CG-17-linux-sql-kv-sealed-41e68a7bf-2991` retains source/image and four
guest directories with 2,632 regular files in hash-verified archives, plus a
verified second copy. All owned processes and VMs are stopped. The new lab is
`cellar-multi-raft-x7`, Colima home
`/Volumes/Workspace/crabbuild-target/l2987`; its objects and disks remain retained.
Preserve its frozen image and evidence before any later build. The original
waiting orchestration parent was held only for post-run custody, then resumed
its unmodified joined cleanup; no test process or original deadline was paused.

Evidence `CG-17-archive-cut-baseline-bd238f365-2969` has 7,370 verified files,
17 available native roots, all six explicitly retained failed EventStream voter
roots, separate RustFS proof results, three frozen executables/full source and a
verified second copy. The earlier source-specific evidence remains separately
sealed. See the [current checkpoint](progress.md#cg-17-independent-publication-during-archive-retirement).

Next close native EventStream and Container/Sandbox deadline/refusal failures,
the remote enrollment boundary and current-source SQL/Queue service gates.
The basic independent Linux SQL/KV gate is green. Then close ordinary public
Storage and inventory acceptance, all
primitive public/recovery contracts, managed transitions and independent
Linux-voter/load/crash/disk-loss qualification. All 32 full cases remain required.
CG-16 cutover and legacy removal follow the complete release gates. Preserve
source IDs, typed ambiguity, original minima and request/recovery budgets.

## Previous shared Sandbox and completion delivery

Merged [PR #181](https://github.com/crabbuild/cellar/pull/181) used branch
`codex/cg17-container-expiry-recovery` and main `a85ab6f6c`.
PR #180 is merged. Runtime **`b16b64036`** adds high-level shared Sandbox Ready
batching after verified child completion. Source input proof, child receipt and
final source output proof remain mandatory; explicit `confirm_ready`, `reserve`,
Fleet and Delete keep their existing checkpoints.

The new actual-Docker/RustFS regression fails at its intended extra-Ready-wait
assertion in both modes on old production `ebbaf48d8`. Both modes pass the whole
unchanged oracle in the final `b16b64036` canonical run: public final success
and explicit confirmation remain S3 gated, then receipt-only recovery returns
the original allocation without business/provider replay.

**Canonical qualification remains FAILED: 8/10 functions, 19/25 markers.** Three
physical safety cases, all eight source-proof refusal profiles, both requested-S3
retirement-floor profiles, both interrupted-Delete/restart/restore profiles and
both new Start output-proof profiles pass. Materialized Quorum Container and
Sandbox each pass their complete lifecycle/recovery oracle.

The six remaining ordinary failures are Container materialized S3 `docker-a
Write2`, extent Quorum `docker-b Destroy4`, extent S3 `docker-a Write2`; Sandbox
materialized/extent S3 Start1 after physical Create and extent Quorum `FileList4`.
Keep original IDs, typed ambiguity, minima and 5s/3s/60s budgets. Earlier current-
source controls also fail before the new regression boundary and are retained.
The unchanged extent/S3 trace spends about 1.6s in parent archive verification
versus 0.1s in the baseline, leaving only about 0.3s after child input proof.
Next distinguish network/verification I/O, blocking-domain admission and owner
churn at that exact span; no exclusive cause or general latency cure is proven.
Do not repeat broad timing campaigns without another causal implementation.

The backend expiry seal and concurrent receipt-read behavior from `78ddac563`
remain. Earlier 38 Container/19 execution-controller unit passes stay pinned to
that source. Current locked optimized build, strict affected Clippy, 44 runner
checks, format/layout/dependency/docs pass. The expanded runner keeps all old
cases and adds the two-mode Start output proof test.

Evidence **`CG-17-start-output-rustfs-b16b64036-2904`** has 6,278 verified files,
91 current retained roots, frozen source/executable, separate causal red and
initial/timing failures, and a verified second copy. The owned 4-CPU/8-GiB VM is
stopped/joined; RustFS objects/volumes remain retained at 1 CPU/2 GiB. RF3 shares
one macOS process, one SQL worker per voter. No independent-voter/load/volume-DR
claim is made. See [results](progress.md#cg-17-sandbox-start-output-proof) and
[priorities](remaining-work.md#primitive-delivery-priority).

All 32 full CG-17 cases remain required and unaccepted. Full public acceptance
drivers, API/feature/recovery ledgers, ordinary application execution, interactive
APIs, ports, HTTP/WebSocket and provider volumes remain unfinished. CG-13/15/16,
independent constrained voters, load, disk-loss/volume recovery and cutover stay
open. Preserve the separate 800ms admission, post-restart named S3 `Relay7` and
historical post-reclamation failures. The generated index retains its existing
credit; the full plan validator still lacks historical CG-01 evidence.

## Previous durable controller delivery

PR #174 is merged in main `5ae2b21f4`. Continue on
`codex/cg17-durable-execution-controller`, based directly on that main.
Runtime `66afc02f4` adds the durable `ExecutionController`, not a default/native
Container adapter. It persists high-water ownership, original operation
identities/deadlines/results and permanent revocations. New identities are pinned
to provider configuration. Old unknown mutations survive fresh incarnations and
block new mutations; reconciliation settles their original history. Startup
reasserts provider fencing. Missing/corrupt/incompatible state refuses admission.

All **14 controller tests, 26 provider units and seven ordinary provider
regressions pass**; strict affected Clippy, formatting and repository checks pass.
The two causal deadline/debt reds, failed setup controls and their source remain.
Evidence `CG-17-controller-core-66afc02f4-2107` retains four executables, 14 roots
and a verified 222-file second copy. Tests use trusted metadata and controlled
provider state; no Raft quorum, authenticated transport, independent process
crash or new RustFS result is claimed. See the
[current checkpoint](progress.md#current-integration-checkpoint) and
[controller contract](../../../../crates/cellar-container/controller.md).

**Next deliver the normal native Container/sandbox request path.** Wire the
host-selected controller through an owned async prologue/request-bound transport;
old Contexts cannot borrow newer global grants. Complete restored lifecycle
receipt lookup and safe receipt reclamation before claiming a complete controller
integration. Use actual infrastructure revocation, independent controller/provider
faults and real RustFS/volume recovery after deleting all voter disks. Then finish
WebSockets and all public primitive/feature/clock/retention/lifecycle ledgers.
Prior Fleet3/5 and S3 Read/Delete failures remain open. Preserve failed roots,
original IDs, proof requirements and budgets. Formal acceptance remains
**13/17 tasks, 147/195 cases, CG-17 0/32**; catalog 18 entries/305 symbols is partial.

## Previous public provider-session delivery

Latest `origin/main` `76a440139` is merged at `0cee7536f`. Its new LTX reload
regression passes independent cold restore after a paused final upload;
26 library units, seven native provider functions, strict affected Clippy and
formatting pass on that merge. Provider/shared-group sources are unchanged.
Evidence `CG-17-provider-main-0cee7536f-2089` has four frozen executables and a
verified backup. The shared-provider native/RustFS result below stays pinned to
`6836d6a6c`; the full combined release gate remains open.

Runtime `6836d6a6c` passes the exact guard held by ordinary named
`Session::execute(Start/Destroy/Reconcile)` into `ProviderSession::execute_admitted`.
`BindingLifecycleGuard::fence_execution` retains it without another lock or a
new invocation authority. The adapter preserves its entry proof, deadline,
Quorum/S3 minimum and input/result checks. Data/stream calls stay concurrent.
Shared-group maintenance declines busy lifecycle admission before any claim
proof; private SQL rolls back and durable obligations remain discoverable.
Foreground and ordinary Fleet waits retain their existing behavior.

Three native profiles pass all 12 image/minimum configurations. The actual named
Start path passes all four real RustFS/Docker configurations with independent
resource-removal/image/limit checks. Public Create keeps exactly three versions,
including entry proof; direct journal Create keeps two. The 26 library unit tests, seven native provider tests, locked builds, strict
affected Clippy and repository checks pass. Final archive
refusal, original receipt-only recovery and lost accepted-delete cleanup do not
replay business/provider work. No full primitive family is accepted from this slice.

Evidence `CG-17-provider-contention-6836d6a6c-2085/record.json` retains
48 voter roots, five executables, source and observations,
with a verified backup. The earlier `f4091702e` real version-count failure retains
its original stopped Docker resource/disks/executable; no original call was
retried. The output-label setup error and interrupted compile also remain.
Owned lab runtimes are stopped. Linux16/54 is still source-pinned to `4f87197ec`.
Earlier Fleet3/5 and S3 Read/Delete failures remain open.

**Next implement normal native Container/sandbox and durable controller recovery.**
Use an async owned prologue or equivalent no-I/O initialization, request-bound
transport and full logical history. Old Contexts cannot borrow newer global
grants. Independent controllers must persist high-water/unknown operations,
authenticate every request and permanently revoke old histories before admitting
fresh incarnations. Finish WebSockets and the full API/feature/lifecycle matrix.
Preserve the two Fleet failure roots before diagnosis; keep original IDs/budgets.
RF3 shares one host process, and the volatile controller survives voter restart;
independent voter/controller faults and provider-volume recovery are unqualified.
Inventory remains partial at 18 entries/281 symbols. Formal acceptance is still
**13/17 tasks, 147/195 cases, CG-17 0/32**; CG-01 custody remains missing.
See [progress](progress.md#current-integration-checkpoint) for exact boundaries.

## Previous prepared-provider delivery

Merged PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `4f87197ec`
delivers Raft-only `BindingJournal::prepare_exchange`, sharing exact existing CAS
validation. This synchronous return is local preparation. Execution fencing must
prove intent and claim before provider I/O; final observation and result share
the output proof. Existing durable `compare_exchange` is unchanged. Native/Fleet
refuses preparation before mutation. Create uses two committed versions rather
than four, with original IDs, five-second budgets and required proofs.

Latest `origin/main` `f117a017f` is merged. Runtime/test/tool files match the
qualified `4f87197ec` source byte for byte; only documentation/task-action notes
differ. Requirements, dependencies and status are unchanged.

Native provider gates pass six functions/24 configurations. Real macOS/RustFS/
Docker cleanup passes four configurations, including actual archive-write refusal
and original receipt-only recovery without callback replay. Combined constrained
Linux/RustFS passes 16 functions/54 configurations. Owning/library/contracts pass
53, ordinary native provider tests seven. **Fleet is 3/5**: accepted-create
successor closes before cleanup and retained restart stops with
`NodeLeaseMismatch`. The earlier outage failure is not causally resolved by
passing instrumented controls. Its roots now survive; the other two failed
fixtures still remove roots and need equivalent retention before diagnosis.

Evidence `CG-17-provider-preparation-4f87197ec-2050/record.json` retains
179 native/Fleet and 60 Linux roots, frozen executables, archives, independent
Docker/file proofs and every failed control,
with a second verified backup. The real `4dac6b498` Create deadline and proper
`abe55e325` four-version red remain. The initial backend-503 setup ran no business
request. All owned runtimes are stopped, with volumes/objects and the stopped
failed trace resource retained. Linux executable SHA-256:
`0f6e21583d4167628d7155b9cab45a490e600ee6571a3784466103911adb8e50`.

**Next deliver normal Container/sandbox adapters and finish failure recovery.**
First forward ordinary named ProviderSession lifecycle admission to its fenced
backend without re-locking; the direct-journal fixture does not cover that path.
Preserve failed accepted-create/restart roots, original lease/request budgets and
safe refusal. Do not replace uncertain operations or hide failures with broad
reruns. Native Container needs an async activation prologue, request-bound fenced
transport and full logical history; old Contexts must not borrow newer global
grants. Qualify durable independent controller high-water recovery, authenticated
per-operation admission and permanent old-history revocation before fresh-history
DR. Finish WebSockets and every public primitive/provider/feature/lifecycle ledger,
including the older macOS S3 Read/Delete paths. A Raft-only API's per-backend
supported/refused behavior also belongs in the complete independent ledger.

RF3 shares one Linux process (3 CPU/4 GiB, zero swap, ext4); RustFS 1 CPU/2 GiB
in the same VM. The volatile controller survives voter restart. Independent voter/
controller failures and provider volume recovery remain unqualified. Formal
acceptance stays **13/17 tasks, 147/195 cases, CG-17 0/32**; partial catalogue is
18 entries/280 symbols. Historical CG-01 custody still blocks whole-plan validation.
See [progress](progress.md#current-integration-checkpoint) for controls and limits.

## Previous fenced-maintenance delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `ac296178f`
delivers `Supervision::register_fenced`, schema-bound controller selection and
`ExecutionGrant::refresh`. Framework cleanup retains original lifecycle admission
through exact Quorum/S3 proof, controller fencing, backend I/O and settlement.
Fencing refusal cannot fall back to a direct backend. Original invocation and
combined attempt budgets remain. Only provider reconciliation declines a busy
writer before enqueueing; EventCatalog and other callbacks keep queued dependency
admission, and authority is refreshed after reservation.

The Linux/RustFS campaign passes 16 fixed functions and 54 configurations,
including actual Docker cleanup after an accepted DELETE reply is lost, retained
restart without business construction and no repeated DELETE. Owning/library/
contract tests pass 53; ordinary native provider tests pass seven. **Fleet is
4/5**, failing provider-outage cleanup's original 15-second notification wait.
**Current macOS/RustFS cleanup fails after 1/4 complete:** materialized/S3 Create
sequence 1 expires ambiguous; both extent configurations are unrun. Preserve the
original IDs; do not repeat broad timing runs or extend deadlines to hide failures.
The old `de7210c20` new-cleanup pass 4/4 and current Linux pass do not waive them.

Evidence `CG-17-fenced-maintenance-ac296178f-2021/record.json` retains 54 native
and 60 Linux voter roots, 15 frozen executables, seven source archives, Docker
observations/file proofs and failed controls, with a second verified backup.
The failed S3 Docker resource is independently stopped/retained. The pre-existing
Fleet fixture deletes its failed temporary directory; raw failure/executable
survive but that root does not. The owned Linux/RustFS/VM runtimes are stopped,
with volumes and objects retained. Linux executable SHA-256:
`db2f142d56c7c6c6300d26c17affe83f1b086ae7483a6fec42e4d044487e7737`.

**Next priorities:** diagnose the Fleet failure with preserved task/wake deadlines,
stage/counter observations and failed-root retention, and close the original S3
Create/Read/Delete expiry paths without changing IDs, budgets or proofs. Then
integrate normal native Container/sandbox operations: async activation prologue,
request-bound provider transport and full logical history. Never let an old
Context borrow a globally replaced grant. Qualify durable independent controller
recovery, authenticated per-operation fences and permanent old-history revocation
before fresh-history DR. Finish WebSockets and the entire primitive/provider/
feature/lifecycle/fault/recovery matrix.

RF3 still shares one Linux process/container (three CPUs/4 GiB, zero swap, ext4);
RustFS has one CPU/2 GiB in the same VM. The volatile fixture controller survives
voter restart; independent voter/controller faults are not qualified. Existing
native Docker storage remains ephemeral. Formal acceptance stays **13/17 tasks,
147/195 cases, CG-17 0/32**. Inventory is partial at 18 entries/279 symbols;
historical CG-01 custody still blocks complete plan validation. See the
[current checkpoint](progress.md#current-integration-checkpoint).


## Previous execution-claim delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `2ad84151f`
adds durable provider execution claims and an explicit fencing-authority API.
The claim sequence survives with the cell image, advances on group/term or
binding-checkpoint changes and never compares terms from different groups. The
API consumes and retains the original binding's lifecycle guard, proves the
original Quorum/S3 minimum before controller I/O and preserves uncertain outcomes.

The combined Linux/RustFS gate passes all fifteen fixed functions and fifty
image/minimum/fault configurations. Native protocol and macOS/RustFS/Docker gates
each pass four configurations. The real Docker oracle proves old/new executor
non-overlap, stale-token refusal and public-command file effects; independent
reads verify actual file contents. Twelve owning SQL tests, 26 container unit
tests and twelve existing provider/Fleet functions pass, as do locked builds,
strict affected Clippy and format checks.

RF3 shares one Linux process/container capped at three CPUs/4 GiB, swap zero,
with ext4 disks; RustFS has one CPU/2 GiB in the same six-CPU/12-GiB VM. The Linux
executable SHA-256 is
`590cc0a0ff53467550e6f59adba2b6290d226189d23a0d4e1ccc735bb031786b`.
Evidence `CG-17-provider-execution-2ad84151f-1991/record.json` retains 24 native and
48 Linux voter roots, six frozen executables, source archives and failed build
controls, with a second verified backup. All owned runtimes are stopped and
volumes/objects remain. Previous evidence is not superseded.

**Next deliver normal adapters.** There is no default production fencing
authority. The fixture controller has volatile state and survives voter restart;
it does not qualify controller crashes/partitions or durable high-water recovery.
Normal native Container, sandbox and managed provider cleanup do not yet use the
new API. Cleanup already owns a lifecycle guard: integrate fencing in the
framework controller and pass a verified claim to the backend; never reacquire
that guard inside a maintenance backend. Native Container also needs an owned
async activation prologue and request-bound transport with full logical history;
never let an old context borrow a newly installed global grant. Fresh-history DR
must permanently revoke old provider execution before accepting a new history.

Then finish WebSockets and every public primitive/provider/feature/lifecycle
ledger, independent voter faults, archive reclamation and fenced disk-loss
recovery. Earlier macOS S3 supervision failures and missing historical CG-01
custody remain open. Formal acceptance stays 13/17 tasks, 147/195 cases and CG-17
0/32. Inventory remains partial at 18 entries/272 symbols. See the
[current checkpoint](progress.md#current-integration-checkpoint).

## Previous shared provider and binding integration

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Merged runtime
`9254e2be9` passes all fourteen fixed Linux/RustFS binding/provider functions and
46 image/minimum/fault configurations. This integrates the binding-settlement
chain through `f04c72b0c` with shared supervision, constructor-independent cleanup,
resumable lifecycle waits and exact unchanged checkpoint reuse. The first effect,
new mutations and fresh invocations keep their own required proofs; public
Storage sync is unchanged. Provider identity and complete policies bind schema.

Actual runtime limits: RF3 in one Linux process/container at three CPUs/4 GiB,
swap zero, ext4 voter disks; RustFS one CPU/2 GiB in the same six-CPU/12-GiB VM.
The frozen executable SHA-256 is
`9e58082f491bd7bd5dc1b702448b305a16e05a729c830a22da4fa8dfc04ba617`.
Evidence is `CG-17-provider-supervision-9254e2be9-1962/record.json`. Source,
executables, all failed controls and voter data are retained outside the Cargo
target with a second backup. Owned Linux/RustFS/VM runtimes are stopped; named
volumes remain. The earlier separate `5b3cd177e` pass is retained as history.

At `be4657f87`, sixteen native RF3 configurations, four macOS/RustFS provider-proof
configurations, twelve owning units and twelve ordinary provider/Fleet functions
pass. The macOS/RustFS supervision whole function remains failed: retained-restart
reconciliation or original Delete expiry. Preserve both failures, earlier Read/
Delete controls and their original IDs. Linux passes do not identify the macOS
cause. Strict affected Clippy passes; candidate format/layout/dependency/docs,
33 runner and 13 coverage-validator checks pass and the index matches tasks.

Next implement real provider execution fencing and native Container/sandbox
adapters, WebSocket ownership/reconnect/output gates, and complete the public
API/feature/lifecycle/fault matrix. Failing business construction is covered;
completely removed classes/redeployment and clock transitions remain required.
Do not interpret native Docker's network-isolation fence as execution fencing,
or invent persistence for its documented ephemeral disk. Other providers retain
their declared volume contracts. All 32 formal CG-17 entrypoints remain required:
13/17 tasks and 147/195 cases accepted, CG-17 0/32. The inventory is partial at
18 entries/257 symbols. See the [current checkpoint](progress.md#current-integration-checkpoint).

## Previous provider journal delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `feb22476c`
connects declared protected provider journals and exact local invocation authority
to the existing shared-group checkpoint path. Quorum/S3 proof, original deadlines,
record identity and post-await fencing remain. Constructor/stale handles,
undeclared or changed configurations, application SQL/clear and premature resource
generation replacement refuse. Native Container, SandboxCatalog and supervised
maintenance stay closed until their shared adapters exist.

Five actual functions pass: declaration validation, canonical native journal
qualification, the same native workload with a 1-KiB input cap, canonical RustFS
qualification and the existing ordinary Fleet journal/recovery regression. The
shared workloads cover 12 RF3 configurations across both image forms and minima.
Locked build, strict affected library/public-test Clippy and repository checks
pass. Baseline `c6162aad6` refuses the first journal operation after enrollment.
Initial green controls retain their failures: the new fixture incorrectly
expected a completed receipt after an unfinished S3 checkpoint. The corrected
oracle requires typed uncertainty and no provider poll, preserves the original
ID and never reruns the application body. Original formal gates and budgets do
not change.

This is journal/local proof qualification; the fixture does not execute a real
provider. Next close exact-command autonomous binding settlement and compound S3
parent proofs, then real provider fencing/reconciliation, supervisor/sandbox and
WebSocket adapters and the full public primitive/lifecycle matrix. Do not borrow
passes from a separately qualified recovery source before integrated testing.
All 32 CG-17 cases remain mandatory: 13/17 tasks, 147/195 cases and 0/32 formal
entry points accepted. The generated index is current; inventory remains partial
at 18 entries/244 symbols and historical CG-01 evidence remains incomplete.

Evidence: `CG-17-provider-journals-feb22476c-1889/record.json`, with earlier failed
controls, source archives, frozen binaries and retained disks. The owned RustFS
backend/VM are stopped with objects retained. RustFS uses one CPU/2 GiB; native
in-process RF3 does not qualify independent Linux voter limits. See the
[current checkpoint](progress.md#current-integration-checkpoint).

## Previous registry and retirement delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `8fa46e7f1`
overlaps fresh bounded identity/state reads and combines confirmed predecessor
retirement with the next required durable intent. Quiet and shutdown cleanup
still persist. Failed pre-intent work leaves idempotently replayable debt;
allocation, publication and head-selection barriers remain. All physical checks,
quotas, original deadlines and final parent proofs remain.

Both owning regressions fail before their changes and pass native/real RustFS in
both image modes. The held journal barrier refuses early allocation; failed chunk
writes recover the exact reservation and pass a cold byte audit. Twenty selected
archive/controller functions, the locked build and strict affected Clippy pass.
This does not qualify process-kill, power-loss or the complete primitive matrix.

The original named-binding gates remain **FAILED, 2/4 on each backend**. Native
S3 sources fail sequence 1 in both images; RustFS materialized/S3 fails sequence
1 and extent/S3 sequence 3. Both Quorum sources pass. Earlier registry-only RustFS
passes 3/4 but fails extent/S3 sequence 7 after retained restart. Its full trace
and the focused extent I/O/stack diagnostic also fail. No deadline fix or exclusive
latency cause is established. Preserve original unknown IDs and failed disks.

Next deliver exact maintenance-command recovery/settlement and compound final
parent proofs, then Consume/Ack and managed startup/cleanup. Do not repeat broad
timing runs without a causal implementation change. Finish complete family,
provider, feature and lifecycle cases with actual per-API ledgers. All 32 CG-17
cases remain mandatory; acceptance stays 13/17 tasks, 147/195 cases and 0/32 formal
entry points. The generated index is current; inventory and historical CG-01
custody remain incomplete.

Evidence: `CG-17-registry-retirement-8fa46e7f1-1865/record.json`. The separately
owned RustFS backend/VM are stopped after qualification with objects retained;
old lab objects remain unavailable. RustFS has one CPU/2 GiB; native in-process
RF3 does not qualify independent Linux voter limits. See the
[current checkpoint](progress.md#current-integration-checkpoint).

## Previous upload and reservation delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `85901c941`
overlaps two conditional checkpoint creates and their exact GET confirmations
within the existing workspace. It also derives an upload ticket from the durable
reservation intent instead of fsyncing the derived ticket again. Publication,
head-selection and retirement barriers remain. Error/cancellation joins, exact
generation retry, all remote digests and independent physical recovery remain.

The two owning red regressions reproduce. Create-window native/RustFS controls
pass in both image modes, including lost responses, refusals and cancellation;
15 archive functions pass at pipeline source `0d2de06bb`. At final runtime
`85901c941`, the new native and RustFS reservation checks pass both images:
actual failed chunk writes, durable intent reload, same-ticket recovery, successor
publication and cold byte verification. This does not qualify process-kill or
power-loss recovery. All six selected RustFS controller functions pass. Locked
builds, strict affected Clippy and repository checks pass.

The original RustFS named-binding gate remains **FAILED, 2/4 pass**: Quorum
sources pass; materialized/S3 sequence 1 and extent/S3 sequence 3 expire. Older
comparison `784df7f3a` passes 3/4 on the same new lab; pipeline-only passes 2/4.
Test-only `8c7b0acba` traces the unchanged full fixture and passes 1/4, with
materialized/S3, extent/Quorum and extent/S3 sequence 1 failures. It shows two
source checkpoints taking about 1.4–1.5 seconds each before child dispatch, plus
enrollment and child settlement. No timing or stability fix is established.

Next deliver a causal improvement to the whole compound source-publication and
child/final-parent settlement path. Preserve every original deadline, quota,
unknown identity and proof. Then close autonomous recovery/sealing, EventStream
Ack and managed cold startup/cleanup before the full family/provider/feature/
lifecycle matrix. All 32 CG-17 cases remain required. Acceptance stays 13/17
tasks, 147/195 cases and 0/32 formal CG-17 entry points; inventory and historical
CG-01 custody remain incomplete.

Evidence `CG-17-upload-reservation-85901c941-1835/record.json` retains both reds,
three original comparisons, the separate trace, sources, binaries and disks.
The new owned RustFS lab is stopped with its volume retained; old lab objects
remain unavailable. RustFS is constrained to one CPU/2 GiB; the voters share a
native process and do not qualify independent Linux voter limits. A foreign
native test was observed before the final public run and left untouched, with
no exclusive causal attribution. See the
[current checkpoint](progress.md#current-integration-checkpoint).

## Previous bounded-checkpoint delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `4eb298a85`
adds a bounded two-chunk download window within the unchanged archive workspace.
All remote digests and ordered physical receiver checks remain. The owning red
baseline reproduces serialization; native/RustFS overlap, error joins, admission
and unchanged-serving-state controls pass. Test-only `784df7f3a` adds a full-case
EventStream publication trace and changes no production code or original oracle.

Build, strict affected-target Clippy and 11 archive checks pass. Current selected
functions are **FAILED, 16/20 pass**. Complete S3-source reads pass all 16 native/
RustFS configurations. Queue native/Axum transfer identity passes all four image/
ingress configurations. The fault case instead fails starting its fresh retention
cluster (`Transport(Timeout)`, closed-resource cleanup errors). Native named
bindings pass 4/4; RustFS passes Quorum sources but fails materialized/S3 sequence 7
after restart and extent/S3 sequence 1. Native EventStream extent Consume still
fails after Ack submission. Its unchanged instrumented case later passes; that
is not a fix. Materialized live recovery passes 3/4; the S3 checkpoint path fails
source enrollment before recovery. Preserve unknown identities and original gates.

The extent live-recovery preflight did not run: the owned RustFS profile/VM
folders, Docker context and endpoint became absent. No owned stop/delete command
occurred during that interval. Cause/time are unknown. Old S3 objects cannot be
verified or claimed retained. Raw voter disks, logs, frozen binaries and source
archives remain on the workspace volume. Restore a separately identified owned
lab; do not silently reuse its old identity or convert this interruption to a pass.

Next priorities: compound S3 binding/enrollment completion, Ack target settlement,
managed cold startup and joined cleanup, then complete recovery and family/public/
provider/feature/lifecycle qualification. Recovery/sealing implementations already
exist; distinguish their unqualified paths from missing implementations. Do not
repeat broad timing campaigns without a causal regression. Keep all 32 formal
cases and independent coverage requirements. Evidence:
`CG-17-bounded-checkpoint-4eb298a85-1805/record.json`. Acceptance remains 13/17 tasks,
147/195 cases and 0/32 formal CG-17 entry points; historical CG-01 custody is missing.
See the [current checkpoint](progress.md#current-integration-checkpoint).

## Previous S3-source and Queue integration

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Combined runtime
`4fd16eca3` contains typed, evictable physical S3 source-read custody and the Queue
payload-fingerprint/typed-refusal stack resolved over `376eec61c`. The Queue core
matches separately qualified `3500e49c5`; the combined qualification is distinct.

Build, 40 owning units, three Fleet/schema tests, strict library/two-target
Clippy, format, 30 harness tests and 13 coverage-validator tests pass. Selected
public functions are **FAILED, 9/11 pass**. Complete native source reuse passes
all eight configurations; the RustFS materialized parent misses its original
five-second deadline. Directed eviction passes both images on both backends,
and all 24 unchanged initial-read/bookkeeping guards pass. Queue native replay
and the original S3 fault case pass both images; Axum materialized passes and
extent fails archive readiness before restart. Queue is **5/6 configurations**.

Do not weaken the failing gates or interpret late local apply as S3 output.
Foreign load is recorded. A post-timeout readiness snapshot is insufficient to
infer a leader-selection bug or exclusive timing cause. Next instrument the
actual verification/admission/retirement path and qualify in the controlled Linux
profile, then close binding/Consume/Ack and cold activation. Finish autonomous
interrupted calls, safe sequence sealing and every primitive/provider/feature/
lifecycle gate. Queue's internal schema/op-digest cutover requires matching
binaries and fresh compatible roots/namespaces; format markers remain 1.

Evidence `CG-17-queue-source-4fd16eca3-1785/record.json` links the source-read
predecessor with 21 failed roots/1,054 files/nine executables. All current failures
are retained. Owned backend/VM are stopped; objects remain. Formal acceptance
stays 13/17 tasks, 147/195 cases and 0/32 CG-17 entry points. Historical CG-01
custody remains missing. See the [current checkpoint](progress.md#current-integration-checkpoint).
Executor state: `.cellar/cg17-payload-01/cg17-queue-integration-state-1775.json`.

## Previous binding reconciliation correctness delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `31ac1dec4`
retains original typed enrollment identity/ambiguity and separate typed name-lookup
failure in stateless ingress, stateful bindings, resource genesis and broker
preparation. Local context is exposed as
`sdk::CellBindingEnrollmentReconciliationError`. No lookup refusal authorizes
mutation replay. The original proofs, deadlines, quotas and oracles are unchanged.

Canonical build, 37 owning units, strict Cellar library/test Clippy, format/layout
and initial docs/dependency checks pass. The public campaign is **FAILED, 1/8 whole
functions**. Native named bindings pass all four configurations with restart.
Both native EventStream variants and both basic RustFS variants fail Consume.
RustFS named bindings pass only materialized/Quorum; stronger-target-S3 native/Axum
cases fail initial materialized activation. Foreign compilation load is recorded;
these are functional observations, not clean-machine timing or release evidence.
Public EventStream does not reach the final quorum-refusal oracle on this source.

Next implement original-budget S3 completion on actual cold-activation and
Consume/Ack critical paths, then autonomous interrupted binding settlement and all
remaining primitive/provider/feature/lifecycle drivers. A source-S3 read proof
must originate from physical verification and bind exact history/version/fence;
never widen the Quorum boolean or retain a one-slot verifier across target I/O.
The fresh stronger-target-S3 failure has a Quorum Counter source, so investigate
Ack/archive work independently. Do not repeat broad campaigns without a causal
feature/regression. All 32 formal cases remain mandatory.

Evidence `CG-17-enrollment-reconciliation-31ac1dec4-1760/record.json` retains 39
baseline/fix voter roots, four frozen binaries and source/log backups. The rejected
zero-selector driver attempt remains unrun; its original snapshot is retained.
Owned runtime/backend/VM are stopped; foreign user processes are untouched.
Inventory stays partial (18 entries/223 symbols); full historical validation still
lacks CG-01 evidence. Acceptance stays 13/17 tasks, 147/195 cases and 0/32 formal
CG-17 entry points. See the [current checkpoint](progress.md#current-integration-checkpoint).
Executor state: `.cellar/cg17-payload-01/enrollment-reconciliation-state-1756.json`.

## Previous settled-catalog activation delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime `f899e5d35`
adds a private settled-catalog query: pending state releases its SQL selection
and parks the same invocation for exact-cell progress, then obtains fresh quorum.
Successful settled state still needs current authorization and full independent
S3 coverage. Deadlines, attempt budgets and ambiguity rules remain unchanged.
All 27 selected activation/RPC/authority tests pass.

Native public publication/subscriptions/outbox and retained activation each pass
both image modes. Real RustFS public materialized mode passes the full case;
extent activation fails. Real RustFS retained activation and native/real-RustFS
Axum initial materialized activations fail; their extents are unrun. Combined
qualification is **FAILED, 5/12 configurations**. The earlier full public RPC/Event
cohort, including named source-S3 retained sequence 7, remains to be requalified.

Next deliver cold catalog/source/final S3 proof completion within the original
activation budget. Investigate exact-base read-only S3 source proofs with real
retained coverage and correct dirty/rebase/history/epoch invalidation; never
relabel the Quorum clean-source flag. Then complete autonomous interrupted
binding recovery, all families/provider/feature/lifecycle coverage and every
planned entry point. Do not narrow the 32-case scope or weaken uncertainty.

Evidence `CG-17-event-catalog-ready-f899e5d35-1744/record.json` retains twelve failed
roots/487 files and two frozen executables; earlier controls remain retained.
The no-manifest idle-archive experiment `49a3bc96b` failed its new test's incorrect
no-bootstrap-cut assumption and was withdrawn. Its source/logs, three failed
roots/49 files and binaries remain in the separate withdrawn record. Runtime
source is restored exactly to `f899e5d35`. Owned runtime/backend/VM are stopped.

All 32 CG-17 cases and remaining CG-13/15/16 gates remain mandatory. Counts stay
13/17 tasks, 147/195 cases; the generated implementation index remains current.
See the [current checkpoint](progress.md#current-integration-checkpoint).
Executor state: `.cellar/cg17-payload-01/event-catalog-ready-state-1741.json`.

## Previous streamed-KV correctness delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Production
`bb09d155c` captures the Raft KV operation deadline before input/encoding and
carries it through publication and commit. Pending/ready input expires and its
source is released; submitted RPCs keep typed identities/ambiguity. The public
input baseline `fd3da1c99` fails both forms before the fix. No wire/schema change.

Stream intake/publication passes native 2/2 and real RustFS 2/2; Fleet passes
2/2. Full public KV passes native 2/2 and RustFS **1/2**. RustFS extent passes
SDK/CLI including 25-MiB values; materialized CLI put fails publication with
`CellGroupPayloadError::DeadlineExceeded`, including an abandoned object PUT.
The exact upload/verification phase is unproven. Next build the short real
RustFS materialized CLI loop and measure those stages before changing runtime.
Keep original budgets and verify bytes before installing references.

Reduced outage/restart variants pass both native images with zero payload
admissions after denial. The old full native restoration failure does not
reproduce on current source; no exclusive fix is established. Earlier scalar
S3/Consume and SQL restart/lease failures remain required work. All 32 cases,
actual family/provider/feature/lifecycle drivers and ledgers remain mandatory;
counts stay 13/17 tasks, 147/195 cases. Evidence
`CG-17-kv-stream-bb09d155c-1683/record.json` remains FAILED. Failed disks and
frozen binaries are retained; owned runtime/backend/VM are stopped.
Executor state: `.cellar/cg17-payload-01/kv-stream-budget-state-1679.json`.

## Previous KV revision correctness delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Production
`34e16afa8` binds conditional revision tokens to complete logical history after
an authenticated operator regression proves the old cross-cell match. This is
a schema-bound hard format-1 cutover requiring matching definitions and fresh
compatible KV namespaces; Fleet decimal revisions remain unchanged.

Native revision scope passes 4/4. Test-only stage source `e76598cfd` passes
native 4/4 and real RustFS 4/4 with both images and Quorum/S3 minima, leader
transfer and retained restart. Fleet conformance/validation passes 2/2.
**Full public KV remains failed, 3/4:** native extent's first large read after
payload restoration and retained restart has ambiguous ingress sequence 50.
Earlier uninstrumented RustFS materialized/S3 has ambiguous sequence 4; extents
were not reached. The traced pass does not establish a deadline fix or waive
that control. Preserve the original identities and budgets.

Evidence `CG-17-kv-history-e76598cfd-1662/record.json` remains FAILED. New failed
disks, frozen binaries and original logs are retained; owned runtime/backend/VM
are stopped. Next construct the short owning outage/restart loop and isolate
S3 publication versus ingress sequence settlement versus readiness using the
existing phase traces. Change runtime only against a causal regression.
Then close startup/lease failures and complete real family/provider/feature and
recovery ledgers. All 32 cases remain; counts stay 13/17 tasks, 147/195 cases.
Executor state: `.cellar/cg17-payload-01/kv-history-state-1647.json`.

## Previous SQL failure correctness delivery

Reuse PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime
`2da96dcd6` preserves local typed SQL binding failures, including original child
or creation identity, target history and ambiguity. Native value/error tests
pass 5/5; public SQL passes 2/2 with its byte-identical failing baseline retained
at `76c66c7c1`. SQL errors use constructors; wire family/message fields remain.
Build, affected strict Clippy, formatting and layout pass.

**Recovery qualification failed:** native RF3 7/8, real RustFS 2/8. Native
extent/Quorum/SQL-error restart observes `NodeLeaseExpired` during its stop phase;
do not infer the expiry's cause or time from that observation alone. RustFS has
four group-startup transport timeouts, one `NotReady` and one ambiguous enrollment
deadline. Preserve all 21 failed voter disks, original unknown identities and
five-second budgets. Audit 1638 also verifies the three original Consume disks
and five frozen executables. Runtime/formatter/compiler owners are stopped;
backend objects remain. See the [current checkpoint](progress.md#current-integration-checkpoint).

Next isolate the actual startup/lease/restart failures with an owning causal
regression, close original Consume/source-S3 settlement, and deliver complete
family drivers/ledgers. Full SQL/KV, Queue/EventStream, durable time/Workflow,
filesystem/payload, WebSocket/provider and combined recovery remain required.
All 32 cases/dependencies remain; acceptance stays **13/17 tasks, 147/195 cases**.
Current executor state is `.cellar/cg17-payload-01/sql-binding-errors-state-1622.json`.
No repeated broad matrix or changed deadline can substitute for a causal fix.

## Previous basic SQL/KV daemon delivery

Reuse open PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime
`b9f9ddf87`, daemon qualification `f4db9e450`, includes main `2f083f148`.
**All four constrained Linux/RustFS basic SQL/KV profiles pass**: both images and
Quorum/S3 minimum, two RF3 groups/four cells, normal SDK/native/Axum application
paths, compiled CLI onboarding, rollback, restart, leader SIGKILL/rejoin,
archive-write denial/restoration, minority refusal and physical join. Native
materialized/Quorum also passes at `cbad925e6`; Linux lifecycle gates pass both
images at `88acf48ce`. Production CLI bytes are identical across later fixture
fixes. Explicit managed-origin grants and lease progress during held Raft startup
are delivered. See [current evidence and limits](progress.md#current-integration-checkpoint).

**CG-17 is not closed.** Original Consume/source-S3 deadlines and unknown
identities remain open. None of the 32 planned acceptance entry-point functions
exists in the declared test target; implement real family drivers and complete
API/configuration/ledger evidence, not aliases of focused helpers. Next finish
source settlement/recovery, full SQL/KV/stream bindings, Queue, durable time and
Workflow, then storage/payload/WebSocket/provider/feature and combined recovery.
All 32 cases/dependencies remain; counts stay **13/17 tasks, 147/195 cases**.
Historical CG-01 evidence and older custody gaps are not waived or repaired.

Current resources are joined/stopped with data retained. Audits
`.cellar/cg17-payload-01/daemon-primitives-custody-1596.json` and
`daemon-primitives-linux-custody-1608.json` retain the new failed controls and
frozen executables. Current executor state is `daemon-primitives-state-1546.json`;
1606 is the successful four-profile Linux campaign. SDK deadlines remain 15
seconds here; HTTP transport slack is 20. Original three/five-second cases are
unchanged. This campaign covers archive PUT denial with catalog/leases available,
NativeDaemon hosting and fresh stateless retry values; full backend outage,
external Axum hosting and complete family/release qualification remain open.

## Previous primitive phase and RustFS qualification delivery

Reuse open PR [#174](https://github.com/crabbuild/cellar/pull/174). Runtime
`db35703e9` includes main `2f083f148`. Bounded S3 coalescing and terminal guard
release remain. Optional `cellar::raft::binding` / `cellar::raft::checkpoint`
tracing records parent/ordinal/child and source checkpoint phases without payloads,
extra disabled clocks or per-cell owners. Temporary prints are removed; private
refs preserve traced `754b62aca` and `366dc4c96`, absent from publication ancestry.

**All 24 owning native/RustFS configurations pass on this source:** both image
forms, coalescing release/expiry and checkpoint capacity/deadline/cancellation/
joined close. Earlier cancellation did not reproduce; no exclusive fix or timing
stability is established. **Original public 1538 is FAILED, 0/3 selectors**:
native, Axum and RustFS Consume parent 2 stays ambiguous. Traced target histories
are known, completed children resume their source writer promptly, and remaining
time spans required source checkpoints, target execution and parent settlement.
An Axum run fails after private binding completion; that is not a parent receipt.
The [current checkpoint](progress.md#current-integration-checkpoint) pins all
results. Separately pinned `5425b30c5` named RustFS S3-source sequences 1 still
fail; Quorum passes. Explicit activation/read and target-S3 SQL/KV remain open.

Next implement/exercise ordinary primitive paths through the existing constrained
Linux daemon harness (`tools/multi-raft/daemon.py`, `daemon.Dockerfile` and
`native_raft_daemon.rs`), alongside closing original Consume/source-S3 failures
under unchanged budgets. Independent-voter qualification is required by the plan;
a different-profile pass cannot erase Mac failures. Then complete independent
SQL/KV minima, Queue/autonomous work, alarms/cron, Workflow and remaining
filesystem/payload/provider/WebSocket plus combined lifecycle/recovery coverage.
All 32 cases and dependencies remain mandatory; acceptance stays **13/17 tasks,
147/195 cases**. Historical CG-01 evidence is still missing.

All owned handles are joined; RustFS/VM are stopped with objects retained. Audit
`.cellar/cg17-payload-01/primitive-phases-owned-integrity-1541.json` verifies 697
failed node directories, 30 new ones and six frozen executable copies for this
campaign. Historical custody gaps remain. Locked build, strict Clippy and
repository/source checks pass. Independent compilation is recorded; no isolated
latency, full-family or independent-voter release claim is made. Ignored
`source-cancellation-state-1524.json` records ownership and exact next actions.

## Previous disposable-scratch delivery

Latest main `16c45b266` is included; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `af127fc3f` creates
disposable materialized command directories without ancestor fsync. Each open
rebuilds SQLite/WAL/capture state from an independently authoritative image.
Absolute-path bounds and exclusive locks remain; immutable image/log/root barriers
and extent workspace inventory durability retain their contracts. Bounded physical
apply and shared progress-lane join custody remain delivered.

**28 controls pass**, including real RustFS. The denied scratch-directory sync
regression fails published-runtime baseline `f5bc74137` and passes final source
with its exact helper. It checks pre-commit invisibility, actual quorum commit,
scratch deletion and exact receipt replay with one callback. Image/manifest failure
refusal, cancellation, recovery, checkpoint pressure, S3 fences and reclamation/
restart pass. Strict Clippy and repository checks pass.

**Complete original public 899 is FAILED, 6/16.** SDK source proof and retained
binding histories pass native/RustFS, registration/Fleet pass. All eight EventStream
and both Queue load selections fail. Ordinary native Consume **2** succeeds before
retained materialized activation fails. Native Axum completes its materialized
lifecycle before failing initial extent activation. RustFS ordinary/Axum Consume
parent **2** remains ambiguous; other paths fail activation. Both Queue cases now
expire in an unlabelled empty/drain wait; no 528-message marker establishes which
drain phase completed. All 30 failed disks remain. Preserve earlier uncertain
identities in historical records; current native Consume is not a new ambiguity.

Next deliver retained/extent/target-S3 activation and exact RustFS Consume/source
settlement, then Queue work discovery/drain and autonomous interrupted bindings/
safe unused-sequence sealing. Attribute the unlabelled drain before selecting a
scheduler/archive fix. Finish every remaining primitive adapter and the combined
lifecycle/recovery matrix before CG-13/15/16 cutover. Do not infer unused sequences
from missing selected receipts or convert a timeout into known non-commit.

Use ignored `.cellar/cg17-payload-01/scratch-directory-aggregate-907.json` for frozen
records. Cumulative telemetry 910 is per host startup with new sources after
restart; it cannot attribute one command's cost. Controls have empty compiler
boundaries; public postflight observes independent `tikv-cursor-refusal` compilation.
No exclusive cause, speedup or timing-stability claim is added. RF3 voters share a
process/separate workspace disks; RustFS1CPU2GiB/VM are stopped, objects retained.
Counts stay **13/17 tasks, 147/195 cases**, with full primitive/release coverage and
historical CG-01 evidence still open. See [progress](progress.md#current-integration-checkpoint)
and [priorities](remaining-work.md#primitive-delivery-priority).

## Previous physical-apply progress delivery

Latest main `16c45b266` is included; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `4322aaf6f` separates
bounded physical image/manifest preparation from the SQL callback worker. The
original independent apply byte/item bank and controller concurrency remain.
One shared lane lease survives physical work; one queued progress entry admits
submit/finish while file I/O is pending. Result delivery follows actual join;
shutdown joins before retiring SQL owners. Durable publication and complete-prefix
acknowledgment remain mandatory.

**27 controls pass**, including real RustFS and the one-worker gate in both image
forms. The exact helper fails baseline `58d0dc062` and passes final source. Baseline
physical apply matches published `7c366ef53`; unrelated temporary probes make it
diagnostic only. Initial safety 871 exposed error delivery before join retirement;
current source fixes it without changing assertions. Cancellation/error cleanup,
recovery, checkpoint pressure, S3 output/read fences and reclamation/restart pass.
Strict Clippy and repository checks pass.

**Full original public 878 is FAILED, 6/16.** SDK source proof and retained binding
histories pass native/RustFS, registration/Fleet pass. All eight EventStream and
both Queue load selections fail. Preserve Consume parent **2**, native Queue
producer **11** and RustFS Queue producer **18**. Neither load has a 528-message
completion marker; all 30 failed voter disks remain.

Disposable-copy inspection 887 uses normal log resume and selected-root physical
recovery with a frozen same-format reader. Voter 4's selected source has completed
Fetch child **2** (phase 3), with matching target receipt; the other two selected
sources have no binding intents. No Ack intent appears in these selected roots.
This is shutdown state, not deadline, live-quorum or complete-log outcome proof.
Original disk hashes remain unchanged. Do not infer an unused sequence from absence.

Next close catalog/broker readiness and exact Consume/source-parent settlement,
then Queue production/drain under original budgets. Continue autonomous interrupted
bindings/safe sequence sealing and the remaining primitive/lifecycle/recovery matrix
before CG-13/15/16 cutover. Prior Ack **3** observations are historical, not current
878 observations. Do not retarget ambiguous identities.

Use ignored `.cellar/cg17-payload-01/apply-worker-aggregate-884.json` for frozen
records and hashes. Both control/public compiler boundaries are empty. Voters share
one process/separate workspace disks; RustFS1CPU2GiB and its VM are stopped, objects
retained. Counts stay **13/17 tasks, 147/195 cases**; full primitive and independent
voter release acceptance remain open, with historical CG-01 evidence still missing.
See [progress](progress.md#current-integration-checkpoint) and
[priorities](remaining-work.md#primitive-delivery-priority).

## Previous S3 output progress delivery

Latest main `16c45b266` is included; reuse PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `ee69e0ce5`, qualified
at `9f767cce`, uses the bounded certified per-cell authority for already committed
S3 outputs. Every pending entry must be this leader's exact durable mutation for
another cell. Same-cell/control/inherited/unknown entries block. The selected
version covers the exact receipt, own root publication remains contiguous, and
current birth/route, live term and actual archive coverage still gate output.

**21 owning/control selections and 191 units pass.** Eight progress configurations
cover native/RustFS, both images and fresh/replay responses during a real held
manifest-directory sync. Four same-cell configurations retain refusal. Baseline
`d6d89f3e` fails the positive oracle. The common test body is unchanged. Initial
808's two `LostStableState` setup failures came from catalog objects reused across
fresh disks; `9f767cce` isolates replay prefixes. Final 812 replaces scoped
acceptance; earlier failed records and the baseline disk remain. Locked build,
strict library/all-test Clippy, formatting, layout, dependency and docs/index
checks pass; final follow-up contains formatting and documentation only.

**Affected public 809 is FAILED, 4/6.** SDK source proof and interrupted-binding
retained recovery pass native/RustFS. Both target-S3 EventStream paths fail initial
activation at node 0; all six voter disks remain. This selection does not replace
prior full public 787, FAILED **6/16**, with all eight EventStream and both Queue
loads failed. Preserve prior Queue producer **21/native**, **25/RustFS** and
Consume outer **2** ambiguous identities. Full primitive/cutover remains open.

Diagnostic 800 uses normal physical selected-root restoration on complete copies
of 787's native activation disks: all three catalogs are active revision one with
no intents at shutdown. It proves no deadline timing or live serving authority;
original bytes are unchanged. Initial empty-name reader attempts are excluded.
Prior 768 proves exact child Ack **3** exists at shutdown while parent **2** is
prepared/sealing; do not retarget it or treat matching phase-zero work as unused.

Next finish catalog/broker readiness and exact source Ack/final-parent settlement,
then Queue production/drain within original budgets. Finish autonomous interrupted
bindings/safe sequence sealing and the remaining primitive/lifecycle/recovery
matrix before CG-13/15/16 release cutover. Do not substitute isolated passes or
unchanged repeated public campaigns for those feature gates.

Use ignored `.cellar/cg17-payload-01/output-progress-aggregate-820.json` for exact
pins and frozen records. RustFS/VM are stopped, objects and failed disks retained.
Controls/public compiler boundary snapshots are empty. RF3 voters share one
process/separate workspace disks; RustFS1CPU2GiB is below independent-voter release
scope. Counts stay **13/17 tasks, 147/195 cases**; index current, historical CG-01
evidence missing. See [progress](progress.md#current-integration-checkpoint) and
[priorities](remaining-work.md#primitive-delivery-priority).

## Previous retained metadata delivery

Latest main `16c45b266` is included; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Qualified runtime `0a6fb57b67`
lets internal event metadata use an applied local enrollment after verified
namespace routing. It grants only a history locator; the actual query still needs
fresh quorum and independent target S3 proof. Missing local records, public name
discovery and absence keep ordinary quorum cuts. Source proof, schema/history,
membership and serving fences remain. No task/cache/format/deadline/quota is added.
Commit/root batching and `LinearizableAfter` remain delivered.

**43 integration selections and 190 units pass.** New native/real-RustFS regressions
pass both images, checking retained cold-route selection, fresh destination reads,
public name absence and refusal without quorum. Election setup is settled before
the cost oracle. The byte-identical baseline fixture fails the redundant name-cut
predicate in native materialized mode; it does not reach extents. Current controls
cover physical sync, membership/follower/restart, reads/receipts, preparation and
archive safety. Strict library/all-test Clippy, locked build and repository checks
pass. Diagnostic 726 localizes a materialized inbox restart failure to history
discovery before SQL; it is not proof of 719's extent outbox cause. Probes are gone.

**Complete original public cohort 735 is FAILED, 7/16.** Only ordinary RustFS/Axum
passes among the eight EventStream selections. Native/Axum Consume have ambiguous
sequence **2** outcomes; the other failures are initial activation, including
ordinary RustFS extents and both target-S3 ingresses. SDK source-proof/history,
registration and Fleet pass. Queue fails materialized production: native **17**,
RustFS **12**, both ambiguous. Target entry retains **2,945/2,999 ms** of the
original three-second budget. Neither load completes 528 messages; extents are
unrun. Preserve those full identities, earlier uncertain calls and all **27 failed
public voter disks**.

The four frozen baseline/current native/Axum counterbalanced trials 735b all pass,
including the current cohort's exact binary. They do not waive 735, prove timing
stability or exclude a performance regression. Historical 13/16 is not current
acceptance. Aggregate 738 verifies source, logs, executables, owning-fixture identity
and original public bodies. Owned RustFS/VM are stopped; objects and failures are
retained. In-process RF3 with RustFS1CPU2GiB is not independent-voter release.

Next deliver bounded activation and actual Consume/Queue execution/settlement,
including autonomous recovery and safe sequence sealing for uncertain bindings.
Use the failed cases to distinguish writer admission, exact durable receipt and
archive/apply scheduling before changing those contracts. Do not repeat unchanged
broad campaigns to seek a pass. Then finish all primitive families, CG-13/15
recovery/release and CG-16 cutover. Counts stay **13/17 tasks, 147/195 cases**.
The generated index is current; full validation still lacks historical CG-01
evidence. See [progress](progress.md#current-integration-checkpoint),
[priorities](remaining-work.md#primitive-delivery-priority) and ignored
`.cellar/cg17-payload-01/restart-activation-state-724.json` for exact current pins.

## Previous proven binding-writer delivery

Latest main `16c45b266` is included; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `6c876b46` keeps the
proven source writer across uncontended owned binding I/O. Synchronous pre-enqueue
waiters now signal contention with a scoped guard, so a same-cell dependency can
force parking without a target wake. Existing authority, receipt, budget and
deadline checks remain. Final `eeeb4029` changes test-module wiring only.

Baseline 514 fails the real writer-reopen storage oracle. Final 541 passes native
and RustFS, both images: **four configurations**, exact parent replay, one child
effect and zero reopens. Compatibility 528 is **8/8** (named bindings, interrupted
recovery, interleaving and ready-work ordering); five owning units pass. Final
strict Clippy, locked build and repository checks pass. Probes are removed.

**The complete public cohort 529 remains FAILED, 6/16.** All eight EventStream
selections fail activation/Consume. Native Queue fails materialized producer
sequence 7; RustFS delivers 528 materialized messages, then fails extents producer
sequence 23. SDK source-proof/recursion, history resolution, registration and Fleet
reference pass. Do not replace this result with prior or isolated passes, or
repeat unchanged campaigns merely to obtain a pass.

Next implementation must close autonomous catalog activation and target
Consume/Queue producer progress under original three-second budgets, then qualify
combined primitive/recovery and independent-voter release behavior. Aggregate 535
verifies frozen evidence and 45 failed voter disks; original observer-admission
failure and zero-test selections are not acceptance. RustFS/VM are stopped,
objects retained. Counts stay **13/17 tasks, 147/195 cases**; full primitive
families and CG-13/17/15/16 hard cutover remain open. Exact pins and scope are in
[progress](progress.md#current-integration-checkpoint) and ignored
`.cellar/cg17-payload-01/event-read-state.json`.

## Previous bounded tail-read delivery

Main `16c45b266` is included; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `7937adc1` overlaps
two tail-entry downloads under existing reservations, retaining ordered complete
object checks, independent replay and final physical verification. It joins the
scheduled window on failure and adds no task, cache, format, deadline or quota.

The serial baseline fails its overlap oracle. Final native/real-RustFS regressions
pass both images, including actual-data, corruption, admission/join and unchanged
serving-state checks: four configurations. Baseline/final fixture assertions are
unchanged; formatter reflow and project-selection correction are recorded, so do
not claim byte-identical tests. Archive safety is **11/11**. Named bindings are
**eight passing image/source-minimum configurations**, including retained restart
and original five-second S3 requests. This does not prove timing stability or an
exclusive speedup cause.

**The complete public cohort is FAILED, 7/16.** SDK source-proof/history,
registration, real-RustFS Queue and Fleet reference pass. All eight EventStream
selections fail initial activation/Consume. Axum Consume begins execution with
2,999 of 3,000 ms remaining; investigate inside the actual target command and its
metadata/proof path, rather than assuming pre-command discovery spent the budget.
Initial catalog history selection takes 451/835 ms in two failures before status
polling expires; inspect autonomous catalog/broker reconciliation. These are
localization evidence, not established exclusive causes. Native Queue materialized
528 passes, but extents producer sequence 11 expires; do not label it a drain
failure. RustFS passes both 528-message images with p99 1,157/2,614 ms. Historical
8/16 and isolated passes do not replace current failures. Do not repeat unchanged
broad campaigns merely to find a pass.

Aggregate 502 verifies frozen evidence and **27 retained failed voter disks**.
Final locked build, strict library/all-test Clippy, format/layout/dependency checks
pass. All jobs are terminal; owned RustFS/VM are stopped, objects retained. Counts
remain **13/17 tasks, 147/195 cases**. Full primitive families, backend outage/cold
discovery, CG-13/17/15/16 release and hard cutover remain open. Next delivery must
close actual EventStream target execution/readiness and native Queue producer
progress under the original budgets. See
[progress](progress.md#current-integration-checkpoint) and ignored
`.cellar/cg17-payload-01/event-read-state.json` for pins and preserved failures.

## Previous retained-target delivery

Main `16c45b266` remains included; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `2b4ae45e` tries one
fresh existing-history lookup after a proven pre-initializer refusal. A different
retained creator must still be committed in the source before child dispatch.
The candidate's own creation proof, uncertain identities, ordinary command
admission and all current fences remain; original budgets/capacities are unchanged.

**Causal regression passes four configurations.** Removing only the fallback at
`f2b43cf7` fails the discovery oracle; native/real-RustFS and both images pass at
`2b4ae45e`. Test/backend source is identical. Two namespaces, different leaders,
one SQL worker/voter and eight lazy enrollment reservations exercise actual full
admission. Exact parent receipt/replay, child effect and initialization counts
remain. Earlier fixture failures are not causal evidence; no assertion was relaxed.
Temporary activation probes are removed.

**At `2b4ae45e`, the complete public result is FAILED, 8/16.** SDK source-proof/history,
registration, native Queue, target-S3 Axum and Fleet reference pass. Seven
EventStream selections fail initial activation/Consume. RustFS Queue passes
the materialized 528-message case, then extents drain/wait expires. Historical 14/16 at `a0fe85d1` is not
current acceptance. Paired frozen pre-feature/current native ordinary/Axum controls
both pass 2/2; the current controls use the failed cohort's exact binary. This does
not establish stability, exclusive attribution or speedup.

Compatibility cohort 455 at `055c2183` is 5/6; its production files match final `2b4ae45e`. Both
Quorum named configurations, interrupted recovery and read regressions pass;
RustFS source-S3 materialized command 3/extents command 7 deadline failures remain. Instrumented cohort 450
passes and 451 fails before the feature remain diagnostic. Native initial configure
consumed 2.1 of three seconds before polling expired; this does not prove the retained cause.
Full backend-outage/cold-discovery qualification remains open.

Aggregate 480 verifies frozen evidence, exact source differences and 48 retained
failed disks. Locked build, strict all-test/library Clippy and repository checks
pass. All jobs are terminal; owned RustFS/VM are stopped, objects retained.
In-process RF3 with RustFS using one CPU/two GiB is not independent-voter release qualification.
Counts remain **13/17 tasks, 147/195 cases**. Next: combined activation/Consume/extents
Queue drain, bounded source-S3 publication/verification, all primitive lifecycle/
recovery and CG-13/17/15/16 gates. Preserve original budgets and unknown identities.
See [progress](progress.md#current-integration-checkpoint) and ignored
`.cellar/cg17-payload-01/event-read-state.json` for exact records.

## Previous immutable archive delivery

Main `16c45b266` was pulled; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `a0fe85d1` removes the
speculative GET before fresh immutable archive conditional creates. Mandatory
bounded length/hash GET confirmation, collision/non-overwrite protection,
independent physical publication, fences and original budgets remain. The final
`ce8c08ae` tracked tree is identical to the tested runtime.

Causal archive baseline fails; unchanged regressions pass **2/2, eight
configurations** across native/real RustFS, both images and confirmation faults.
Binding controls are **5/6**: materialized RustFS source-S3 command 7 times out
after retained restart; the other three named configurations, both read
regressions, both SDK controls and native named bindings pass.

The original public cohort is **14/16**. Ordinary native/Axum EventStream paths
pass both backends/images. Queue load passes all four configurations, each with
528 acknowledged/unique deliveries and original quotas; real-store batch p99 is
1200/1183 ms. RustFS publication/outbox recovery also passes. Remaining public
failures: native retained outbox activation (extents, node 0) and RustFS native
independent-target-S3 cold activation (materialized, node 0).

Seven archive safety selections pass. Full backend outage remains OPEN: the
initial runner lacked its controller, then the controlled case failed an old
warm-route discovery-refusal assertion. The cold-receiver candidate also failed
because the caller supplies a verified route; it was reverted. No assertion was
relaxed. Qualify the actual cold-discovery boundary and full backend outage.
Preserve all failed controls and unknown mutation identities.

Aggregate 443 verifies frozen evidence, identical final/runtime trees and nine
retained failed voter disks. Build, strict library/all-test Clippy and repository
checks pass. Jobs are terminal; owned RustFS/VM are stopped, objects retained.
In-process RF3 with RustFS1CPU2GiB is not independent-voter release qualification.
Counts remain **13/17, 147/195**. Next: retained readiness and independent-target-S3
cold activation, source-S3 settlement under original five seconds, interrupted
binding/delivery/ack recovery, safe unused-sequence sealing and remaining
primitive/CG-13/17/15/16 gates. See [progress](progress.md#current-integration-checkpoint)
and ignored `.cellar/cg17-payload-01/event-read-state.json` for exact records.

## Previous binding-read delivery

Main `16c45b266` remains included; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `df36b88c` keeps an
already clean Quorum source-read watermark through successful protected binding
completion. Pure follow-up reads avoid a redundant checkpoint. Application/schema
writes, failed completion, S3, cursor/local-state checks, fresh source/target
fences and full final-output/subsequent-mutation proofs remain.

The physical RF3 version oracle fails before the change and passes native and
isolated real RustFS, both images and clean/dirty/S3 cases. Final parent receipts
and exact child effects remain. All **17 owning units** pass. Regression source
matches the causal baseline; temporary probes are removed.

**Qualification is partial.** Combined cohort 413 fails a materialized RustFS S3
parent-3 deadline; unchanged isolated control 414 passes. Guards 415 are **7/8**:
the remaining failure is materialized RustFS named-binding source S3 sequence 3.
Its other three configurations pass, as do both initial-read, interleaving and
interrupted named-binding recovery selections and native named bindings. The
last child returns at 3543 ms of the original five seconds; final S3 publication,
verification and output settlement are the next performance boundary.

Public cohort 416 was skipped by that guard failure. Latest complete public
result remains **7/16 at `c5f59695`**, not this revision. Do not replace failures
with isolated passes, infer commit/archival timing from retained images, retry
unknown mutations with new IDs or relax proof/deadline requirements.

Aggregate 419 verifies frozen evidence and 12 retained failed voter disks. Build,
strict library/all-test Clippy and repository checks pass. All jobs are terminal;
owned backend/VM are stopped with objects retained. In-process RF3 and RustFS
with one CPU/two GiB do not qualify the independent-voter release envelope.
Counts stay **13/17, 147/195**. Next: S3 checkpoint/final-output progress, then the
complete public cohort and all remaining primitive/recovery/hard-cutover gates.
See the [current checkpoint](progress.md#current-integration-checkpoint) and
ignored `.cellar/cg17-payload-01/event-read-state.json` for exact pins and records.

## Previous catalog enrollment delivery

Main `16c45b266` is fetched and included; reuse open PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `c5f59695e` joins
the exact compiled catalog intent to its owned matching enrollment/minimum proof.
It returns creating only; current catalog/broker activation proofs remain required.
Existing histories and updates retain their paths. Enrollment output is released
before an ordinary producer; static resource descriptors use the namespace bank.

All **16 owning units** and **eight bootstrap configurations** pass across both
backend/image/minimum forms. All three hosts must activate without a foreground
catalog command. Original public cases have no added observer or larger limits.
Their current cohort remains **FAILED, 7/16**: native named EventStream now completes
both images; SDK/history, registration and ordinary Fleet reference pass. Both
Axum Quorum paths fail Consume, native publication/outbox fails retained inbox
activation, four RustFS paths fail cold activation, and Queue fails native
producer 11/RustFS producer 9 with ambiguous deadlines.

Next: target execution/checkpoint/child settlement and cold/retained readiness.
Axum's sequence lookup takes 1 ms, leaving 2999 ms for its failed command; native
Queue has 2910 ms left. Sequence hints are optional candidates, not proven fixes.
Then finish autonomous interrupted binding recovery, safe unused-sequence sealing,
primitive lifecycles and CG-13/17/15/16. Preserve unknown-outcome identities.

Aggregate 391 verifies frozen evidence and 27 retained failed voter disks. Initial
RustFS probe 503 remains recorded; later readiness uses the same container/data.
Build, strict library/all-test Clippy and repository checks pass. Jobs are terminal;
owned backend/VM are stopped. In-process RF3 and RustFS with one CPU/two GiB do
not establish independent-voter release qualification. Counts stay **13/17, 147/195**;
the generated implementation index remains accurate. See the
[current checkpoint](progress.md#current-integration-checkpoint) and ignored
`.cellar/cg17-payload-01/event-read-state.json` for exact pins and records.

## Previous shared SQL progress delivery

Main `16c45b266` is included; branch `codex/cg17-checkpoint-receipt-reuse`, PR
[#174](https://github.com/crabbuild/cellar/pull/174). Runtime `cd50b272` finishes
the bounded suspended scan when one RPC cannot reacquire its writer. Another
ready cell can run before the owner serves queued work or idles. No extra worker,
task or execution permission is introduced.

The physical ordering regression fails at `e6a0a8f5` and passes native storage
and real RustFS, both images, at `cd50b272`. A queued immutable observer must see
B progress while A's writer remains held; final A=11/B=10 receipts are required.
The new fixture admits three RPCs and two observers within the original byte
bank, with one SQL worker. Existing public profiles remain unchanged.

New regressions are **2/2**, compatibility guards **14/14**. The original public
set is nevertheless **FAILED, 6/16** at the same runtime/binary: SDK/history,
registration and Fleet reference pass; all eight EventStream selections fail
initial materialized activation. Queue fails native producer sequence 7 and
RustFS producer sequence 13. Complete delivery and full primitive support remain
unqualified. Earlier isolated SDK/probe passes do not explain its intermittent
S3 timeout; probes are removed and no speedup is claimed.

Next implementation priorities: join fresh catalog enrollment's exact durable
configuration intent with its owned minimum proof, then investigate bounded
successful-receipt sequence hints for hot ingress. Neither optimization may use
a boolean/cache as authority, retry an unknown mutation with a new ID or skip
current readiness. Finish interrupted binding recovery/sealing and all remaining
primitive lifecycle/recovery and CG-13/17/15/16 gates.

Aggregate 375 verifies frozen evidence and 33 retained failed voter disks, with
per-case scope clarification. Build, strict library/all-test Clippy and repository
checks pass. All local qualification/build jobs are terminal; the owned backend/VM
are stopped and objects remain. Counts stay **13/17 tasks, 147/195 cases**. See the
[current checkpoint](progress.md#current-integration-checkpoint) and ignored
`.cellar/cg17-payload-01/event-read-state.json` for exact pins and candidate
implementation boundaries. The latter records candidates, not implemented fixes
or proven causes of the public failures.

## Previous checkpoint receipt delivery

PR #170 merged into main `16c45b266`. Follow-up branch
`codex/cg17-checkpoint-receipt-reuse` starts from that main. Code `aeb6e5d75`
has identical tracked files to tested runtime `50d9e58fc`; subsequent delivery
changes only qualification documentation.

An exact own current-term applied checkpoint uses its frozen writer receipt
instead of reopening the immutable image. Current authority, version, RPC-step,
cleanup and S3 archival proofs remain required. Other images/terms retain generic
reconciliation. Fresh catalog enrollment avoids its speculative receipt probe;
existing-history joins and concurrent command-conflict proofs remain.

The physical regression fails before the change with one forbidden immutable
reader open and passes native/RustFS, both images, at the final source. Cohort
350 is **FAILED, 9/10 passed**: receipt, leader-change/conflict, native SDK and
both interleaving checks pass. The RustFS SDK S3-source/materialized case fails
its nested sequence-1 call with an ambiguous deadline. Conditional public cohort
351 did not run. Last complete public16 remains 6/16 at `086f1663`; no current
family, latency or release acceptance is established.

Next: isolate the failing S3-source nested-call proof/settlement boundary under
its original budget; then interrupted binding recovery, safe sequence sealing
and Queue load. Complete all primitive lifecycle/recovery and CG-13/17/15/16
gates before hard cutover. Do not replace failures with instrumented passes or
repeat broad campaigns without a focused failing boundary.

Aggregate 353 verifies frozen evidence and 21 retained failed voter disks, with
an append-only fixture scope correction. Original public quotas/deadlines remain.
Voters are in one process on separate workspace disks; RustFS is one CPU/two GiB.
Build, strict library/all-test Clippy and repository checks pass. All jobs are
terminal; the owned backend/VM are stopped and object data remains. Counts stay
**13/17 tasks, 147/195 cases**. See the
[current checkpoint](progress.md#current-integration-checkpoint) for diagnostic
limits and ignored `.cellar/cg17-payload-01/event-read-state.json` for exact pins.

## Previous checkpoint continuation delivery

Main `189edd9a` remains included. Runtime `701b6d6f1` on PR
[#170](https://github.com/crabbuild/cellar/pull/170) resumes an exact applied RPC
checkpoint without waiting for later unrelated committed apply. The original
ready barrier, retained cell writer, live owner/route/history/term fence and exact
expected version remain required. A newer term still reconciles; new entry and
S3 archival requirements are preserved.

Physical baseline `376e403df` fails at the intended boundary. Final cohort
`CG-17-checkpoint-proof-green-320-701b6d6f` is **FAILED, 8/10 passed**. Native and
real-RustFS checkpoint and existing continuation cases pass both images; both
entry readiness/deadline and both SDK proof/fencing controls pass. Both selected
public named EventStream cases still fail initial activation on node 0 with
materialized images. The other public cases were not rerun; their last complete
sixteen-case cohort is 6/16 at `086f1663`. Do not combine different sources into a
current public acceptance result.

Next: isolate and close cold catalog/broker/binding activation under the original
deadline, then multi-step source preparation/settlement, interrupted binding
recovery and unused-sequence sealing, and Queue load. The fixed held-apply stall
is proven independently; its contribution to public activation remains unproven.
The new fixture's third request is a fully admitted physical SQL observer within
the original byte bank; existing public quotas remain unchanged. All runtime and
compiler jobs are terminal; failed disks, objects and frozen evidence remain,
and the owned RustFS container/VM are stopped. Build, strict library/all-test
Clippy and repository checks pass. Full CG-13/17/15/16, independent-voter release
qualification and hard cutover remain open. Counts remain **13/17, 147/195**.
Use ignored `.cellar/cg17-payload-01/event-read-state.json` for exact pins/handles.

## Previous initial Quorum read checkpoint

Main `189edd9a` remains included. Runtime `086f1663`, branch
`codex/cg17-eventstream-quorum-mvp`, PR [#170](https://github.com/crabbuild/cellar/pull/170),
reuses an unchanged Quorum entry image for a first immutable dependent read.
The baseline precedes maintenance/constructors; private changes and S3 sources
retain checkpoints. Ordinary SDK queries now select read-only dispatch. Target
consistency, ownership, original deadlines and final receipts are preserved.

The regression fails at `2b480ae8` and passes both images and all three source
cases against native storage and real RustFS: **2/2 selections, twelve
configurations**. Both final SDK controls pass. Their fencing flow now retries
only known pre-admission transfer `NotReady` with fixed target/term/revision and
one shared original five-second budget. No unknown outcome or business call is
retried, and no oracle is weakened. Both interleaving controls pass at
`29b334ef`, whose production runtime matches the final source.

**The original public set remains FAILED: 6/16.** SDK/history, registration and
Fleet pass; EventStream fails five activations and three Consume paths. Queue
fails native producer sequence 33 and RustFS drain. The RustFS log does not label
the drain phase, so producer completion and full delivery remain unproven. Final
cohort 301 is **8/18** including the two new regressions. See the
[current evidence](progress.md#current-integration-checkpoint).

Next: close cumulative source preparation and checkpoint/settlement cost in
multi-step primitive calls and cold broker/binding progress; finish interrupted
binding recovery and safe sequence sealing; label and close Queue drain stages.
Then finish all primitive lifecycle/recovery and CG-13/17/15/16 release/cutover
gates. Keep original budgets and mutation ambiguity. Aggregate 302 references
cohorts 285/289/293/296/297/298/301. The failed disks, objects, logs and verified
binary/evidence backups remain. All jobs are terminal and the owned RustFS
container/VM are verified stopped. The optimized build, strict library/all-test
Clippy and repository checks pass. Public fixtures retain one SQL worker per
voter; voters share one process and separate workspace disks. RustFS is one
CPU/two GiB. Build profiles explicitly record incremental caching with opt-level
1 and assertions/overflow checks; no latency comparison is claimed. Use ignored
`.cellar/cg17-payload-01/event-read-state.json` for exact records and handles.
Counts stay **13/17 tasks and 147/195 cases**; independent Linux qualification,
historical evidence restoration/requalification and full hard cutover remain open.

## Previous idle archive proof checkpoint

Main `189edd9a` remains included. Runtime source `cfd83b13` on
`codex/cg17-eventstream-quorum-mvp`, PR [#170](https://github.com/crabbuild/cellar/pull/170),
keeps one physically verified archive cut across idle gaps and evicts it before
new checkpoint/tail admission. Active output custody, original budgets, current
authority and exact receipt checks are preserved. Quiet cleanup can retain the
exact journaled head. The new regression proves an idle lookup without another
chunk download and a subsequent fresh S3 write, in both image forms against
native storage and real RustFS. All 32 owning archive selections pass, including
five admission regressions introduced by the first cache candidate and fixed by
pressure eviction. See the [current evidence](progress.md#current-integration-checkpoint).

**The original public cohort remains FAILED: 6/16 pass.** SDK source-proof and
history controls, registration and Fleet pass. All eight EventStream selections
fail initial materialized activation; Queue fails native producer sequence 7
and RustFS final drain. Full delivery of either 528-message campaign is unproven.
Two frozen pre-cache comparisons fail the same activation boundary on this host;
do not infer its cause or dismiss the current failures. Focused diagnostic 278
passes native named activation/delivery/recovery in both images. Its RustFS
target-S3 case passes materialized storage, then fails extent-image activation
while metadata reads repeatedly complete and broker configuration remains
pending. The broker/binding delay is still unisolated. Probes are removed;
production/test files match `cfd83b13` exactly.

Next priorities:

1. Isolate and fix the delayed broker/binding transition during cold S3
   activation, retaining exact parent/child identities, current proofs and the
   original deadline. Successful metadata polling does not prove child progress.
   Do not extend budgets or infer noncommit from one voter's images.
2. Finish autonomous interrupted binding/delivery/ack recovery and safe unused
   sequence sealing; then close Queue producer/drain progress under the complete
   unchanged workload in both image forms.
3. Complete all primitive lifecycle/recovery adapters and the CG-13/17/15/16
   combined gates before hard cutover.

Aggregate 279 references source-pinned cohorts 270/272/273/274, frozen comparison
275 and diagnostic 278. Frozen binaries, verified evidence backups and failed
disks remain retained. The runtime source passes its optimized build, strict
library/all-test Clippy and repository checks. Three voters share one process
and separate workspace disks; public paths retain one SQL worker per voter.
RustFS is limited to one CPU/two GiB. Use ignored
`.cellar/cg17-payload-01/event-read-state.json` for live handles and infrastructure
state. All jobs are terminal, and the owned container/VM are verified stopped
with their object volume retained. Counts remain **13/17 tasks and 147/195 cases**; independent Linux release
qualification and historical evidence restoration/requalification remain open.

## Previous merged-source enrollment checkpoint

Main `189edd9a` is included; runtime source `55ddecc1` on
`codex/cg17-eventstream-quorum-mvp`, PR [#170](https://github.com/crabbuild/cellar/pull/170).
The [current evidence](progress.md#current-integration-checkpoint) records the
completed S3 enrollment fix and its failing baseline. Proven creation output is
retained while waiting for full serving authority within the original deadline;
the initializer is not rerun and no durability or ownership fence is relaxed.
Temporary probes are removed. Native and real-RustFS progress/expiry tests pass
both image forms, together with original creation and cancellation controls.
The optimized build, strict library/all-test Clippy and repository checks pass.

The exact original public cohort remains **FAILED: 11/16 pass**. Default named
Quorum native/Axum paths pass native and real RustFS in both image forms. Native
explicit recovery and SDK/history/Fleet controls pass. The five remaining
failures are RustFS explicit later Consume metadata read, both RustFS target-S3
initial activations, native Queue final drain and RustFS Queue producer sequence
8. Native Queue producer requests finish, but neither Queue campaign reaches
its complete delivery oracle. Keep original budgets, identities and ambiguity.

Next priorities:

1. Reproduce the remaining S3 activation/metadata-read boundary before changing
   scheduling or routing. Default named Quorum Consume now passes. Do not treat
   an archive-status observation as output proof or assume whole-group checkpoint
   readiness caused the remaining failures.
2. Close native Queue final drain and RustFS steady producer admission under the
   unchanged 528-message workload. Then qualify both image forms.
3. Finish autonomous interrupted binding/delivery/ack recovery, safe unused
   sequence sealing, long polling and all primitive lifecycle/recovery adapters.
   Full CG-13/17/15/16 gates and hard cutover remain required.

Evidence labels 230/235/236/237/239/240, fixture limits and retained disk locations
are recorded in the current progress checkpoint and ignored
`.cellar/cg17-payload-01/event-read-state.json`. All jobs are terminal. The owned
RustFS container and VM are stopped; its object volume, failed disks, logs and
verified frozen binary/evidence backups remain. Enrollment/public fixtures use
one SQL worker per voter; append-only scope corrections retain older generic
driver metadata. Voters share one process, so independent Linux release
qualification remains open. Counts stay **13/17 tasks and 147/195 cases**.
Historical evidence restoration/current-source requalification is still required.

## Previous merged-source callback checkpoint

Main `189edd9a` remains included in the primary checkout
`/Users/haipingfu/.codex/worktrees/cell-group-effects/cellar`, branch
`codex/cg17-eventstream-quorum-mvp`, PR [#170](https://github.com/crabbuild/cellar/pull/170).
Runtime source is `0af5a562`; see the
[current evidence](progress.md#current-integration-checkpoint).
Older instructions below are historical.

Delivered: parked RPCs refresh their applied cell root after reacquiring the
writer, retaining the original ready barrier and live owner/route/history/leader
fence. Unrelated committed apply no longer requires another whole-group barrier
for that continuation. New entry keeps full readiness. Checkpoint/final proofs,
original deadlines and uncertain mutation identities are unchanged.

The actual directory-sync regression fails at `c74e394d` and passes native and
real RustFS in both image modes at the final source. All four native progress,
apply-readiness, deadline and interleaving selections pass. Native and RustFS SDK
source-proof matrices pass. Locked optimized compilation, strict library/all-test
Clippy and repository checks pass.

**Selected public follow-up remains FAILED: 3/7.** Its passes are the RustFS
regression and both SDK controls. Native named Consume still returns an ambiguous
deadline error; native explicit and both RustFS EventStream selections fail
initial activation. This is a different selection set from the older 7/16
campaign, not a measured speedup or a full public acceptance result.

**Next feature priorities:**

1. Close cold activation/metadata-read progress and the remaining multi-step
   Quorum deadline within original budgets. Trace source checkpoint completion,
   target dispatch and final settlement using exact parent/child identities.
   `wait_checkpoint` still uses full group readiness; reproduce that boundary
   before extending the per-cell continuation change. Its role in these public
   failures is not established. Do not repeat broad campaigns or add routing
   hints as a substitute for a focused failing boundary.
2. Finish autonomous interrupted binding/delivery/ack recovery and safe unused
   sequence sealing. Preserve ambiguity; retained images alone do not establish
   whether a child committed. The latest inspection in the previous checkpoint
   is historical, not a live manifest for this source.
3. Close Queue load and shared startup, then the complete SQL/KV, durable time,
   Workflow, filesystem/payload/provider and movement/recovery family matrix.
   Queue was not rerun here; the last `d0c27fca` load controls fail producer
   sequences 11/10 before full delivery of the 528-message campaigns.

Records under `.cellar/cell-groups-evidence/`:
`CG-17-rpc-progress-red-218-c74e394d`,
`CG-17-rpc-progress-fast-223-0af5a562`,
`CG-17-rpc-progress-public-224-0af5a562`.
The red baseline retains three disks; the public follow-up retains twelve.
The fixture setup failures at 216/217 retain six separate startup disks and do
not reproduce the callback bug. Frozen binaries and verified evidence backups
are in this checkout target's `qualification/` directory.

Ignored drivers/profile are in `.cellar/cg17-payload-01/`; all jobs are terminal.
Use `event-read-state.json` for handles and exact phase status. No tracked edits
during formatter/compiler or source-pinned runtime; no own compilers during
runtime qualification. Preserve failed controls, original budgets and fences.

Owned RustFS is `.cellar/cg17-payload-01/canonical-backend-179`, owner
`cellar-multi-raft-0809a242624d22c7`, one CPU/two GiB. Container and its dedicated
Colima VM are verified stopped; the owned object volume remains. Voters share
one process and separate workspace disks. The synchronous physical-gate test
uses two SQL workers; existing public/SDK/interleaving controls retain one per
voter. Counts remain **13/17 tasks and 147/195 cases**. Full CG-13/17/15/16 gates,
historical evidence restoration/current-source requalification and hard cutover
remain open.

## Historical immutable EventStream query checkpoint

**Historical pre-merge instruction.** Origin then pointed to `0e925f6b`: PR #171 is
merged and PR #172 supplies an overlapping explicit-UUID EventStream adapter,
including bounded append sizing, live callback/recovery fences and additional
public recovery tests. The checkout remains on its qualified `cfe096c9` runtime
plus documentation. Do not blindly choose one side of a merge or retain both
event mutation kernels. Reconcile main's delivery/recovery work with private
host-minted provenance, global named activation and immutable metadata reads,
then qualify the resulting source. Current-main integration is not complete and
none of the results below qualify that combination.

Runtime `cfe096c9` in draft PR [#170](https://github.com/crabbuild/cellar/pull/170)
implements the four private metadata readers and integrates PR #171's read
progress. Real RustFS native and Axum Quorum cases both pass both images,
including delivery, inbox/ack, replay, retained three-group restart and minority
refusal. All 11 private units, conformance, SDK source-proof and three merged
read/membership regressions pass. Locked optimized compilation, repository checks
and strict library/three integration-target Clippy pass. See the
[current evidence](progress.md#cg-17-immutable-eventstream-metadata-and-merged-read-progress).

Cohort 145 remains FAILED: native/Axum materialized cases reach their last
minority-refusal assertion, then return raw transport I/O instead of typed
unavailability. Extents are unrun. The failing Emit has no history/submission
phase; `group_client/names.rs` maps remote read I/O directly and does not retry it.
Keep the mutation transport's ambiguity unchanged. Add a read-only availability
translation/retry and rerun the unchanged public assertions.

Cohort 146 remains FAILED despite its two complete Quorum passes. Its new native
and Axum target-S3 cases expire in first materialized activation; configuration
acknowledges S3 at 2.965/2.850 seconds of the shared three-second budget. Profile
and optimize the remaining pipeline without extending the budget, weakening
proof or dropping current grant/lifecycle checks. Configuration receipts are
historical: they cannot replace fresh status after retirement/revocation. The
new S3 metadata coverage owner is implemented but its complete runtime gate is
open. Frozen source/binaries, 52 verified runtime evidence files and 12 failed
voter disks are retained; failed build 143 has 12 separate verified files.
Postflight records shutdown and final transfer. No runtime acceptance is borrowed
from an earlier source. Native voters share one process; this is not independent
Linux-voter/full-family qualification.

After these gates, finish EventStream long polling and interrupted recovery,
then Queue load/startup, remaining binding/time/Workflow lifecycle and payload/
provider adapters. Full CG-13/17/15/16 qualification and hard cutover remain
required. Acceptance is unchanged at 13/17 tasks and 147/195 cases.

## Previous EventStream source checkpoint

Runtime `96e2d335` on `codex/cg17-eventstream-quorum-mvp`, PR
[#170](https://github.com/crabbuild/cellar/pull/170), includes the private
authenticated destination, source bindings, resource bootstrap and public paths.
It ports ten Fleet-only turn checks to the existing backend-aware invocation
guard and coalesces catalog retry state with its Raft child-intent proof.

The real RustFS native public case passes both image modes: named activation,
SDK publication/reads, autonomous delivery, inbox/ack, exact replay, retained
three-group restart and quorum refusal. Native EventStream conformance and SDK
source-proof pass. Locked optimized build, repository checks and strict library/
both affected integration-target Clippy pass. Native voters share one process,
with separate workspace disks and one SQL worker each; RustFS has one CPU/two GiB.
No full family, Linux-voter or hard-cutover acceptance follows.

Both current campaigns remain FAILED overall. Native/Axum in-memory cases miss
the first catalog command deadline despite destination acceptance. Preserve the
unsettled source intent; overlapping reconciliation is an observation, not a
proven cause. RustFS Axum reaches activation node 2, then expires across five
replicated metadata calls sharing one deadline. Implement private authorized
linearizable queries for the four pure metadata methods listed in
[remaining work](remaining-work.md#primitive-delivery-priority), retaining any S3
coverage requirement. Do not convert clock/lease mutations into ordinary queries
or increase the activation deadline. Diagnose the first-command continuation
delay separately, then qualify long polling and interrupted delivery/acknowledgement.

Cohorts 138/139 and postflight 141 retain source/binary hashes, failed controls,
124 verified prior evidence files, 45 retained disks and eight postflight files.
Collector 140's missing environment is retained separately. The owned RustFS
container and VM are stopped, with objects retained. No own build or runtime is
left running. Read-routing/membership follow-up PR
[#171](https://github.com/crabbuild/cellar/pull/171) is separate: integrate and
requalify it before claiming combined-source coverage.

Source foundation `6282bb46` and lint follow-up `11c223a7` retain their original
40-unit/six-Fleet and strict Clippy scopes. See the
[current public checkpoint](progress.md#cg-17-eventstream-public-request-checkpoint)
and [historical source checkpoint](progress.md#cg-17-eventstream-source-journal-and-shared-work).

## Previous combined primitive checkpoint

Runtime source `c13a4745` integrates filesystem/inbox with Workflow, ordinary
cron and exact alarm/maintenance lease fencing. Filesystem public recovery passes
both native and real-RustFS image forms. Queue claim/lease coalescing passes all
four image/minimum configurations on native storage and all four on real RustFS,
including denied-publication refusal before consumer entry. Native and RustFS
Axum Queue faults, alarm retries and selected Workflow regressions pass.

Cohort 108 is terminal FAILED at 15/17 selections: native load expires producer
sequence 9; RustFS proof setup fails trust refresh before assertions. Cohort 109
is terminal FAILED at 5/6: RustFS load expires producer sequence 7; its proof,
filesystem, fault and Workflow selections pass. Preserve both failures and the
older `7e4347e9` final-drain failures. Six failed load disks, frozen executables
and 77 hash-verified evidence files remain; both backend/VM shutdowns succeed.
Startup disks from the trust-refresh failure were not retained because it occurs
before the old activation-only failure cleanup. The general startup wrapper now
joins owners and retains disks, with profile/ownership refusals passing at
`29a24999`; the old lost disks remain unavailable and trust-refresh qualification
is still open.

The locked build, CLI, strict affected-target Clippy, 46 owning units, Fleet
conformance and static/tooling checks pass, apart from the recorded stale daemon
anchor in the runtime-source plan verifier. The following documentation
checkpoint refreshes that reviewed anchor; keep the failed record. See the
[qualification checkpoint](progress.md#cg-17-combined-filesystem-and-queue-proof-qualification).

That checkpoint prioritized the EventStream public adapter and Queue blockers;
follow the current EventStream steps above. Payload/provider adapters and the
complete primitive lifecycle/recovery matrix remain required. No quotas, deadlines,
identities or proof boundaries may be weakened. Acceptance stays 13/17 tasks,
147/195 cases; no complete primitive family or hard cutover is accepted.
The temporary integration worktree is archived after its commits are merged.

## Previous isolated filesystem integration checkout

The isolated `codex/cg17-primitives-integration` checkout combines filesystem/inbox
source `64e9864d` with Workflow source `7e4347e9`. Original qualification continues
in `/Users/haipingfu/.codex/worktrees/cell-group-effects/cellar` with a fixed
source; do not edit its tracked files until cohort 106 is terminal. The combined
filesystem source needs its own unique workspace-volume target and qualification
after that campaign. Preserve the newer alarm lease/retry schema and Workflow
continuation owner. See the [filesystem integration checkpoint](progress.md#cg-17-filesystem-and-inbox-integration-with-workflow).

Next bridge EventStream routing, outbox authority and durable work discovery into
shared groups. Existing lower-level Raft outbox tests and the consumer inbox
bridge do not establish the complete ordinary EventStream path.

## Previous Workflow integration checkpoint

Workflow candidate PR [#169](https://github.com/crabbuild/cellar/pull/169) at
`0d9f6547` is integrated with the current shared-service selector and cron-only
applications. The combined source adds a public contract guard for SQL/KV/Queue,
Workflow, ordinary cron and Workflow schedules together, including refusal of
Workflow registration after admission. Cohort 106 passes the integrated build,
owning units, native Workflow and all eight real-RustFS Workflow configurations.
Its native and RustFS Queue load failures remain open as described above.

The immediately preceding SDK/Queue cohort 104 is FAILED: SDK native/RustFS,
native interleaving and RustFS Axum Queue pass; native Queue/load and RustFS
native Queue/load fail. Twelve failed voter disks and thirty backed-up evidence
files remain. Temporary tracing cohort 105 passes two native Queue controls in
both images; it does not explain the untraced failures, and the tracing is
removed. Backend and VM are stopped. See the
[integration checkpoint](progress.md#cg-17-integrated-workflow-and-shared-services).

Next qualify the Queue/filesystem candidate without changing budgets or weakening
fences. Resolve load drain and remaining request progress, then deliver
EventStream and remaining adapters before the complete
CG-13/15/16 recovery/release matrix. Acceptance stays **13/17 tasks, 147/195 cases**.

## Previous service selector and daemon checkpoint

`Registry::raft_primitives()` at `17846604` admits built-in shared services
without an application-owned cell class. Ordinary Fleet selection stays explicit;
unsupported bindings/classes and changes after admission refuse. Compiled namespace
plans now preserve an explicit Quorum/S3 minimum. Declaration/service registration,
Fleet cron and four native plus four RustFS cron recovery configurations pass.

Cohort `CG-17-cron-daemon-eddda0f2-100` is **PASSED** in all four real-RustFS
image/minimum configurations. It uses the compiled provision command and actual
first-group operator CLI, three independent native daemon voter processes and
both native/Axum public history reads. All old voters join before retained reopen;
the original occurrence completes attempt two, and loss of two voters refuses both
read paths. Only the daemon fixture differs from runtime source `17846604`; input
equivalence is recorded. The current fixture build, captured CLI, strict Clippy
and static checks pass. Four successful process roots/twelve disks and 119 backup
files are verified. Backend/VM are stopped with objects retained. See
[current results](progress.md#cg-17-cron-services-through-the-daemon-and-cli).

Keep cohort 99 **FAILED** and retain its process root/three disks: concurrent
daemon startup returned Fleet catalog conflicts. Current qualification uses the
existing ordered boot-admission workflow; the marker is not a quorum/readiness
proof. Automatic concurrent boot reconciliation remains open. No timeouts, quotas
or quorum/retained-restart assertions were relaxed. Voters use one SQL worker per
native process, not independent machines/Linux cgroups.

Next integrate draft Workflow PR [#169](https://github.com/crabbuild/cellar/pull/169)
with this newer service selector and run the combined primitive regressions,
especially Queue and SDK nested calls. Preserve alarm failure/FIFO ownership,
cron-only selection and explicit namespace minima. Then finish EventStream and
other adapters, cron deployment/clock/movement/wake and the CG-13/15/16 matrix.
Inventory remains partial; acceptance stays **13/17 tasks and 147/195 cases**.

## Previous ordinary cron checkpoint

Source `13b93404` implements the reserved ordinary cron service, autonomous
startup enrollment, backend-aware alarm installation, committed occurrence/history
before handler entry and signed linearizable history inspection. The read-only
framework SQL bridge fixes the first history query's `UnsupportedCapability`
without weakening command write checks or application table restrictions.

Cohort `CG-17-cron-read-13b93404-95` is **PASSED**: cron recovery passes
four native and four real-RustFS image/minimum configurations. All old voters
join before retained restart; the same occurrence resumes without requests,
retries a known failure and completes attempt three, while another expression
declines retry. The mutation/privacy guard, declaration refusals, ordinary Fleet
cron regression, optimized build, strict affected-target Clippy and static checks
pass. All 4,954 tracked inputs match the frozen source; 25 evidence files have
verified backups. Backend/VM are stopped with objects retained. See the
[cron checkpoint](progress.md#cg-17-ordinary-cron-startup-and-retained-recovery).

Keep cohort 94 **FAILED** with its logs, frozen executables and three voter
disks. Current success establishes the basic ordinary cron path only. The fixture
uses a 30-second callback budget and separate RF3 disks/one SQL worker per voter
in one process; it does not qualify independent Linux voters or release aborts.
Changed/removed cron contracts refuse. Deployment/clock/movement/wake and disk-loss
gates remain. The later service checkpoint above delivers cron-only selection and
the basic daemon/CLI path.
Workflow-specific schedules remain refused in the separate Workflow candidate.

Next close the Queue/cold target-S3 request failures and integrate the qualified
Workflow candidate on a new combined source, preserving the cron service and
alarm failure/FIFO ownership. Finish EventStream and the remaining adapters, then
the CG-13/15/16 recovery/release matrix. No complete primitive family is accepted;
totals stay **13/17 tasks and 147/195 cases**.

## Previous writer and Queue checkpoint

Source `15b9bf46` adds bounded FIFO admission and a shared original-deadline
fresh-authority wait. Diagnostic 85 confirms that the prior one-shot lookup
returned `NotReady`, then refused a public Queue producer before callback entry.
Writer position, physical admission, term/route/history checks and command IDs
remain required; temporary tracing is removed. See
[current results](progress.md#cg-17-fifo-writers-and-authority-readiness).

Cohort 86 is FAILED: deadline guards pass, then the third cold S3-minimum DLQ
warmup expires before load begins. Real RustFS and subsequent gates are unrun.
Cohort 87 is FAILED: all four interleaving configurations and both JSON RPC
images pass, then ordinary Queue materialized parent sequence 2 reaches its
original deadline. Extents are unrun. Logs and records have verified backups;
frozen binaries and six voter disks remain at their recorded workspace-volume
paths. No failed status is replaced by a later pass.
Strict affected-target Clippy, both builds, formatting, layout and dependencies
pass. The owned RustFS backend and VM remain stopped.

Next isolate cold target-S3 onboarding from the Queue parent deadline; keep
budgets/quotas unchanged and unknown mutation identities intact. The later cron
checkpoint above delivers its basic service while preserving the ordinary
configuration, retry, no-retry and history APIs. Workflow candidates in another
checkout remain unintegrated here. Full-family and combined
release gates remain open; acceptance stays **13/17 tasks and 147/195 cases**.

## Previous ordinary alarm failure checkpoint

Cohort `CG-17-alarm-unwind-9a6055bd-76` is FAILED: six exact selections pass,
then materialized Queue load fails with an ambiguous producer sequence-7
deadline. Extents load and ordinary native/Axum plus long-callback Queue are
unrun. Passing gates are native failure/restart (4/4 configurations), real RustFS
native/Axum failure/restart (8/8), full RustFS retry exhaustion (4/4)
and normal native/Axum alarms (8/8). Three Queue disks are retained. Runtime
failure behavior remains the implementation at `79f86a99`: rollback unsynced
writes, retain explicit checkpoints, commit fenced retry state and retire failed
activation memory. See [current results](progress.md#cg-17-ordinary-alarm-failure-retries).

Diagnostics 74/75 showed the observer timestamp preceded the panic hook, whereas
production starts backoff after catching the unwind. The fixture now observes
return/unwind with a Drop guard; timing assertions, quotas and original budgets
are unchanged. Temporary debug logging is removed. Every old voter is joined
before reopening retained disks, and pending retry resumes without client
traffic. Owning/native-exhaustion evidence retains its separate source 69.

Keep cohort 70 FAILED: its extents/S3 final Cancel returned an ambiguous
DeadlineExceeded. Cohort 74 also misses a callback-checkpoint budget. Their
causes remain unresolved even though current public cases pass. Never blindly
retry those mutations or erase failed controls. Setup-only cohort 73 received
HTTP503 before any Cellar test; subsequent setup requires a complete S3 probe.
All failed artifacts and disks remain retained; the owned backend/VM are stopped.

The later writer checkpoint above records that comparison and the current
Queue/cron priorities; the older snapshot does not establish a deadlock.
Complete target-S3 and pre-target-checkpoint binding/SQL/KV coverage, remaining
adapters and combined independent-Linux-voter/load/recovery/release gates.
Panic-abort process loss and controlled fresh-root contract cutover retain their
separate qualification requirements. Full acceptance stays **13/17 tasks and
147/195 cases**; no complete primitive family is accepted.

## Previous primitive foundation checkpoint

Source `25d81992` adds writer-release wakeups and yields private binding
maintenance only after proven SQL refusal before enqueue. Original deadlines,
physical reservations, exact authority and unknown outcomes remain mandatory.
Background archives use bounded committed-log tails; waiting S3 outputs select a
full checkpoint. See [current results](progress.md#cg-17-binding-deadlines-and-archive-tails).

| Gate at `25d81992` | Result |
| --- | --- |
| Live named bindings, original five-second source budget | Native **4/4**; real RustFS **4/4** configurations pass |
| Autonomous interrupted binding recovery and safe sequence sealing | Native **4/4**; real RustFS **4/4** configurations pass |
| Native public primitive/archive campaign | **PASSED**: 33/33 executed exact tests pass |
| Real RustFS campaign | **PASSED**: 22/22 executed exact tests pass |
| Public SQL/KV and ordinary alarms | RustFS SQL **4/4** plus **8/8** recovery; KV **4/4**; alarms **12/12** native/RustFS |
| Failed current selections | Native: none; real RustFS: none |
| Strict affected-target Clippy, format/layout, dependency/docs checks | **Pass** |
| Plan and qualification-runner unit tests | **44 and 16 pass** |

Current native selections include SQL/KV native/Axum and actual CLI, interrupted
SQL recovery, alarms, Queue, SDK source proof and archive safety. Real RustFS
passes binding/recovery and bounded Queue load, then the broader matrix. Keep all failed controls and disks,
including Queue load controls 50/55 and native binding control 58. The local
writer-release unit passes separately at `024b8080`; no full-family acceptance
comes from a component pass.

The backend and VM are stopped with objects retained, and source-pinned evidence
backups are verified. RustFS has one CPU/2 GiB; native RF3 voters have separate
disks/one SQL worker, not independent Linux failure domains. Flat archive
verification capacity, the older intermittent archive-deadline failure and the
combined release matrix remain open. Full-plan totals stay **13/17 tasks and
147/195 cases**; the generated implementation plan gains no accepted task here.

Next deliver ordinary alarm failure rollback/backoff/exhaustion and cron, then
Queue lifecycle, EventStream/Workflow and remaining adapters. Complete target-S3
and before-target-checkpoint binding/SQL/KV qualification and combined recovery
before full support.
Never mask a failed gate by raising its deadlines or admission limits.

## Previous competing enrollment checkpoint

Source `4d6f7d2f` waits for enrollment capacity only on proven local non-admission
or explicit SQL refusal before enqueue. Admitted waits retain initializer inputs,
preview, creation, route attempt and original deadline, and reacquire current
applied authority. Entered initializer errors and lost replies never re-enter
initialization. Quotas, markers and the shared ownership model remain unchanged.

The real TLS regression passes all six image/scenario combinations: matching
creation, conflicting incarnation and deadline expiry while the first initializer
is held. Eight existing enrollment safety tests and all six native SDK/binding/
recovery/alarm/archive guards pass, as do strict affected-target Clippy, static
checks and all 60 Python tests.

Live named bindings pass **7/8 native/RustFS configurations**. Materialized S3
still misses the original five-second parent deadline on sequence 2 after both
children return. Autonomous interrupted recovery and safe sequence sealing pass
**8/8**. Real RustFS enrollment proof and deadline/cancellation guards pass all
six scenarios. This supersedes any inference of reliable current-source live
binding deadlines from the older successful `9f6a5d08` run.

Keep cohorts `CG-17-enrollment-wait-4d6f7d2f-33` and
`CG-17-enrollment-rustfs-4d6f7d2f-35` **FAILED**. Queue still reaches its parent
deadline with ordinary admission full during a local enrollment wait. Three
Queue and three S3 binding voter disks are retained. Cohort 34 passes the
remaining native guards; its archive-deadline pass does not explain the older
intermittent failure. The RustFS Queue campaign remains unrun behind its native
gate. Earlier failed controls, logs and frozen executables remain backed up;
see [exact results](progress.md#cg-17-bounded-competing-enrollment).

Next close the live S3 binding deadline and Queue overlap/ownership path, then
finish SQL/KV target-S3 and interruption/lifecycle boundaries. Continue ordinary
alarm failure/backoff exhaustion and cron, broader Queue, EventStream and
Workflow, then the remaining adapters and combined recovery/release matrix.
Do not expand timeouts or admission banks to mask these failures. The owned
RustFS backend and VM are stopped with objects retained. Full-plan acceptance
remains **13/17 tasks and 147/195 cases**; no complete family is accepted.

## Previous native ingress and alarm checkpoint

Source `d22ef830` implements ordinary stateless named-cell RPCs through the
admitted shared-group pipeline and fixes alarm visibility in callbacks and
pinned queries. Declared configuration, namespace uniqueness, private-operation
refusal, original deadlines, immutable identities and source proofs remain
required. Use fresh compatible namespaces/matching voters for the private
ingress contract change; format markers remain 1.

Ordinary alarm qualification passes **12/12 configurations**: four native and
eight real-RustFS native/Axum configurations, across both images and Quorum/S3
minima. It covers follower-first cold-cell onboarding on a serving RF3 group,
rollback/cancellation, same-deadline replacement, pinned reads, stale Contexts,
autonomous interrupted retained restart and quorum refusal. Explicit namespace
grants precede forwarding. Cold Raft-group startup inside a three-second RPC
budget is not qualified; the operation deadline and HTTP client timeout remain
three and six seconds.

Current-source native SDK source-proof, named bindings and interrupted recovery
pass. Canonical real-RustFS SQL SDK/operator/actual CLI passes **4/4**
configurations plus **8/8** interrupted success/error recovery configurations.
KV SDK/operator/CLI passes **4/4**, including 25-MiB values, expiry, retained
restart, outages and quorum refusal. Strict affected-target Clippy and static
checks pass, with 16 runner and 44 plan tests; unchanged owning checks retain
their verified source equivalence.

Keep `CG-17-alarms-d22ef830-24` **FAILED**. Queue's existing regression fails
with uncertain target enrollment; frozen pre-change `9f6a5d08` reproduces the
identical command/child refusal in `CG-17-alarm-guard-controls-d22ef830-25`.
The current archive-deadline guard times out waiting for retained S3/idle SQL;
the frozen predecessor passes, so this failure remains unresolved. Neither is
erased by the successful alarm/SQL/KV suites. Those existing guard harnesses
did not preserve failure disks. Logs/executables and verified workspace backups
remain; all 42 alarm-control disks from failed cohorts 20–23 are retained.
The owned backend/VM are stopped with objects retained. See
[current results](progress.md#cg-17-ordinary-native-ingress-and-durable-alarms).

Next resolve these guards, then implement ordinary alarm failure/backoff
exhaustion and the cron deployment/occurrence adapter on the existing shared
callback owner. Continue broader Queue lifecycles, EventStream and Workflow,
binding target-S3/large-call and movement/wake recovery, external-object closure
and remaining adapters. Combined Linux voter/load/crash/disk-loss qualification
still gates release. No complete family is accepted: **13/17 tasks and 147/195
cases** remain the full-plan totals.

## Previous KV and binding checkpoint

Runtime source `9f6a5d08` skips ineligible archive prefixes and finishes quiet
maintenance without replaying an unchanged head. Advisory maintenance cannot
settle outputs or advance compaction; actual physical/receipt proofs, initial and
restart verification, original deadlines, ownership and quotas remain intact.
The earlier parked binding I/O/writer phases remain in use.

All **25 selected runtime tests pass**. Named bindings and interrupted recovery/
safe sequence sealing each pass **8/8 native/RustFS configurations**, including
the original five-second materialized S3 source. Enrollment sharing passes eight
image/backend/minimum configurations with one physical slot and separately
admitted responses while uploads are forbidden. Native SQL passes both images.
The canonical real-RustFS SQL suite passes four native/Axum SDK/operator/CLI
configurations and eight interrupted success/error recovery configurations.
Canonical RustFS KV passes all four native/Axum configurations, including expiry,
25-MiB SDK/CLI values, retained restart, outages and quorum refusal.

Evidence: `CG-17-archive-maintenance-9f6a5d08-17`,
`CG-17-foundation-9f6a5d08-18` and `CG-17-kv-capture-1bda606a-19`.
Keep cohort 18 **FAILED**: SQL passes, but the strict verifier rejects KV's
interleaved successful test output. Qualification-only `1bda606a` uses captured
diagnostics, preserves the exact parser and all runtime assertions, and passes
the canonical rerun with identical runtime/CLI hashes. Its 13 runner tests and
44 plan tests pass, alongside the runtime's strict affected-target Clippy,
format/layout, dependency and docs checks. Prefix-only cohort 15 and the frozen
old enrollment control 16 also remain failed. Workspace evidence/binary backups
are verified; three prefix-control failure disks remain. The owned backend and
VM are stopped with objects retained. See the
[current results](progress.md#cg-17-archive-proofs-and-public-sql-and-kv).

Next qualify ordinary alarms and implement cron on the shared callback owner,
then EventStream and Workflow; retain Queue's separate `9498029b` qualification.
In parallel delivery scope, SQL/KV need target-S3, before-child-completion and
interrupted large-call cases, movement/wake and verified external-object
dependencies before disaster admission. Root-aware reclamation, independent
Linux voters and combined release gates remain required. No complete primitive
family or new task is accepted by this scoped cohort; plan acceptance stays
**13/17 tasks and 147/195 cases**.

## Previous KV streaming checkpoint

KV configuration/grants, SDK and native/Axum ingress, authenticated operator/CLI,
revision conditions, expiry and immutable full-size value transport are implemented.
Source `bc7284b1` polls only proven payload I/O while SQLite stays parked, avoiding
image reopening on stream readiness. Storage and application continuations still
require a resumed writer. Callback/queue readiness directly unparks the existing
SQL owner. No worker, queue capacity or per-cell task is added; proof, fencing,
original deadlines and synchronous cancellation ownership remain intact.

The asynchronous-fragment regression, source-proof/cold-enrollment regression
and complete native KV drill each pass **2/2** images. The old asynchronous
control fails both payload deadlines under the same limits. Native named
bindings pass **3/4** Quorum/S3 configurations; materialized S3 still expires
after child return. Interrupted recovery/sequence sealing passes **4/4**.

The canonical one-CPU/2-GiB RustFS KV suite remains **1/4; FAILED**.
Axum/extents passes the complete SDK/actual-CLI drill, including 25-MiB values,
restart, provider/archive failure and quorum refusal. Native/materialized misses
autonomous expiry, native/extents a public contract deadline, and Axum/materialized
the CLI large-GET body deadline. A sequential old/current frozen native control
then fails both large puts on old `83150c51` and passes the full drill **2/2** on
current `bc7284b1`. The failed canonical cohort is retained; that diagnostic
control does not establish stable cold-start/deadline qualification. See the
[current results](progress.md#cg-17-proven-payload-io-and-sql-worker-readiness).

Evidence: `CG-17-kv-parked-io-bc7284b1-08`, old/current controls
`CG-17-kv-old-control-83150c51-09` and `CG-17-kv-current-control-bc7284b1-10`,
and the preceding `05`–`07` diagnostic/fragment controls. Source inputs, frozen
executables/CLI, complete logs and failure disks have verified workspace backups.
Strict affected-target Clippy, format/layout, dependencies/docs and 69 Python
checks pass. The owned backend and VM are stopped with objects retained.

Next reduce materialized S3 source-proof latency, stabilize cold/expiry and the
complete original-budget RustFS suite, then verify trusted external-object
dependencies before disaster admission. Finish SQL/KV lifecycle coverage and
the shared callback adapters below. Full family acceptance stays open; retain
the earlier deadline failures and chained twenty-second load control.

## Current Queue checkpoint

Source `9498029b`, including KV and RPC deadline separation, repeats the
`a5f65e79` canonical real-RustFS `queue-primitives` pass:
**6/6 exact tests, 12/12 image configurations**. It covers native/Axum public
SDK/CLI, cohosted producer/consumer/storage-only DLQ schemas, stale consumers,
partial retry, active purge, lost cross-group S3-DLQ completion, retained
restart, retention replay, quorum refusal, 65-second callbacks and bounded load.
See [results](progress.md#cg-17-queue-qualification-with-kv-and-rpc-integration)
and the [contract](queue-durable-work.md).

The kernel holds one physical callback per cell within two node-wide slots and
one byte ceiling. Pending earlier Queue wakes coalesce; claimed/rearmed work
always gets a new generation so late completion cannot erase obligations.
Ordinary alarms keep replacement semantics. Callback budgets are separate from
five-second control RPCs, default to 300 seconds and stay bounded to 300 seconds.
Public routing keeps its sixty-second maximum. The earlier private digest change
requires fresh compatible namespaces/matching voters; markers remain 1.

Load is four producers, two requests in flight, one SQL worker per node and
small eight-message batches: 528 distinct deliveries per image, including a
16-message archive-refusal burst. Batch enqueue p99 is 1487/1107 ms. Scope is
host-native RF3 and one-CPU/2-GiB RustFS. Setup observes initial archive coverage;
cold S3 first use and four-in-flight controls were not rerun after their failures.
Clock/configuration/deployment removal, full-size payloads, movement/wake,
all-voter disk loss and independent Linux voters remain gates. Full CG-17
remains open; recorded plan acceptance is **13/17 tasks and 147/195 cases**.

Canonical artifacts: `/Volumes/Workspace/crabbuild-target/cellar-queue-merged-rustfs-9498029b-01`.
Hash-verified ignored copy: `.cellar/cell-groups-evidence/CG-17-queue-merged-9498029b-01`.
The `da66d967` follow-up changes only docs and the separate RPC regression;
production and Queue fixture inputs match the qualified pin.
The `fe4cd801` failed load control, frozen binaries and three voter disks remain
in the preceding `cellar-queue-expanded-rustfs-05` cohort. Use the shared owner
for subsequent expiry/cron/EventStream/Workflow work; add no per-idle-cell tasks.
Backend shutdown is recorded separately and retains all objects.

## Current immutable payload checkpoint

At `41a19a24`, the new namespace-bound immutable payload store passes its owning
native protocol selection and canonical real-RustFS selection (**2/2**). The
RustFS runner uses one CPU/2 GiB and records no Raft voters or image modes.
Evidence is `CG-17-payload-41a19a24-01`, including the frozen executable. The
standard backend preparation hit Docker address-pool exhaustion; the retained
record explains completion on the existing bridge under the actual captured
owner/loopback/limit checks. Both backend and VM are stopped; volumes remain.

The layer confirms immutable bytes after ambiguous conditional writes, verifies
bounded complete bodies, shares one original deadline across publication stages
and retains byte admission with returned bodies. Old incarnation references can
be read by a fresh incarnation of the same logical cell. It has no collection
operation, keeping old recovery cuts safe while a root-aware collector remains
unfinished. This proves neither Raft admission nor complete payload recovery.
See the [contract](payload-storage.md) and [results](progress.md#cg-17-immutable-external-payload-publication).

The ordinary KV service is now implemented; its current qualification and blockers
are above. Full-size source-intent/envelope budgets, verified external-object
recovery closure and root-aware collection remain required. No collector may
protect only current KV rows: retained images, receipts, readers, pending uploads
and interrupted turns remain roots. See the [payload contract](payload-storage.md).
Task/case acceptance stays **13/17 and 147/195**.

## Previous interrupted SQL recovery checkpoint

The SQL recovery drill now covers a parent lost after an independently durable
SQL success or rolled-back error but before source completion. It verifies exact
source checkpoint counts, private-write rollback, preserved parent uncertainty,
one callback execution, autonomous obligation settlement and a subsequent fresh
SQL call across both images and Quorum/S3 sources. It uses ordinary SDK, managed
RF3, source queries and authenticated SQL operator paths.

The first cohort at `bf19176f` passes **13/16**: native **7/8**, RustFS **6/8**.
Native extents/S3/error reaches settlement then times out on its fresh call;
two RustFS materialized/Quorum cases fail startup before interruption. Logs and
the three native failure disks are retained in `CG-17-sql-recovery-bf19176f-01`;
the former fixture dropped the two startup cases' disks.

At `b3aacf7a`, failed managed activation cancels/joins all started node owners,
closes their Raft handles and retains disks, while preserving the original error.
The focused failed configuration passes once; the full native matrix is **7/8**
with a cold SQL setup deadline failure. The full matrix is **14/16**: RustFS is
also **7/8**, with a materialized/S3/write inspection deadline after restart.
These passes do not establish a causal fix for earlier timeouts. Evidence is
`CG-17-sql-recovery-b3aacf7a-02`, with a workspace backup and linked failed control;
the owned backend and VM are stopped. The independent SQL
minimum remains Quorum; source requests vary Quorum/S3. Budgets and quotas stay
unchanged. No complete family or release gate is accepted.

The new canonical `ordinary-sql-bindings` RustFS suite selects native/Axum SQL
and interrupted recovery, freezes the actual CLI, records the CI test profile
and retains failed cases under `--keep-going`. Its inventory is verified, but
the canonical one-CPU-backend suite has not yet executed end to end. These scoped
campaigns used two CPUs and 2 GiB for RustFS and native in-process RF3 voters.

Next resolve the deadline/startup gates and complete SQL target-S3, before-child-
completion and movement/wake/archive/disaster scenarios. Continue grouped KV
feature delivery and the remaining execution/payload adapters; do not replace
full compatibility with a narrower SQL-only contract.

## Previous SQL operator, CLI and Axum checkpoint

At `979addd0`, the scoped SQL SDK/operator drill passes **8/8** native/RustFS,
native/Axum-owned-listener and image configurations. All four RustFS configurations
execute the actual CLI, including migrations, JSON row output, idempotent apply
and refusal to retry a mutation after its committed reply is lost. Every complete
configuration includes rollback, private-contract refusal, revoked/restored
namespace grants, retained restart, receipt replay and quorum refusal.
The two existing native SQL tests and strict all-target Clippy pass.

The authenticated private `/runtime/` adapter uses the managed SQL owner and
bounded fixed client stream. Console work owns a savepoint inside the Raft
command. `--entrance NODE=HOST:PORT` bootstraps the CLI without Fleet node leases.
No weaker fallback or deadline/quota increase is introduced. The SQL schema
digest changes; use fresh compatible namespaces and matching voters.

Evidence is `CG-17-sql-operator-979addd0-04`, with frozen binaries, a workspace
backup and preceding failed control records. Controls at `1747923b` and
`6bf89f31` retain cold SQL race timeouts; the latter also found the CLI/SDK test
ledger collision. The corrected fixture isolates and verifies the CLI ledger.
The final cohort records build/setup writeback barriers before runtime cases.
Its pass does not establish a causal contention fix or a sustained-load SLO.
RustFS used two CPUs and 2 GiB; voters shared one native macOS process. The owned
backend and VM are stopped.

Next qualify SQL interruption, movement, wake, archive outage and disaster
recovery, sustained contention and independent Linux voters, then implement
grouped KV revision/expiry/alarm/payload semantics. Full primitive and release
acceptance remains **13/17 tasks, 147/195 cases**. The generated implementation
index still matches `tasks.json`; full historical plan preflight still lacks
CG-01 evidence. See the [SQL result and limits](progress.md#cg-17-authenticated-sql-operator-cli-and-axum).

## Previous binding deadline and recovery checkpoint

At `d1f8535f`, the basic binding runtime gate passes: public SQL **4/4**, ordinary
bindings **8/8** and interrupted-binding recovery **8/8** across native storage and
real RustFS, both image forms and Quorum/S3 sources. The formerly failing RustFS
materialized S3 post-recovery `Again` and ordinary S3 Relay configurations pass
their original deadlines. See the
[current checkpoint](progress.md#cg-17-s3-proof-scheduling-and-joined-retirement).

One bounded node-wide proof batch shares a live admitted verification while
publication waits for predecessor cleanup. Exact receipt, birth and journal
checks remain. Shutdown joins proof/publication work and attempts unretained
retirement debt before closing its store. The held-cleanup regression passes on
both backends/images; all seven existing native archive safety commands and real
RustFS unproved-output refusals pass. No quota or request budget increases.
Locked builds, strict all-target Clippy, 32 distinct owning/registration/native-SQL
checks, 57 verifier tests and repository checks pass at this source.

Evidence is `CG-17-binding-retirement-d1f8535f-06`, with frozen binaries, a workspace
backup and the complete preceding control chain. The backend and VM are stopped.
Voters shared one native process; independent Linux/load and combined lifecycle
qualification remain required. No full family is accepted: **13/17 tasks,
147/195 cases**. Full CLI plan preflight still lacks historical CG-01 evidence.
Next deliver SQL operator/CLI/Axum and SQL recovery, then full KV semantics and
the remaining primitive adapters. The generated implementation index remains
consistent with `tasks.json`.

## Previous bounded SQL ownership checkpoint

At `b233dfbb`, stateless native SQL reuses one durable client stream per database
history. Each call carries a fresh nonce. A colliding sequence advances only
when a fresh quorum query proves a different immutable request consumed it.
Absent, pruned and matching receipts preserve uncertainty. Normal outbound RPC
admission and request normalization now apply; admitted SQL business commands
retain the ticket in the controller after their response waiter is dropped.

The public SQL drill passes **4/4** native/RustFS configurations with a four-client
ceiling and identical racing inserts. Retained restart, rollback, exact errors
and quorum refusal pass under the original three/five-second budgets. The
same source passes the locked build and strict all-target Clippy. Interrupted
binding recovery passes **7/8**; see the
[checkpoint](progress.md#cg-17-bounded-stateless-sql-ownership) for exact failures
and limits. Earlier S3 deadline and clean-stop failures remain retained release
gates; a later passing configuration does not establish their cause or resolution.

First fix the RustFS materialized S3 recovery deadline: the post-recovery `Again`
request at parent sequence 4 is still ambiguous. Then deliver SQL operator/CLI
and Axum paths, SQL-specific recovery and KV with revision conditions, expiry,
durable alarms and payload publication. Complete the
remaining primitive adapters and combined release gates before claiming full
support or default cutover. Recorded acceptance remains **13/17 tasks, 147/195
cases**; no complete primitive family is accepted. Historical full CLI plan
preflight remains blocked by a missing CG-01 evidence record.

## Previous stateless SQL checkpoint

Source `5a36ca8d` adds node-owned stateless native `Context::sql` dispatch and
bounded reconciliation of competing first creators. Warm bindings also reuse
charged range-cache/applied-voter metadata, with counter and source-mutation
oracles preserving target authority and cold discovery. The public HTTP and existing
Raft-cell SQL drill passes 4/4 native/RustFS image configurations; interrupted
binding recovery passes 5/8 (native 4/4; RustFS 1/4). The combined runtime gate
is **FAILED** on two S3 deadline checks and a Quorum retained-restart clean-stop
assertion. Their causes remain unresolved. Build, codec, registration, native SQL,
strict all-target Clippy, formatting, layout, dependency and documentation checks
pass. See the
[checkpoint](progress.md#cg-17-stateless-native-sql-ingress) for exact scope,
failed controls, evidence and the unchanged three/five-second budgets.
The reviewed source anchors match and plan/verifier unit tests pass; full CLI
preflight cannot complete because a historical CG-01 evidence record is absent.
Retain that failure rather than recreating evidence or weakening validation.

First resolve the current-source binding deadline and clean-stop failures without
weakening the existing gates. The next SQL blocker is bounded ingress identity
ownership: fresh per-call client IDs consume permanent target client floors,
eventually reaching the configured limit. Include ordinary outbound RPC admission
and accounting. Preserve exact replay, ambiguity, admission and sequence fences
across restarts; quotas remain unchanged. Then wire direct SQL operator/CLI
HTTP and finish SQL interruption/movement/wake/archive/disaster qualification,
followed by KV expiry, alarms and payloads. The ordinary S3-source deadline gate
and all other primitive/recovery/release gates remain open. No complete family is
accepted: **13/17 tasks, 147/195 cases**. Owned RustFS and its VM are stopped.

## Previous SQL feature checkpoint

Source `b82970a5` implements normal SQL bindings from Raft cells through a
runtime-owned reserved service in a separate shared group. The public drill passes
4/4 native/RustFS image configurations with different caller/database leaders,
explicit namespace grants, SQL error/rollback checks, retained restart, replay and
quorum refusal. The same source passes two codec tests, 15 registration checks,
two native SQL tests, all eight interrupted-binding recovery configurations,
strict all-target Clippy and repository checks.

A reply codec fix preserves durable remote error envelopes without admitting them
as request arguments or allowing capability replies. The owned RPC schema digest
changes; retain format markers at 1 and use compatible fresh namespaces/voters.
The SQL service and native callers refuse Fleet fallback. Stateless SQL ingress
still needs its group adapter. Read/write process grants remain explicit trusted
host configuration and must follow verified boot discovery on startup/restart.

Evidence is `.cellar/cell-groups-evidence/CG-17-sql-bindings-b82970a5-01`, with a
workspace backup, frozen binaries and failed controls. The owned RustFS backend
and VM are stopped. No complete primitive family is accepted: 13/17 tasks and
147/195 cases. See the [SQL checkpoint](progress.md#cg-17-grouped-sql-bindings-and-durable-rpc-errors).

## Previous binding recovery checkpoint

Source `2aca4c6b` adds a bounded handoff of live archive coverage to proof requests
that arrived during background publication. It reuses the actual independently
verified image and its existing pool admission, with fresh birth/journal and exact
receipt checks. A different group, uncovered successor, idle queue, retirement or
shutdown releases the handoff. There is no idle group cache or budget increase.

The owning regression passes in both image forms on native storage and real
RustFS. Its corrected baseline at `af49a4bb` independently verifies cut 5, then
fails the original five-second proof deadline with 667 refused chunk reads.
Earlier controls used a gate that also stopped reservations before verification;
retain those artifacts but exclude them as redundant-replay evidence. The new gate
asserts that the publication covers the requested receipt position.

The locked build, six native archive/S3 checks, four managed shutdown/restart
checks, final strict all-target Clippy and repository checks pass. Interrupted
binding recovery remains 8/8 across native/RustFS, both image forms and Quorum/S3
sources. Ordinary bindings pass 3/4 natively and 2/4 with RustFS. Every
Quorum-source configuration passes; native extents S3 and both RustFS S3 forms
still miss the first Relay deadline. The combined cohort remains FAILED, with no
complete primitive family accepted: 13/17 tasks and 147/195 accepted cases.

Evidence is `.cellar/cell-groups-evidence/CG-17-binding-handoff-2aca4c6b-02`,
including the corrected control, frozen executables, all failed setup controls,
exact commands and nine failed voter disks. Prior cohorts remain retained.
The owned RustFS backend and source VM are stopped; the default VM is unchanged.
See the [checkpoint](progress.md#cg-17-live-archive-proof-handoff).

## Immediate feature priorities

1. Finish SQL-specific interruption, movement, wake, archive outage and disaster
   qualification, plus sustained contention and independent Linux voters. The
   authenticated operator/CLI and Axum-owned-listener paths pass the scoped
   `979addd0` cohort; earlier cold-race timeouts remain retained. Preserve bounded
   identities, normal outbound
   admission, exact error/replay behavior and refusal of weaker fallback.
2. Deliver the grouped KV service with revision conditions, expiry, durable
   alarms and external-payload publication/collection. Its existing Fleet
   activation epochs cannot authorize group-owned payload work. Complete the
   family before advertising its full Quorum contract.
3. Connect ordinary alarms/cron, Queue, EventStream and Workflow to committed
   due-work discovery and fenced settlement, resuming without client traffic.
4. Complete filesystem/payload/WebSocket/provider adapters and the combined
   recovery/release matrix. All CG-17/15/16 gates remain required; no narrower
   supported scope or weaker durability fallback replaces them. Rerun the now
   passing basic binding matrix in that complete fault and capacity profile.

The fixture now stops after the target's durable checkpoint and concurrently
polls the original response during retained restart. Final closure still uses the
strict existing helper. The corrected temp directory is uniquely owned under
`/Volumes/Workspace/crabbuild-target`; the earlier long path exceeded macOS's Unix
socket limit. A zero-test effect-scan filter was rejected; the corrected exact
selection passes. Both failed controls remain in the evidence cohort.

The former workspace root
`/Volumes/Workspace/crabbuild-target/cellar-cg09-operator-continuity.NIVQ3e`
was removed earlier. Git preserves source and historical summaries, but raw
artifacts under that removed root are unavailable. Current artifacts use the
checkout-specific `cellar-cell-group-effects-binding-seal-5323c59e` target and its
independent frozen binary copies. Never clean another checkout's artifacts.

## Current archive publisher and named-binding checkpoint

Production code at `202c0452` uses leader-preferred managed archive publication,
independent follower prefix verification and 100 ms bounded retry/coalescing on
the existing controller timer. Explicit single-replica archivers keep their
publication mode. All 14 selected native commands pass at this source, including
ordinary RPC/SDK/Storage and the unchanged named-binding case. All six existing
primitive RustFS commands and the new follower-prefix case pass. The RustFS
named-binding case still fails its first materialized S3-source request.

At `9e02f3f6`, only the two binding test files change: report all four independent
configurations and fail on any failure. Both native and real RustFS now establish
Quorum binding coverage in both image forms; S3 source requests fail in both.
Keep all original deadlines/assertions and the complete failed matrix. The older
native complete pass is not a waiver. Both owned RustFS runs are cleanly stopped.
See the [checkpoint](progress.md#cg-17-leader-archive-publication-and-quorum-binding-checkpoint)
and [adapter contract](named-bindings.md).

Next implement interrupted-intent recovery and target sequence sealing using the
bounded committed-work owner. Persist the original physical GroupHistory and
term alongside logical origin/identity/input/policy/expiry; term alone cannot
fence movement to another group. Target sealing needs current ownership and
same-cell SQL admission, must detect live/parked continuations, and may return
existing complete/partial consumption or atomically consume an unused sequence
without business execution. Partial outcomes remain typed unknown. Source lane
release needs a durable settlement proof. Never replay an unfinished arbitrary
Rust callback, infer non-commit from receipt absence, or retarget an unknown old
incarnation. Then deliver SQL/KV bindings and committed due work for alarms/cron,
Queue, EventStream and Workflow. Preserve the S3-source deadline and complete
lifecycle/provider/release gates; no complete primitive family is accepted.

## Current Storage erasure and SQL batch parsing

At `2f6b7735`, transactional `Storage::delete_all` preserves the reserved Raft
protocol namespace, receipt/client floors and effect metadata. It refuses pending
native/Raft deliveries, retains filesystem guards, restores foreign-key policy
and keeps the command authorizer installed. The eager SQL adapter now uses
SQLite statement boundaries, fixing dependent DDL without a final terminator and
read results discarded by quoted/comment semicolons.

Four owning native selections and the exact real RustFS Storage case pass with
the same primitive executable, both image forms and original budgets. Strict
affected-target Clippy and repository checks pass. Owned RustFS and its VM are
stopped. Evidence, five earlier owner checks, original failed version-oracle and
SQL-batch controls, binary/source hashes and shutdown proof are retained under
`.cellar/cell-groups-evidence/CG-17-erase-2f6b7735-01`. This is a component pass;
the full six-case RustFS campaign and CG-17 family/release gates remain open.
See the [checkpoint](progress.md#cg-17-transactional-business-state-erasure).

Next implement bounded live-cursor ownership through same-cell dispatch and
resolve the existing RPC/SDK deadline failures without increasing budgets. Then
extend ordinary typed RPC and admitted named cell/SQL/KV bindings through the
shared source-proof and target-dispatch owner, persisting original child
identities before dispatch. Keep target generation, operation grants, deadlines,
retry outcomes and independent durability. Complete committed due-work discovery
and fenced settlement for alarms/cron, Queue, EventStream and Workflow before the
remaining payload/filesystem/provider adapters and full lifecycle matrix.

## Current SQL cursor implementation

Source `89fe63fb` adds execution-owned lazy SQL cursors, finite count/statement
budgets, safe out-of-turn cancellation, unfinished-write publication refusal and
invocation-specific SQL/KV tokens from constructor-cached Storage. At `d8974158`,
four owning native selections and strict Clippy pass in both image modes. The
paired native/Raft schema-rollback/deferred-error oracle corrects the original
RPC test's invalid expectation while preserving its separate root-checkpoint
success assertion. Live VM fault gates and capacity-before-mutation checks pass.
Original failed `89fe63fb` and passing `d8974158` binaries/logs remain retained.
At `3f1fd59d`, the awaited sync/cursor extension and three fresh native
selections pass with strict Clippy and repository checks. The real RustFS
campaign fails RPC's S3 sync observer and recursive SDK child deadlines; its
other four cases pass. Evidence is retained under
`.cellar/cell-groups-evidence/CG-17-sql-cursors-3f1fd59d-control-03`.
Contextual source `c71d1121` passes the full RPC rerun but fails SDK at an earlier
Quorum-source observer wait; it does not reproduce the same recursive failure.
Source `10e3aea9` identifies SDK gate 1 after the first target/source observation;
the original parent deadline also expires. The phase-probed follow-up passes all
SDK configurations and therefore establishes no cause. Diagnostics 05/06,
original binary/patch hashes and owned shutdown are retained separately; the
probe is removed. Do not select a speculative runtime fix or waive the failed
campaign. Keep all original budgets, ambiguity and callback replay rules.

The next feature boundary is complete Storage and ordinary bindings. A live SQL
VM currently makes `ActiveCommand::can_park` return false; qualify a cursor held
through same-cell recursive SDK dispatch and implement bounded connection/image
ownership as required. Preserve the original invocation, latest committed state,
no exposure of another callback's private writes, term fencing and joined close.
Generation-aware named/typed bindings need durable child identities before
committed due work and family adapters can be completed. A Raft-specific
`delete_all` implementation now preserves receipts/client floors, uses an inner
savepoint and retains the authorizer and existing filesystem/outbox guards.
Its scoped native and real RustFS Storage qualification passes at `2f6b7735`. See the
[erasure checkpoint](progress.md#cg-17-transactional-business-state-erasure).
Alarm/work adapters also need logged
generations and committed discovery rather than native local timers or SQLite
randomness. Keep these main features ahead of optional optimization. See
[progress](progress.md#cg-17-sql-cursor-execution-ownership-qualification-pending).

## Published design scope

CG-17's [primitive compatibility contract](qualification.md#full-primitive-compatibility-cg-17)
defines eight packages and 32 required cases. It is in progress and gates CG-15/16
acceptance. The [CG17-01 checkpoint](progress.md#cg-17-checkpoint-primitive-coverage-admission)
delivers the starter catalog and CI/acceptance verifier. The
[suspended RPC checkpoint](progress.md#cg-17-suspended-cell-rpc) lets
ordinary JSON RPC retain one private Storage transaction across polls
while other cells use the same worker. Registered queries use pinned
committed Storage. The [independent transaction checkpoint](progress.md#cg-17-independent-rpc-transaction-checkpoints)
adds root quorum/S3 checkpoints and durable unfinished-invocation receipts.
The RF3 public case at `77075d36` passes both image modes, partial failure,
leader transfer, pending lookup, fresh sequence admission and unpolled-response
replay. Nine exact native selections pass. Basic requests retain five-second
deadlines; the six-commit conformance request declares twenty seconds upfront.
The [ordinary Storage sync checkpoint](progress.md#cg-17-ordinary-storage-sync)
at `6daed3cc` adds ordered sync with bounded ownership and exact quorum/S3 proof.
Five exact native selections and the matching real-RustFS RPC case pass, including
both image modes, partial failure, dropped sync futures and live term replacement.
The owned backend/VM is stopped. Full primitive and performance qualification
remain open. [Persistent native activation](progress.md#cg-17-persistent-native-activation)
passes nine scoped native cases at `435ecf01`, including global capacity across
two SQL workers, real idle expiry, leader fencing and retained RF3 restart.
Both exact RustFS RPC/activation cases pass at the same source and executable
hash. The owned backend exits zero without OOM and its VM is stopped. Source `ae64adeb` compiles declared deployment variables into ordinary factory
definitions and refuses unsupported adapter declarations before activation;
the fourteen owning host tests, nine exact native selections, two real-RustFS
cases and existing public daemon campaign pass at `f09613c1`. Strict all-target
Clippy and repository checks pass; owned RustFS and its VM are stopped. See the [configuration checkpoint](progress.md#cg-17-declared-native-deployment-configuration).
The [same-cell interleaving checkpoint](progress.md#cg-17-same-cell-rpc-interleaving)
at `3150398c` adds writer-free suspension between proven roots, latest-image
resumption on the original native instance and original pending receipt checks.
Private DML/DDL and open callbacks stay exclusive. Leader loss and joined stop
cancel parked work; retained RF3 restart restores the first root without replaying
the lost continuation. Twenty-four selected native tests and three exact real
RustFS cases pass with matching primitive executable hashes and both image modes.
The new case also runs both Quorum and explicit S3. Owned RustFS exits zero without
OOM and its VM is stopped; constrained voters and the full compatibility matrix
remain separate gates.
Canonical dependent SDK dispatch now passes the
[current checkpoint](progress.md#cg-17-dependent-canonical-sdk-dispatch) at
`fcab2005`. Commands, queries, receipt inspection and enrollment capture bounded
target admission before source quorum/S3 proof, then preserve independent target
policy, original identity and deadline. Owned child work survives a dropped
response. Recursive forwarding parks the source writer; only a proven
pre-enqueue writer refusal can wait, while an admitted callback error never
replays. Twenty-five selected native tests, the existing production daemon/CLI
campaign and four real-RustFS cases pass with matching primitive executable
hashes. Strict all-target Clippy and repository checks pass. The owned backend
exits zero without OOM and its VM is stopped; failed controls are retained.
The [Storage cursor checkpoint](progress.md#cg-17-storage-keyset-cursors) adds
public KV keyset iteration to Raft commands and committed queries at `3200321f`.
Three owning native selections, focused strict Clippy and all six exact
real-RustFS primitive cases pass at runner source `2f42cb5f`; its Rust/build
inputs are unchanged. The owned backend exits zero without OOM and its VM is
stopped. Source/log/binary hashes and shutdown proof are retained under
`.cellar/cell-groups-evidence/CG-17-cursors-2f42cb5f-01`. The earlier intermittent
materialized-S3 interleaving failure remains unresolved. No complete CG-17 family
or release gate is accepted by this checkpoint.
Next finish Storage lifetimes, generation-aware ordinary named/typed bindings
with durable child identities, other output/dispatch
adapters and the compiled export/deployment audit. Binding delivery spans
`NativeCellFactory::context`, `Registry::validate_configuration` and the typed RPC
catalog: deployment declarations still treat those factories as Fleet classes.
Complete binding/provider configuration and carry generation authority through shared dispatch,
then deliver committed due work and family adapters. The catalog remains partial
and CG-17 acceptance stays open. CG-13 can progress
independently and still gates task acceptance. The [TiKV optimization proposal](tikv-informed-optimization.md)
builds on accepted CG-11/12 foundations and introduces additional optimization
oracles. Delivered routing and fresh ReadIndex work is recorded in
[optimization progress](optimization-progress.md). Read the latest [progress](progress.md)
for the signed fence/controller checkpoint before using the earlier source-specific
recovery entries below.

## Current combined source

PR #166 integrates committed optimization source `19982a1b` with the recovery
branch at `79f2ccc5`. All 63 selected unit/native cases and focused strict Clippy
pass with the CI test profile, including the cached-source published-child SQL
regression in both image modes. The merge preserves the sealed-source routing
fence and exact reserved-child publication authorization. See [progress](progress.md)
for source, executable and log records. Matching peers and clients require a
rebuild for the response-format cutover. Uncommitted work in other optimization
checkouts was not included.

At `b85c609c`, the combined source passes three real RustFS suites in both image
modes: closure selection, original SDK command retries and uncertain outbox
recovery. The retry regression exposed a real one-operation verification conflict;
the controller now shares a still-live admitted proof and separates covered output
from pending hold retirement. Seven archive safety cases and full strict
all-target Clippy pass. The strengthened exact-result test requires covered reuse
without upload and blocks an uncovered successor until the final consumer drops.
Budgets and deadlines are unchanged. See the
[current-source checkpoint](progress.md#cg-13-checkpoint-held-receipt-replays-and-current-source-rustfs)
for executable hashes, failed controls and scope. Owned RustFS exits zero without
OOM and its VM is stopped; target/default VMs are unchanged.

Next implement stable managed-group recovery admission/selection. The managed
selection API currently requires an owned topology transition; direct group
recovery preparation refuses managed births. Preserve exact Fleet/directory roots,
old-host fencing and fresh incarnations without staging an artificial transition.
Three CG-13 entry points remain missing: `managed_disaster_blocks_old_lifecycle`,
`fence_all_possible_old_writers` and `all_disks_deleted_restore_all_cells`.
Complete all six gates and the full 256-cell/five-node `rustfs_disaster` profile.
Current-source native fencing-contract runs do not replace permanent Docker launch
revocation or constrained voters. The earlier four-run Docker campaign below
remains pinned to `320a40ce`. CG-17 implementation and all remaining OPT acceptance
gates stay open. Acceptance remains 13/17 tasks and 147/195 cases.

## Current CG-13 disk-erasure recovery delivery

At `320a40ce`, the normal managed Docker driver passes published and unpublished
split recovery in both real RustFS image formats on one image/binary. Published
runs restore both child histories with newer S3 tails; unpublished runs restore
the parent. Every run permanently fences and deletes all five source voter disks,
refuses old restart attempts, restores on a different actual VM, commits fresh
quorum and verifies SQL/receipts, old-token refusal, fresh S3 writes, retained
restart, retirement and joined shutdown. See [progress](progress.md) for exact
pins, durations, resource limits and retained failures.

Source-cached SDK handles now pass receipt replay, fresh writes and linearizable/
minimum-version reads before child Fleet promotion. Discovery and its receiver
verify the exact owned publication and birth while children remain reserved;
actual serving still requires activation/quorum and explicit origin grants.
General enrollment and partition authority remain live-history-only. The focused
native case uses optimization level 0; complete release-profile qualification
remains open.

Preparations remain sequential under the one-operation recovery pool. Release
inputs only after the known seed result, and retain two bounded exact-release
receipts. Unknown seed replies retain their original inputs. Serving release
never thaws pending-recovery owners: join and restart them with current Fleet and
serving authority. Preserve old-host exclusion and real Docker daemon identities.
The two VMs remain on one Mac; independent hardware is not qualified. Both owned
VMs/actors are stopped and the default VM is unchanged. Evidence and failed
controls are hash-verified in both checkouts, excluding credentials and keys.

Next pass all six exact current-source CG-13 cases, including merged-child and
outbox ambiguity recovery plus the retained native archive/failure controls.
Then deliver CG-17 compatibility, CG-15 combined qualification and CG-16 hard
cutover. Acceptance remains 13/17 tasks and 147/195 cases; no full-release claim
follows from the four scoped Counter drills.

## Earlier CG-13 source cohort and controller checkpoint

At `4eb4533b`, `managed_group_drill.py` passes the managed Docker source cohort
in both image modes: SDK bootstrap, actual capacity admission, first-group
publication/archive, concurrent RF3 startup, Quorum/S3 writes, strong reads,
retained restart, original retries and joined close. Peer listeners must bind
their exact advertised container IP. A retry may return a later SDK observation;
check fixed results/histories and unchanged SQL/version around it. See the latest
[progress](progress.md) for retained failures, probes and evidence limits.

Use `managed-recovery` for the standalone post-fence SDK steps and
`managed-node` for actual voter ownership. The operator's read-only reservation
and seed APIs cannot allocate missing state; publication requires the selected
seed set. Late reconciliation and retirement do not depend on an obsolete active
barrier. See the [tool protocol](../../../../tools/multi-raft/README.md#managed-recovery-controller-steps).

The first expanded RustFS case at `8437563c` exposes stale self-inspection after
qualification advances the Fleet epoch. The local path now uses the existing
original-deadline trust refresher before capture/validation. The deterministic
held-background remote/local regression passes, and the original process case
passes both image modes with fresh and retained qualification/activation. Both
native joined-close cases also pass. Do not treat the close report's `active`
manifest bit as a running-worker flag; activation must survive retained stop.

Independent operator controls pass against both retained RustFS modes: two
descriptions and 26 missing-proof refusals with unchanged Fleet heads. The initial
post-case probe has an incorrect private schema digest, and a later startup
disconnect executes no Cellar command. Both failures remain retained. Use the
SDK-serialized connection rather than reconstructing a class digest from its base
digest. Exact records, limits and timings are linked from [progress](progress.md).
All owned actors/backend/VM are stopped. No CG-13 acceptance follows from these
scoped passes.

The missing preparation-to-serving workflow at that source now passes for an
unpublished split at `b4dd07b5`, as described above. Preserve original requests
and use phase-appropriate read APIs after unknown replies. Bind launch inventory
to the exact SDK catalog and namespace digests; the namespace digest is not the
raw NamespaceId. The remaining published/multi-range, liveness and six-case gates
are listed in the current checkpoint.

## Earlier CG-13 managed voter checkpoint

`0c653ce9` delivers a real SDK `Node`/`RaftCells` process in
`tools/multi-raft/node/managed_voter/`, plus the controller-side
`managed_group_voter.py`. Physical start/prepare/seed/attach/activate calls use
durable launcher assignments. Receiving voters reopen persisted S3 proofs and
existing reservations with their pinned fence verifier; no in-memory proof or
controller signing key crosses into a voter. The new SDK range reopening API is
read-only. The process supports Counter and one namespace with the existing
functional fixture limits; it does not widen recovery budgets or serving admission.

The real RustFS process case passes both image modes: fresh boot, retained restart,
exact process authentication/refusal, empty-standby read/write refusal and joined
shutdown. The complete native closure case fails earlier, installing the merged
child in the first materialized unpublished-parent setup, with
`Runtime(DeadlineExceeded)`. It does not reach the new range assertions. Do not
repeat that unchanged command or relabel the earlier diagnostic passes. The
complete RustFS closure is not run on this source after the native failure.
Both exact records and the check inventory are linked from [progress](progress.md).
The owned backend/VM are stopped. CG-13 acceptance remains open.

The following checkpoint predates the standalone controller steps above. Its
remaining integration is the full managed Docker driver. Persist original
operation identities and reconcile unknown replies; voter observations and seed
descriptions are not portable proofs. Qualify positive seed-to-serving, permanent
launch revocation and deletion of every old voter disk, then all six CG-13 cases
on one source. Keep the retained setup and archive failures as explicit gates.

## Earlier CG-13 operator process checkpoints

Post-merge controller work at `d589e538` adds durable post-launch assignments.
Use `ManagedLauncher.assign_histories` before the first seed/attach action;
lost replies keep the history in every possible old writer's fencing inventory.
The callback holds the same lock as launch/restart/revocation. New independent
voter processes now use real `Node`/`RaftCells` and rederive recovery proofs as
described above; the unmanaged tool service cannot stand in for that path.

Diagnostic source `ae6f0d66` passes the complete closure and outbox RustFS roots
in both image modes on one executable (510.210 / 250.807 seconds). It includes
temporary probes excluded from publication. Earlier retirement `DeadlineExceeded`
and materialized pre-payload `Unconfirmed` failures remain unresolved. A signed
S3 startup 503 control runs no Cellar test. Exact failed and passing records are in
`.cellar/cell-groups-evidence/CG-13-retirement-ae6f0d66-diagnostic-01/checkpoint.json`.
No CG-13 acceptance or liveness-fix claim follows from these diagnostic passes.

The SDK's portable recovery selection and read-only fence reopening are delivered
at `0c85daf5`. The receiving process replays S3 cuts and verifies the persisted
receipt using its configured authority; a serialized selector grants no proof.
At `3d780669`, the actual standalone operator consumes explicit existing roots,
with separate ordinary and no-retry conditional clients. Each RustFS scenario
requires completed valid/foreign-key/changed-selector process controls against
the same captured connection that opened its source store.

Both native root cases pass at `0c85daf5`; current build/Clippy/format checks pass.
The combined RustFS root case at `3d780669` fails in extent-mode unpublished-parent
source retirement with `Runtime(DeadlineExceeded)`, before that scenario reaches
recovery. Its two materialized scenarios finish; the later outbox case is not run.
The exact failed record and two earlier configuration controls are retained in
the latest [progress checkpoint](progress.md). All owned actors/backend/VM are stopped.

Next deliver the managed Docker voter seed/attach/activation/serving driver and
use the retained diagnostics to reproduce the retirement/archive refusals within
their original deadlines. Complete the six-case CG-13
gate. Do not promote partial execution or predecessor evidence to current task
acceptance. The production library/Cargo inputs are unchanged from the native
checkpoint; fixture and operator changes have separate executable provenance.

## Current CG-13 managed controller delivery

At `5e179d75`, managed fence requests export the exact canonical intent and
directory barrier. `ManagedLauncher` binds those authenticated request bytes to
predeclared histories and identity-bearing historical launches. It durably
revokes all matching generations and histories before checking completeness,
including fully replaced cohorts. Exact-digest retries resume deletion; unknown
launches and old-history redeployment refuse. The signing key stays external.

The actual SDK challenge interoperates with the independent Python decoder in
both native/RustFS managed root cases and both image modes. A nine-idle-process
Docker probe qualifies historical inventory and resumed deletion separately;
ordinary shared-group Docker disk-loss recovery also passes both modes.
See the latest [progress checkpoint](progress.md) for source-pinned records,
executable identity and the distinct qualification scopes. Owned actors/VM are
stopped. CG-13 remains open: next deliver the managed voter/operator process
bridge and its complete six-case gate with independent Docker voters. Do not
relabel idle-process fencing or unmanaged Docker recovery as that gate.

## Current CG-13 outbox delivery

`9fa5d932` adds authenticated old-origin refusal, public reconciliation status and
bounded lane isolation. The old signed request and watermarks remain intact;
independent fresh lanes can complete normally. Invalid signatures, foreign cells
and changed bindings still refuse. At `07126563`, the exact managed outbox case
passes both image modes natively and against real RustFS on the same executable:
all source disks erased, fresh quorum, old lane blocked, one real inbox execution,
verified S3 receipt/source settlement and clean shutdown. See [progress](progress.md).

Records: `.cellar/cell-groups-evidence/CG-13-outbox-07126563-native-01/record.json`
and `.cellar/cell-groups-evidence/CG-13-outbox-07126563-rustfs-01/record.json`.
Four outbox, seven wire, one scan and two ordinary-delivery regressions pass on the
unchanged production source. Focused build/Clippy and format/layout gates pass.
RustFS is one CPU/2 GiB; voters and the external uncertainty adapter are host-native.
The owned server/VM are stopped. Permanent Docker fencing and full task/release
qualification remain open; this does not close CG-13.

## Current CG-13 delivery

At `1c841f2a`, complete closure recovery passes natively and against real RustFS:
unpublished parents and published child tails, both image modes, on the same exact
executable. The owned source voter disks are erased before fresh-history restore,
quorum activation, receipt inspection, old-token refusal, retained restart and new
Quorum/S3 writes. A later acknowledged child receipt is explicitly restored.
Single-range and multi-range seed-quorum refusals are checked at their actual
incomplete boundaries. All build/lint gates pass; see [progress](progress.md).

Records: `.cellar/cell-groups-evidence/CG-13-selected-closure-1c841f2a-native-01/record.json`
and `.cellar/cell-groups-evidence/CG-13-selected-closure-1c841f2a-rustfs-01/record.json`.
The native voters execute a fencing-authority contract. RustFS is constrained to
one CPU/2 GiB; the owned backend and VM are stopped with objects retained.
CG-13 remains `IN_PROGRESS`: the outbox case is qualified in the checkpoint above.
Complete the other lifecycle/fence/disk-loss/retry gates and permanent Docker launch
revocation, then qualify the full task on one source before acceptance.
This checkpoint does not qualify independent domains, load or the final cutover.

## Current CG-12 delivery

CG-12 is `DONE` at `2cd71d32`: all five planned cases and ten required commands
pass in both native image modes, with seven focused protocol and routing regressions.
Parking refuses unresolved command/effect/topology work or a missing voter. Unknown
admission resumes with the original rooted identity; partial and stale certificates
cannot restore closed authority. First strong reads and quorum writes wait for a
fresh wake barrier within the original deadline, including zero-replica ingress.
Retained restart, leader loss, minority refusal and alarm/peer wake are covered.

Every cached read/write use notes its history on the existing bounded directory
queue without waiting for Fleet/S3. The full native CG-11 fanout case also passes.
Idle discovery compares cached node/member bindings with rooted placement before
originating quorum work. Unchanged hints preserve parking; replacement and unsettled
membership still refresh through authenticated observations. The existing replacement
and all-birth-voters-retired ingress cases pass on this same source.

Record: `.cellar/cell-groups-evidence/CG-12-demand-wake-2cd71d32-native-01/record.json`.
This is host-native TLS/real-disk functional acceptance with in-memory object storage.
The plan accepts 147/163 cases. RustFS recovery, independent Linux voter domains,
load and wake latency remain in the following gates; no resource or deadline limit
was enlarged. See [progress](progress.md) for retained failed controls and scope.

## Current CG-11 delivery

CG-11 is `DONE` at `ddb545e4`: all five exact cases and ten required commands
pass, plus six focused request-trust, authentication/scope and joined-shutdown
regressions. The full 64-cell/seven-group workflow passes natively and against
real RustFS in both image modes on the same scheduler executable.

Its five delivered outcomes are:

1. Automatic RF3 destination selection from rooted capacity, failure domains and recovery reserve.
2. Adaptive split and merge, including adjacent groups on different voter sets.
3. Durable operation continuation after controller replacement and joined stop.
4. Whole-group balancing and fenced repair, preserving cell histories and receipts.
5. Bounded control-plane inventory, observations and targeted updates as inventory grows.

Demand-driven routing retains entered request routes. Inspection receivers now
catch up to the required Fleet revision within the original request deadline,
recheck exact local boots and peer identity, and reconcile delayed reads with an
already installed verified successor. Original budgets, leases, physical limits,
negative controls and reserve assertions remain unchanged.

Native: `.cellar/cell-groups-evidence/CG-11-inspection-catchup-ddb545e4-native-01/record.json`.
RustFS: `.cellar/cell-groups-evidence/CG-11-inspection-catchup-ddb545e4-rustfs-fanout-01/record.json`.
The server is constrained to one CPU/2 GiB; voters are host-native fixtures.
The owned backend and VM are stopped with objects retained. Earlier failures
remain in [progress](progress.md); release-scale qualification stays in CG-15/16.

### Next feature delivery

1. Finish CG-13's remaining lifecycle, fence, disk-loss and retry case gates.
   Closure recovery and uncertain-outbox isolation now have native/RustFS passes.
   Next prove permanent Docker launch revocation and qualify all six root cases
   on one source with the CG-14 harness.
2. Deliver CG-17 compatibility, starting with inventory/evidence enforcement and
   shared activation/Storage/async execution, then the remaining primitive adapters.
3. Complete CG-15 load, reclamation, crash, partition, wake and disk-loss profiles
   with their original limits, including the unresolved occupancy-128 load failure.
4. Complete CG-16 public default cutover and remaining legacy audit after CG-17 and
   combined qualification passes on one release source.

Hard cutover remains `seed-lineage-1`: fresh namespaces, Fleet roots and engine
directories with matching binaries. Numeric format markers remain 1.

The source-pinned checkpoints below are historical. Their earlier next-work lists
do not override the current delivery order above.

## Current accepted boundary

CG-01–12 have complete scoped task records. CG-07's public SQL/native/Axum/
daemon gates and CG-09's publication/source-fencing gates retain their recorded
sources. CG-10 passes all five exact cases and ten required commands at
`8b410f25bc4475f3520c2682625ead49e47ea385`. The three new RustFS movement,
pre-copy and partial-merge suites pass both image modes on that source and native
executable. The backend is stopped, objects retained. See [progress](progress.md)
for full source, executable, CLI and artifact hashes.

CG-11 passes its complete functional gate at `ddb545e4`, including the full
native and real RustFS fanout workflow. Its five planned cases, six focused
regressions and all ten commands retain source, executable and log provenance
in the records above. Broader load and failure-domain gates remain open.

The new request-path fixes provide bounded successor-group discovery, automatic
strong-read relocation and public remote receipt inspection. Read-only retries
retain the original identity, catalog floor, deadline and attempt bank. Incoming
RPCs execute locally; remote receipt metadata never becomes a local SQL/archive
proof. Receipt replies retain their stored minimum separately from achieved
durability at marker 1. Valid engine admission atomically replaces advisory
routes. Keep concrete transport at the SDK invocation edge; storing it in Shared
breaks default-limit application type checking.

At `502198bd`, exact-plan execution consent and a node-owned joined transition
service connect admitted plans to journal-driven execution. Activated child groups
start their existing archive publisher without a host restart or foreground S3
request. Native and real RustFS cases pass both image modes through coordinator
replacement, automatic split, retained-parent return and subsequent reads/S3 writes.
The CHECKPOINT records in [progress](progress.md) pin source, executable and logs;
they do not close the full CG-11 task.

At `e582f380`, live source retirement validates every final voter's applied
tombstone before draining the target runtime, SQL, archive, seed and effect owners.
The existing joined directory worker now handles bounded target discovery for
read-first and write-first ingress after parent removal and retained restart.
One child can run beside its parent within the unchanged two-history bound.
Physical source storage remains charged; retirement does not reclaim disks.
See [progress](progress.md) for the frozen-source qualification.

At `cb3d0ca2`, fresh seal authorization requires a managed observer and verifies
configured destination headroom before the irreversible directory decision. It
retains physical parents, charges missing reserved/live members, uses settled
membership and preserves resource floors. The node control budget owns at most
six inventories. Refusal leaves parents writable and the prepared plan cancellable.
Selected authorization replay needs no new health observation. Native and real
RustFS cases cover all three refusal causes in both image modes; see progress.md.

The shared test fixture now uses 32-MiB images and a 256-MiB generation pool
within its unchanged two-slot, 1-GiB deployment budget. An explicit 64-MiB/
512-MiB profile proves the original storage overcommit still refuses. Keep the
original stack, capacity and deadline limits. The Fleet seal future is heap-owned
at its API boundary: the full split/merge regression retains expected CAS-error
backtrace capture and passes the default stack. Installed bounds/attestations are
separate from measured RSS and temporary disk peaks.

At `ee7d7b62`, `poll` discovers a complete bounded active local inventory and
rotates sampling and fresh split/adjacent-merge selection. Its state is charged
to the existing node control budget. `resume` verifies the exact persisted operator
plan and the actual admission read remains persisted-plan-only. New native and
RustFS cases prove before/after-CAS uncertainty, missing-plan refusal, cold sampler
recovery and node-owned split execution; both local children are discovered while
the physically retained parent is excluded. See [progress](progress.md).

At `1154e5f1`, explicit operator collection verifies selected retirement and
released holds, atomically syncs permanent source refusal with engine Clean,
and joins bounded page/image work before releasing the local registry slot.
Metadata is quota-bounded and charged to the existing cache budget; physical work
uses the existing preparation bank/semaphore. Retained startup and exact replay
preserve refusal. Three storage faults/quota checks, all eight native transition
cases, both scheduler cases, the full merge regression and the fixed real RustFS
reclamation suite pass. Integrations cover both modes. See progress.md for hashes
and the concurrent startup timeout retained as a development attempt.

At `8e94cd67`, rooted cleanup captures complete qualified occupancy before
physical collection, keeps the original disruption through all node settlements,
and refunds exact source slots once from local engine receipts. Byte and memory
floors stay conservative. Two-parent verification returns the actual joined replay
lane while immutable proof metadata remains charged in the same byte bank. The
one-operation ceiling is unchanged; ordinary archive/recovery admission is unchanged.

All nine native transition cases, both scheduler cases, the full merge regression,
source-storage and budget tests, and the fixed real RustFS settlement case pass.
Integrations cover both modes. The new split-to-merge cycle retains the unchanged
two-slot/1-GiB profile, loses the last actual settlement CAS response and same-task
confirmation, replaces services, and preserves exact results/latest versions,
old-token reads and S3 writes. It is not same-group membership balancing or a
voter-process restart drill. See progress.md for source, hashes and development
attempts, including the corrected new receipt-test version expectation.

Keep work on CG-11 until every gap closes. Durable partition request discovery,
cross-controller replay, terminal cursor settlement, retained member cleanup and
configured cleanup startup and the automatic scheduling owner are implemented
above. Staged-work cancellation/recovery, standard deployment placement and
configured partition startup now have successor implementations; do not restart
those completed tracks from this historical checkpoint. Follow the delivery
order at the top of this handoff: configured execution qualification, automatic
whole-group balancing/repair and disjoint-placement alignment, then the missing
failure-domain/reserve and bounded-fanout acceptance. Qualify larger inventories,
mixed load and measured peaks before task acceptance.
Consent remains explicit and irreversible sealing requires the recorded authority.
After CG-11 closes, continue with CG-12's full fenced park/wake lifecycle. CG-13 requires CG-14 infrastructure for
managed interrupted-transition recovery and permanent Docker fencing with all
voter disks erased. Keep CG-15/16's combined-source load/crash, public cutover and
legacy audit gates open. Full public capability coverage and existing Fleet data
conversion are not implied by scoped SQL acceptance.

Preserve the occupancy-128 gap under CG-14: the focused case passes, but the
original matrix still fails its unchanged 60-second enrollment window. CG-10
qualifies private staging, sealed replay and logical admission, with host-native
voters and fixture capacity. Further movement cycles, incremental transfer
performance, hard RSS, process/failure-domain qualification and release profiles
remain open. Current [priorities](remaining-work.md) retain the full design.

The following checkpoints preserve earlier source and qualification history.

## CG-07 cold router return after birth-voter replacement

The router returns after three rooted moves and joined retirement of the birth
processes. Preserve the prompt refusal of quorum reads on durably retired
voters and the physical settlement proof. Complete the original public
lifecycle and authority gates and qualify constrained voters.
[Source and test records](progress.md)

## CG-07 catalog-driven startup and public request qualification

The combined fresh RustFS prefix case now uses public provisioning and archive
commands, SDK voter readiness and enrollment, and native and Axum ingress.
Qualify retained cold router return after all birth voters retire and finish
the remaining managed lifecycle, public gates and constrained voter runs.
[Source and test records](progress.md)

## CG-07 daemon-owned first-group readiness

The daemon callback verifies the rooted archive, attaches the authorized local
voter and establishes fresh quorum before binding ingress. Replace the fixture
archive-ready rendezvous with bounded observation of the exact rooted intent and
registry. Preserve capacity attestation and boot trust checks.
[Source and test records](progress.md)

## CG-07 rooted first-group archive initialization

Archive setup runs through the CLI and admin API. Preserve the exact rooted
intent and verify it before startup. Move physical activation into the daemon
readiness path and establish fresh quorum before ingress.
[Source and test records](progress.md)

## CG-07 public first-group operator workflow

The CLI and admin path observe standby and reserve and publish the first
group using the exact rooted plan. Both RustFS process modes use the CLI
for capacity and metadata. Keep one-use archive initialization and daemon
activation under explicit ownership while moving them out of the fixture.
[Source and test records](progress.md)

## CG-07 independent managed daemon voters on RustFS

The real-backend process case now passes with both materialized images and
extents. It retains exact request and recovery ledgers. The fixture still
supplies capacity and the operator steps. Move these steps into public
management while preserving the exact standby, reservation, confirmation
and archive intent. Qualify constrained voter processes and the wider
lifecycle gates separately.
[Source and test records](progress.md)

## CG-07 managed daemon startup and request path

The normal native daemon starts three independent managed voters from standby
through a fixture operator. Their shared group serves two cells after fresh
quorum and survives a leader hard kill and retained restart. The daemon installs
shutdown ownership before Raft startup and joins the owner if asynchronous
readiness is cancelled. Next run the process gate against real RustFS and move
the fixture operator's capacity and first-group orchestration into the public
operator path. Preserve the original failures and request bounds.
[Source and test records](progress.md)

## CG-07 managed group archive provisioning

The SDK prepares the one-use archive initializer for a selected managed history
and verifies a saved intent without writes after setup. The managed native and
RustFS request fixture uses that path. Port the original daemon process gate
from per-cell registration to shared groups. Have the operator persist exact
setup, let each daemon attach its authorized local voter, and gate ingress on
a fresh quorum observation. Preserve every original refusal and restart oracle.
[Source and test records](progress.md)

## CG-07 managed first-group provisioning

The SDK reserves, publishes and confirms the first group from a declared
standby. The test keeps the Live birth decision across cancellation, verifies
conflicting and lost confirmation outcomes and reopens the exact reservation.
The managed request path passes on native storage and real RustFS.
[Source and test records](progress.md)

Next, integrate the public first-group operations into ordinary CLI and daemon
setup. Keep the archive creation intent distinct from retained open and require
actual voter activation and quorum before public serving.

## CG-07 managed namespace standby provisioning

The public SDK checks the compiled schema, publishes the standby and confirms
its fleet declaration. Exact retries recover lost replies. A new fleet request
at the new revision can reuse the same standby operation after a root race.
The managed native/Axum path starts from that standby and passes on native
storage and real RustFS. Existing registry replay and reset oracles also pass
on the shared fixture. [Source and test records](progress.md)

Next, wire CLI and daemon setup to the first-group reservation, exact range
publication, archive initialization and voter activation. Preserve the existing
capacity proofs and immutable operation identities through each boundary.

## CG-07 managed router membership refresh

The managed directory learns actual replacement membership for configured
routers. The native and real RustFS cases verify rejection of the retired
route, the exact old receipt, a fresh write through the replacement leader
and read-back from the joined voter. They also rerun the native/Axum request
path. [Source and test records](progress.md)

Next, wire ordinary namespace provisioning and exercise the public startup
and request path from an empty managed deployment. Cold router return after
all birth voters retire and the complete public lifecycle gate remain open.

## CG-07 routed SDK enrollment

The existing ingress path now creates cells through the SDK. It preserves
creation identity and achieved durability, including exact creation replay at
S3 durability. Eight native cases and the real RustFS managed case pass.
[Source and test records](progress.md)

Ordinary namespace provisioning, the complete public authority and lifecycle
gates, reviewed source preflight and the remaining cell-group tasks stay open.

## CG-07 nonmember ingress and idle connection retirement

The configured ingress path passes the seven scoped native cases and the
managed request case against real RustFS. It serves both read and write
requests through an ingress with zero local groups. The archive denial case
separates quorum acknowledgement from explicit S3 coverage. The sender now
retires a connection after the receiver's idle timeout before sending the
next queued request. The focused expiry regression and original counter
process case pass with their existing operation bounds.

Next, qualify SDK enrollment through this path and connect ordinary namespace
provisioning. Refresh router membership across replacement, complete the
public lifecycle and authority cases, and keep the earlier RustFS successor
readiness failure open. [Source and test records](progress.md)

## CG-07 movement discovery and basic request priorities

The lost-observation regression proves durable movement Begin within the
original deadline. It preserves the debit and leaves the learner inactive.
The full managed native target passes. Real RustFS confirms the regression
and archived maintenance, and reproduces the successor readiness timeout.
The [progress record](progress.md) retains all three backend outcomes.

The [basic request acceptance sequence](remaining-work.md) starts with
trusted route discovery from ingress hosting no replica, then exercises normal
namespace provisioning, failover, retained restart and quorum-loss refusal.
Keep the original successor deadline and staged-target close oracle while
isolating the RustFS failure.

## Managed request routing checkpoint

A public SDK command sent to a follower previously attempted local SQL and
returned NotLeader despite an observed healthy leader. The pre-fix managed HTTP
case reproduced this twice, with failed binaries/logs and voter directories
retained. Queued originating SDK commands now retain one controller invocation,
identity, captured inputs, admission and original deadline through one forwarding
hop. Incoming RPCs and the lower-level controller command API stay local-only.
The destination independently checks its route, namespace process permission and
current execution authority. Possible transmission keeps an error ambiguous;
there is no automatic uncertain mutation retry or new identity.

Trusted embedders can grant/revoke command origins after managed discovery has
verified the actual peer boot/endpoints. Host namespace capabilities and current
transport identity/revision checks are mandatory. Membership grants no permission;
revocation retains a revision tombstone without undoing admitted work. Permissions
belong to the running transport and require trusted policy after restart.

Command output now distinguishes local inspected SQL receipts from authenticated
remote results. Common output metadata is available for both; local_receipt is
present only for the local variant. Wire encoding, effects and physical oracles
retain local proof requirements. Existing tests make those requirements explicit.
Temporary diagnostic logs are removed and no assertion or lint is suppressed.

The new managed native/Axum case passes in both image forms: cold capacity and
group birth, replicated enrollment of two independent cells, follower writes,
remote minimum-version/linearizable reads with actual responder identity,
conflicting retries, cross-cell tokens, absent/revoked/stale-process/foreign-
namespace permission refusals, forwarded S3 acknowledgement, joined leader-stop
failover, retained restart with original receipts/floors and new writes, then
quorum-loss write/read refusals. The counter declares explicit namespace origins;
its public process gate now requires original receipt success through every one
of six native/Axum addresses before and after retained restart.

The complete eleven-target final-01 native campaign is **FAILED: 308 passed,
2 failed, 39 explicit skips**. The new managed HTTP case and public SDK/process
gate pass; the public gate takes 140.55s. The managed
target fails eight-turn maintenance replacement settlement and fresh successor
readiness after closing an S3 source service, including an Unobserved close
report. Original bounds/assertions and failure disks/logs remain unwaived. These
are previously recorded failure classes; the forwarding fix does not establish
their causes. No narrower component pass makes the full campaign green.

RustFS comparison: managed request run1: PASS (53.37s); managed request run2: PASS (50.61s); archived maintenance: PASS (88.53s); automatic S3 recovery: PASS (45.41s).
Matrix status is **PASSED**. Both request invocations cover both image
forms and pass; every comparison case retains its own result. Signed readiness
and conditional probes pass. The immutable-ID/owner/resource/mount-verified,
pinned one-CPU/two-GiB backend is reused with fresh buckets/prefixes; backend and
dedicated VM are stopped with data retained. Voters remain host-native embedded
Nodes with fixture capacity/isolation. Joined stop is not a process-crash drill;
independent constrained voters, permanent fencing, partitions and load remain
unqualified.

Source-final-01 binds 2,726 Rust/Python/manifest inputs above
3ccc3e51f03458a2a5715401b8e5f6b963146276 to SHA256
da3514ed9ea2dd614a45f3150f92d2280f75795287b7469a5883f72564b1a87c.
FAILED native record SHA256 is
6a4f24b43031c9b9cab3a996edd3b3bf280ecf494a2a231d997912b0e75098e7.
Its individual managed request proof is extracted explicitly from that failed
campaign (SHA256 8f6e418e605c0d56a635b245ded5cc423d7657cf8f548bdc40109cdb3bdac1a8).
RustFS record SHA256 is
646ebe709b457b540a97a12e85e43aade6aee1fbbb445a5d37d84a2650330695.
Default stack, opt-level 0, assertions/overflow checks, quotas and original
operation/movement bounds remain intact. Code inputs are checked unchanged.

Format/layout/dependencies/docs, native-only Cellar/Python-library and diff checks
pass. Strict library Clippy and plan tests/validate/preflight remain red, with no
Clippy diagnostic-key additions or silent source-anchor refresh. Earlier unseeded
maintenance/ambiguous-write/transfer/TCP/enrollment/inspection failures and older
disk-erasure qualification keep their own source and scope. CG-07 remains
IN_PROGRESS; four public gates, default/capability integration and CG-09–16 remain
open. Automatic command selection still needs local group status: route-only
ingress requires bounded leader discovery. Queries still default stale.

## Member observation renewal checkpoint

A deterministic managed regression now reproduces one lost local-member
observation after leadership handoff. Its foreground catalog client is independent
of the controller and background trust refresh, over the same actual backend.
Before the fix, that read consumes the entire original five-second renewal budget;
local snapshots show a healthy quorum and empty work banks. The peer observation
now receives a share of the remaining time, reserving time for other members and
final validation. A transient refusal leaves the history pending; retry obtains
all three fresh safe ReadIndex/durable-apply observations. Both image forms pass
without resuming the lost read. Root, boot, configuration and proof-age checks
remain intact. No write retry, stale proof or longer deadline is introduced.

The lifecycle harness also reconciles actual leadership before/after maintenance
using fresh term/revision guards, rather than treating a historical survivor and
one admitted handoff as completed election. It observes actual target leadership
inside one original five-second envelope. The eight movement turns and all
durability/capacity assertions remain unchanged. Bounded local status/admission
snapshots are recorded on failure before cleanup; the original error still fails.
Temporary tagged tracing and its focused prototype are removed.

Source-final-02 binds 2,722 Rust/Python/manifest inputs above
6b70a5357a470f75b7e36ec201f44f31ea7da536 to SHA256
7ad7649846ca9405e6be33738b6d851f256a887e4af08c4f86004c590039554b.
The complete affected managed target passes **17 cases with 6 explicit backend
skips**, in 307.21s. Native record SHA256 is
e589e438c251e71d8ddba76abf8eb9055b63b7a08abec06526a402b431424441.

Four same-source RustFS invocations pass: the lost-observation regression
32.19s, the unchanged full archived maintenance case
twice (85.71s and 100.80s),
and automatic S3 voter recovery through terminal removal
40.46s. Both image forms run; maintenance additionally
covers initial and joined voters. Record SHA256 is
d3c69d70f2e2fe99a840582cdf7248f5c833abbeb939a54b125ea95fa18e4040.
The immutable-ID/owner/resource/mount-verified one-CPU/two-GiB backend is reused
with fresh buckets/prefixes because retained Docker networks exhausted default
subnets. No retained resource is deleted; backend and dedicated VM are stopped
with data retained. Nodes remain host-native with fixture capacity/isolation;
independent constrained Linux voters and production fencing/load remain unqualified.

The earlier unseeded renewal timeout was not captured at a causal low-level seam.
An instrumented full case also failed an ambiguous sequence-4 S3 command before
owned resume; another diagnostic run missed restored-target leadership. Those
failures and the initial final-source 15-pass/2-fail campaign (NotReady maintenance
and eight-turn peer replacement) are retained and unwaived. The new regression
proves recovery from a lost observation, not every prior failure's root cause.

Format/layout/dependencies/docs, native-only Cellar/Python-library and diff checks
pass. Strict library Clippy and plan tests/validate/preflight remain red; diagnostic
comparison adds no key. Reviewed source anchors are not refreshed and no lint is
suppressed. The earlier seven-target/SDK and disk-erasure results remain bound to
their recorded source; this checkpoint qualifies the affected managed boundary.
CG-07 stays IN_PROGRESS; four public gates, default/capability cutover, CI/load,
unexplained failures and CG-09–16 remain open.

Next: deliver the public managed lifecycle and ingress-authority gates; investigate
the unseeded command/transfer/replacement failures using the retained snapshots
and original bounds. Finish actual Docker isolation/resource-provider qualification,
then default/capability wiring and the remaining CG-09–16 objective.

## Automatic recovery checkpoint

The Node-owned automatic failure service now passes the complete local
shared-group path in both image forms: default failure detection, rooted
exclusion, exact-boot fixture isolation, S3 replacement, fresh stable RF3,
independent archive verification, finalization and journal-confirmed removal.
The fixture first holds isolation and proves repair has not started. Shutdown
joins that callback and releases control admission. A duplicate service refuses
without another charge. Two service restarts preserve the rooted operation;
archive payload refusal blocks terminal progression, and restored reads require
new physical S3 GETs before removal. The old engine remains byte-identical and
retained, active movements/reservations clear, and both cells retain original
receipts and accept new explicit-S3 writes. No business mutation drives repair.

This new path first aborted on the unchanged default stack. Sanitized poll-frame
evidence and repeated red binaries are retained. Control turns, recovery/removal
phases and live verification now retain boxed futures under the existing worker
owner, admission and original deadline. A subsequent receiver refusal hid the
actual missing-spool I/O error. Archive download now joins and returns the typed
consumer failure; the malformed-checkpoint assertion is tightened accordingly.
A real-RustFS repeat exposed about 1.96 MiB of application poll frames before
the HTTP client. Catalog turns now own boxed work before their future is
constructed, shrinking nested control frames without moving lock or deadline
checks. Managed replay creates and syncs its private scratch directory before receiving
materialized image bytes. No stack, quota, grace or operation deadline is raised.

Source-automatic-qualified binds 2,721 Rust/Python/manifest inputs
above 29f277ddf228f33068c229583efb487e01749f07 to SHA256
e8c8f4379f8587ee70c5b011dcaf11442104fde90915da5359199f95ebfaaa3b. Seven native targets pass **267 cases with 36 explicit skips**;
the public SDK/native/Axum process/restart gate passes in 64.65s.
Native/public record SHA256 is
b5d4f68e12ad56e0676e6f29974ce9035584579e46edf0b8c470816359ef151c.

Three exact lifecycle cases pass against pinned real RustFS in both image
forms: automatic recovery, isolated replacement and normal replacement/joined
restart. Their durations are 43.82s, 26.58s, 37.99s.
The same campaign then FAILS archived joined-voter maintenance after accepting
leadership handoff: the original five-second survivor-proof renewal expires.
The 38.54-second failed fixture and all disks are retained; no deadline is
raised and no later pass waives it. The disk-loss case was not reached there.
Campaign record SHA256 is
13b1f1f4a6b88cfd6362e5ad07fe79a6b5bd15e4555b0a580fecf7ce61dc0243.

A separate same-source exact public fresh-incarnation recovery case passes in
both image forms after every old voter directory and verifier cache is erased,
in 20.67s. Its record SHA256 is
f739ea9c2027c50ecfa1c1c02176a59a8a9415f2447ade8128000c24ae836298.
Signed readiness/conditional probes pass for both owned backends; each one-CPU/
two-GiB backend and VM is stopped with data retained. These are host-native
embedded Nodes and fixture isolation, not independent constrained voter containers,
permanent Docker launch revocation, sustained load or the full public lifecycle.
The backend matrix is not green.

Format/layout/dependencies/docs, native-only Cellar/Python-library checks and
diff checks pass. Strict library Clippy and plan tests/validate/preflight remain
red; the saved diagnostic comparison records 0 added diagnostic
keys. No lint suppression or source-anchor refresh is applied. Earlier TCP,
bounded readiness/maintenance, 128-cell enrollment and inspection failures remain
unexplained and unwaived despite later passes. CG-07 remains IN_PROGRESS;
CG-09–16, the public/default/capability cutover and the full goal remain unfinished.

Next: diagnose the current RustFS joined-maintenance proof timeout under the
original five-second bound, then deliver the public managed lifecycle/ingress
gates and orchestrate retained debt on surviving original voters, including
joined cancellation and uncertain outcomes.
Qualify actual Docker isolation/resource providers over independent constrained
voters. Then finish namespace/SDK/CLI/daemon/admin/example defaults, capability
coverage and the other public gates, followed by CG-09–16. Preserve live original-
voter physical closure and quorum admission; no weaker fallback is allowed.

## Quarantined voter checkpoint

Shared managed startup now verifies current host authority and prepared namespace
declarations against one root before opening mutable engine state. It still
requires the later engine-bound boot CAS. A saved pre-isolation capability cannot
modify an already quarantined log. Shared physical route refresh discards a
retained initial endpoint only with rooted permanent isolation, so an unusable
old endpoint cannot prevent publication of an admitted learner's route. Durable
votes, seed owners and resource debt are unchanged until their existing proofs.

The new managed isolation case joins the complete obsolete Node, rejects premature
and wrong-process evidence, and verifies typed startup refusal without fleet/log
mutation. S3 replacement must restore both cells, obtain fresh stable RF3, preserve
receipts, reconcile a lost settlement confirmation and attribute the isolated
obsolete source. The retained log stays byte-identical and the replacement keeps
its physical capacity floor. Two log-mutation reproducers and the eight-turn
blocked-route failure are preserved. Diagnostic probes are removed from source.

Source-isolated-final SHA256 is
cc2e83093bfe91439dce852e25e3340108b885f3b79b3a05e1453a9596f3feb1
above 9070eb15, for 2,719 Rust/Python/manifest inputs. Seven native targets pass
266 cases/35 explicit skips; public SDK/native/Axum process/restart also passes.
Native/public record SHA256 is
60c4918d707c26a95efefa112dfa8400b194c67faa8643b71edd20586b812732.
Four same-source real RustFS cases pass: isolated replacement, normal replacement
and joined restart, archived maintenance and all-old-voter-disks/verifier-cache
erased public recovery. Record SHA256 is
3ea848910a5843bded56eb0140933cb2bd4120545bc32be37d6c9bee838e0d16.
Backend/VM are stopped and data retained. Both image forms run with original
quotas/bounds. Host-native embedded Nodes and fixture fencing do not qualify
permanent Docker launch revocation, independent constrained voters or load.

Format/layout/dependencies/docs and native-only library checks pass. Strict
library Clippy still reports 220 errors/202 dead-code reports. The only changed
message removes the now-used `is_isolated` from a grouped unused-method warning;
expanded item/count comparison adds no diagnostic. Plan tests retain 35 pass,
one index/Purpose failure and one reviewed-protocol drift error. No suppression
or automatic source-anchor refresh is applied.

Next: complete automatic failed-voter and retained surviving-voter-debt
orchestration, terminal survivor/archive verification and the full public managed
lifecycle gate. Preserve the live physical-closure requirement for surviving
original voters. Finish four missing public gates, capability/default cutover,
performance/inspection/lint/plan/CI modes and CG-09–16. Earlier unexplained
failures remain open despite current passes. The full goal is unfinished and
PR #160 remains draft.

## Idle/restart seed retirement checkpoint

A bounded node-owned sweep now retires authenticated retained seed journals during
idle operation and restart. It validates history/purpose/engine/archive identity,
shares live sources' group locks, reconciles the exact intent and confirms abort
before syncing empty state. Unknown/missing/corrupt state never initializes a
replacement or permits retirement of an unknown owner. Cleanup can reopen an old
immutable catalog binding without serving or membership authority. Physical joins
precede lock/admission release, including errors/panics. Joined close retains an
entered remote read even after its waiter is cancelled. One 272-KiB workspace is
charged to existing provisioning capacity; ordinary S3 admission is per journal.
The source and cleanup modules live under `controller/archive/seed/`; public Rust
paths and configured ceilings/deadlines/profiles remain unchanged.

CG-07-seed-cleanup-01/source-final SHA256 is
9d8d111ff2121fe9802d186b04710039e480c478366b0de9f0d372719e995603
for 2,718 inputs above acd56a9f. The complete native campaign passes 265 cases/34
explicit skips. A test-only inventory-before-close adjustment reran managed;
production and seven other binaries are unchanged. Two journal cases and focused
cleanup pass. Current public SDK/native/Axum process/restart passes in 132.07s.
Four real RustFS cases pass in both image forms, including idle/solo-restart debt
retirement, cancelled close and all-voter-disks/verifier-cache-erased recovery.
Backend/VM are stopped; data and exact sources/binaries/failures are retained.
See [progress](progress.md) for provenance and timings.

Strict library Clippy remains 220 diagnostics/206 normalized keys without additions.
Plan index/Purpose and reviewed-protocol drift remain red. Preserve earlier TCP
overload, five-second readiness, eight-turn maintenance, enrollment and inspection
failures; passes supply no causal fix or SLA. Next: fenced failed-voter/retained
survivor-debt orchestration, four remaining public gates, capability/default
cutover, collection/performance/inspection/lint/plan/release modes and CG-09–16.
Lost ownership still needs proper recovery authority. Independent constrained
voters, permanent Docker fencing and load remain unqualified. The full hard
cutover is incomplete and PR #160 stays draft.

## Managed S3 learner checkpoint at acd56a9f

Managed `from_s3` activation now captures a fresh-quorum complete checkpoint,
journals a separate upload generation and authenticates its ticket/reference in
the seed reply. The pending generation and inherited graph protect every object.
The destination independently verifies the complete closure through its serving
receiver before READY1; live source checks precede End and the existing engine
boot/catalog/install fence remains authoritative. Transfer data supplies neither
a disaster-recovery head nor an S3 command acknowledgement. Marker-1 seed requests
require `from_s3` and replies require a tagged data mode; old shapes refuse.

One owned source job retains the original transport/read/metadata/checkpoint/S3
resources through upload, handoff and cleanup. Joined close stops new admission
and drives transport and source cleanup together. A failed retirement retains its
durable intent and an observable error; a subsequent seed reconciles that intent.
Automatic background/restart cleanup remains required.

A reproduced source-failover regression found that managed coalescing included
source member/node hints in destination identity. The comparator now retains the
exact destination boot/member/permit and mode, while the next completed attempt
may reauthorize a new source. An entered attempt retains its original hint and
deadline. A mode change cannot adopt the retained preparation.

The new fault case verifies actual
target-only S3 payload refusal, a retained nonserving preparation and resource
debit, no peer fallback, source-service stop and fresh election. Full membership
repair must obtain a fresh quorum. Catalog settlement separately requires live
physical inventory from surviving original voters, so their outage retains the
debit; it cannot be converted into an offline proof by a timeout. The normal full
settlement/replay gates remain required. Explicit RustFS variants cover S3
replacement/restart, archived maintenance and this failover/debt case.

Candidate source SHA256 is
65cbd074ab06749b4849ef06d38c23e0df396385c63e3b74bc6fb48159cdf5e7
for 2,717 inputs above 41a67844. Native results are 264 pass/one fail/34 explicit
skips. Execution's checkpoint TCP retry reports `Overloaded`; its unchanged
focused repeat passes, without clearing the failed full run. An earlier extent
successor-readiness timeout remains unresolved despite three isolated and later
complete managed passes. The original archived-maintenance eight-turn failure
also remains preserved. Bounded failure-only observations cannot extend a gate.

Four same-source real RustFS cases pass: S3 replacement/restart 34.15s, archived
maintenance 85.93s, denied-payload/failover/debt 33.04s, and public all-voter-disks
plus verifier-cache-erased recovery 17.56s. Both image forms run; the backend and
dedicated VM are stopped with data retained. An initial signed S3 probe returned
503 before tests; keep that failed setup too. The passing setup checks signed-read
readiness before conditional writes. Embedded Nodes/contract fencing supply no
independent-voter, permanent Docker fencing or load qualification. Strict library
Clippy is 220 errors, down one with identical production inputs and no added keys;
plan/index/protocol drift remains red. See [progress](progress.md) for boundaries.

Next: diagnose the checkpoint retry and bounded readiness/maintenance failures.
Preserve the earlier failed runs and all original five-second calls/eight-turn
reconciliation bounds. Finish abandoned hold cleanup,
fenced failed-voter/public lifecycle ownership, default/capability cutover,
manifest-page collection and the existing performance/inspection/lint/plan gates.
Permanent Docker launch fencing, independent constrained voters, sustained load
and CG-09–16 remain required. The complete goal is unfinished.

## Dynamic archive ownership checkpoint at 41a67844

Canonical startup now retains node-wide pools and independent verifier resources
for groups added after boot. Preparation opens existing archive identity/counters
before bootstrap, charges both store bounds to the existing provisioning bank and
retains the private owner through uncertain attachment/learner installation.
Successful physical attachment hands it directly to the actor's bounded archive
lane. Joined node close releases preparations, archive jobs and then immutable
configuration; cancelled waiters cannot release an entered archive owner.

CG-07-dynamic-archives-01/source-final SHA256 is
9cb0776c7a699f6e7af5f1aa6ed03d3bd09f277967a6bcbb5d70051a12d39f7d,
above 8c0a42f02eb78060adaa5c87472ab34f95b6e5c7. Twelve managed cases pass,
including dynamic RF3 S3 writes, missing identity refusal followed by explicit
synced initialization/retry, and joined close while an archive GET is held. Both
image forms run through native Nodes/SQLite/TLS with an in-memory fault adapter.
Seven native targets pass 263 cases with 31 explicit skips and unchanged source.
The same binaries pass public fresh-incarnation recovery against real pinned,
constrained RustFS in 30.33 seconds for both image forms after erasing all source
voter directories and verifier cache. Backend and dedicated VM are stopped.
This is embedded-Node/contract-fence coverage, not managed archive qualification
against RustFS, permanent Docker fencing, independent voter containers or load.
Public SDK process, full performance and full library gates were not rerun here;
the preceding performance/inspection/release gaps remain open.

Format/layout/dependency/docs and native-only library checks pass. Strict Cellar
library Clippy remains red with 221 errors, one fewer than before and no new keys;
202 are dead-code errors. Plan tests remain 35 pass/one fail/one error, with
generated index/Purpose and reviewed-protocol drift refusals preserved.

Next: qualify archived managed replacement and maintenance, then implement the
currently refused exact-reference S3 learner path. Preserve complete manifest,
image and receipt closure, uncertain outcomes, actual destination boot/catalog
authorization, physical installation and fresh-quorum catch-up. Do not treat a
seed or remote object as activation authority. Finish archive hold retirement,
public/default-backend gates, live manifest-page collection, permanent Docker
fencing/load qualification and CG-09–16. The full goal remains incomplete.

At that checkpoint, the peer seed exchange lived in `group_snapshot_transport/seed/`: `client.rs`
authenticates the source checkpoint and stages the exact managed grant;
`install.rs` receives peer chunks and reauthorizes before durable installation.
The authenticated reply carried no archive reference. The S3 path needed to
bind and retain an exact archive cut alongside that grant, check the complete
destination against the granted marker and preserve the same install/deadline
fences. Removing the `from_s3` refusal alone cannot provide that contract.

## Owned workspace barrier qualification checkpoint

This checkpoint supersedes the validation and performance boundaries below.
CG-07-wide-enrollment-01/source-08 SHA256 is
f9449fbd8937d6a2b5f9a871859bf1e7469b767df51f86f8720a2fb8fff61c57,
above d268cf0bfc78c49f8c2d48f17a4a735f42028d81. Workspace creation syncs its
new child and owned parent, reusing the open inventory's ancestor barriers.
Rooted private executors retain and validate the exact workspace directory owner;
materialized paths keep their full preparation. Read-cache directories are
disposable. No deadline, quota, profile, stack, authority fence or original
assertion changes. Child/parent sync failure retains charge and quarantine;
physical close/deletion still precedes refunds.

Five LTX targets pass 66 cases, eight shared-group native targets pass 262, and
the two affected legacy execution targets pass 71. Their explicit process/backend
skips remain recorded. Public SDK/native/Axum restart passes in 155.92 seconds.
Same-source public recovery passes both image forms against real constrained,
pinned RustFS in 19.30 seconds after erasing every source voter directory and the
old verifier cache. Backend and dedicated VM are stopped afterward. The drill
uses embedded native Nodes and a contract fence; permanent Docker launch fencing,
independent voter containers, managed recovery and sustained load remain open.

The original performance suite still has eighteen passes and one failure:
occupancy-128 enrollment reaches 58 cells, then returns ambiguous DeadlineExceeded
under its original sixty-second population budget and five-second call cap.
Both 32-cell cases and reclamation pressure pass. Preserved probes locate more
time in physical apply preparation than publication or collection in that sample;
the image/page split still needs measurement. Two startup-pipeline experiments
failed and were removed, along with every temporary diagnostic log/test. The
original scheduler and applied-equals-committed enrollment fence remain. Exact
failed sources, executables and fixture disks are retained.

Feature/build/static checks and strict LTX library Clippy pass. Strict Cellar
library Clippy retains the same 222 diagnostic keys; plan index/Purpose and
reviewed-protocol drift failures remain. Full-library inspection was not rerun.
CG-07 remains IN_PROGRESS; PR #160 stays draft and the goal remains active.

Next: retain node-owned archive resources for groups activated after startup,
including joined stop/drain ownership, then implement the currently refused
exact-reference S3 learner path. `group_host/archive.rs` registers only the initial
prepared roster; `controller/provision/mod.rs` explicitly refuses S3 transfer.
Keep archive initialization explicit and journaled, reauthorize the actual
destination boot/catalog and require physical install, catch-up and fresh quorum.
Live manifest-page collection, remaining public/default capability gates,
deployment/read policy and CG-09–16 remain required.

## Archive metadata/cache qualification checkpoint

This checkpoint supersedes the performance and validation boundary below.
CG-07-wide-group-diagnosis-01/source-08 SHA256 is
4b55360d8d064379763d69f3d57b13b34074bef86b9328568da773b636b775e0,
above 3dc6e25cb23a87a263edf865d24c626d087ebee4. The open owner may reuse its
completed immutable root/page barriers, while still checking bytes; reopen and
failed reads invalidate that observation. A charged verifier cache stays below
one quarter of each existing ceiling until ordinary collection pressure. Serving
collection remains eager. Incoming buffered bytes are checked even when a valid
destination exists. No deadline, quota, optimization or assertion is relaxed.

Forty-five LTX and 261 native cases pass, with their owned process/backend skips
recorded. The public native/Axum retained-restart case passes in 179.65 seconds.
Same-source public recovery passes both image forms against real constrained,
pinned RustFS in 33.02 seconds after erasing all source voter disks and verifier
cache; backend and dedicated VM are stopped afterward. This is an embedded-Node,
contract-fence boundary, not permanent Docker launch fencing or independent voter
containers. Sources, exact executables, failed runs and fixture disks are retained.

The full performance gate now has eighteen passes and one failure. Occupancy 32
passes the matrix and isolated S3 diagnostic; occupancy 128 is reached but fails
enrollment after 44 observed cells under the original 60-second population budget
and five-second per-call cap. Measure enrollment, complete checkpoint and
collector interference next without raising bounds or assuming a fixed cell-count
limit. Strict Cellar library Clippy retains the same 222 diagnostic keys; plan
index/Purpose and reviewed-protocol drift failures remain. Full-library inspection
was not rerun. CG-07 remains IN_PROGRESS and PR #160 stays draft.

Next implementation priorities are managed dynamic archive attachment and exact
S3 learner activation, owned live manifest-page collection, complete public
lifecycle/ingress/default-backend gates and whole-group Docker-fenced recovery.
Capabilities, deployment/read policy and CG-09–16 remain required. See
[progress](progress.md) and [remaining work](remaining-work.md) for exact limits.

## Owned live extent collection checkpoint

The node-owned collector now covers the serving and separate archive-verifier
extent inventories after their complete reference adoption. It uses the existing
control bank and service registry, with sixteen deletions per physical turn;
reader, manifest, receive and uncertain-publication pins remain authoritative.
A cancelled close waiter cannot release admitted physical work or advertise
storage closure early. Advisory resource samples expose progress, deferrals and
failures. This does not add live manifest-page collection or weaken the offline
engine collector's joined-ownership guard.

Capture CG-07-live-collection-01/source-01 SHA256 is
a1ea8aa8ab265debeef983589f385eb8cf4e398327fd4ee22aaa0eb7af05a931.
Initial locked compilation, LTX six apply/36 store (one child helper ignored),
held-deletion close and RF3 pressure checks pass. The pressure case configures
sixteen roots for each image role and runs eighty additional commands with the
original request budgets, final S3 proof, exact duplicate receipt and every-voter
minimum-version read. Exact source/executables are preserved before broader
regression. Final seven-target native regression passes 254 cases with 29 explicit
backend/process skips; three startup cases and the service-registry unit pass.
Native-only and LTX feature modes, strict LTX library Clippy and static checks pass.
The exact current-source public recovery case passes against real pinned RustFS
in both image forms in 24.47 seconds. Its source voter disks and verifier cache are
erased; fresh activation, receipts, new writes and retained restart pass. It uses
embedded native Nodes and a contract fence, with the backend and dedicated VM
stopped afterward; permanent Docker launch fencing and independent voter containers
are not qualified. Source-after comparisons are unchanged.

The full native performance gate is still red: sixteen pass, including the new
collector pressure case, and two wider-group cases refuse during enrollment after
31 cells. The matrix reports ambiguous Runtime(DeadlineExceeded); isolated
32-cell diagnostics reports an elapsed deadline with a changed leader/not-ready
sample. The original budgets remain; 128 and the prior source's S3 failure point
are not reached. Preserve both earlier and current failures. Strict library
Clippy still has 222 diagnostics/202 dead_code with unchanged code/message/primary
file keys. Full-library inspection, plan and remaining CI gates stay open. See
[progress](progress.md) for exact scope; the MVP is incomplete.

Next: resolve the wider-group S3 deadline and repeated complete verification,
finish owned live manifest-page reclamation, dynamic managed archive attachment
and exact-reference S3 learner activation. Preserve the old failed sources and
bounds. The whole-group disaster operator, permanent Docker launch fence,
remaining public gates, default capabilities/deployment/read policy and CG-09–16
remain required. The goal is active and PR #160 stays draft.

## Executable consumer and image ownership checkpoint

This section supersedes the historical consumer checkpoints below. The restored
consumer port uses canonical shared ranges, explicit replicated enrollment,
logical versions and physical commit witnesses. Native and Python routing vectors
agree at occupancies 1, 32 and 128. Resource observations count actual groups and
logical cells separately. Configured archive ceilings remain separate from the
effective serial publication lane. Wider groups fit the original replay bank
using smaller tails. Local source 14 all-binary compilation clears the original
27 performance errors; final combined-source qualification is separate.

Capture CG-07-perf-resume-01 preserves the earlier failures and exact source23
executable. Python source 20 passes 282 tests with one environment skip. Native 23
has fifteen passes and two failures: both RF3 scenarios reach the one-cell
second group's S3 command (logical cell 6) and return an ambiguous DeadlineExceeded
under the original five-second command budget. Occupancy 128 is not reached.
The instrumented isolated 32 run 24 passes in 83.44 seconds, but does not clear
those failures. Its full 32-cell checkpoint verification takes roughly 4–5 seconds;
a complete background job reaches 5.206 seconds. Investigate repeated complete
checkpoint verification and cross-group archive-lane interference next. Keep
all original deadlines, quotas and explicit S3 assertions.

The materialized retention failure is corrected locally. Exact terminal command
and enrollment reconciliation retires private previews while keeping their pins
through physical completion. A fresh applied image transfers its pin into the
complete manifest graph without retaining an extra permanent host reference.
Startup recovers every physical group's current/checkpoint closure before
releasing conservative filename references, with no routes reachable yet.
Uncertain publication, checkpoint and reader pins still protect their closures.
The public native/Axum process drill 19 passes 80 additional commands before and
after retained restart using the original 64-image bank, in 166.22 seconds. Its
exact source/artifacts are retained. Extent preparation similarly makes only
fresh roots transient and preserves existing retention; all six LTX apply cases
pass, including live-reader and exact existing-retention collection checks.
This supplies correct eligibility, not an owned live extent collector or a
sustained-load qualification. The offline reclaim_cell_storage guard remains.

Qualification 25 is terminal: all seven targets pass 254 cases with 29 explicit
backend/process skips. Execution 179, storage 15, archive 30/controller 16, managed 10,
host 3 and public 1 pass. The extended public drill finishes in 135.69 seconds.
Postchecks 26 pass all binary targets, three startup cases, native-only libraries,
LTX feature-off/all-feature builds and static checks. Strict library Clippy keeps
222 diagnostics (202 dead_code), with unchanged message/primary-file keys.
Source 25's 2710-input manifest SHA256 is
8c2d708074d6c265dd69fe9edb62694495998a517900700a1cc3e97e97eefb92;
both final comparisons have no changed inputs. The failed full performance gate,
full-library inspection oracle, plan drift and remaining CI are still open.
No current-source Docker/RustFS or release claim.

Managed setup persists standby/full-range intents, reserves all physical births
before selecting ranges, initializes exact archive bindings, attaches RF3 and
enrolls logical cells. These adapters still need deployed managed qualification,
actual-leader enrollment routing, dynamic node-owned archive attachment and
exact-reference S3 learner startup. The disaster operator remains the older
per-cell workflow and is not shared-group recovery. Complete disjoint replacement
identities, whole-group seeding into public Node paths, serial namespace activation,
explicit partial inventory and permanent Docker launch revocation before its
all-voter-disks-deleted RustFS run. Preserve every original refusal, state,
receipt and restart oracle. Then finish the four missing public gates and CG-09–16.

The goal remains active and PR #160 draft. Preserve both requested MR basename
exclusions, the eight user diagrams and all failed source/artifact captures.

## Latest combined public recovery checkpoint

Read progress and the ignored public_recovery_work continuation first. Final
capture CG-07-public-recovery-14 and startup-13 have identical 2136-file Rust
mappings. Archive thirty, managed ten, archive-controller sixteen, host three,
public SDK one, counter/native-only and static checks pass. All three startup
unit cases pass; full library is 1062 passed, the same retired inspection failure
and two Docker skips. Strict lint retains 222/202 dead_code with unchanged keys;
plan and 27 performance-build errors remain. All failures and original names
are preserved.

Real-RustFS capture CG-07-public-recovery-rustfs-15 passes public recovered
startup/activation, receipts/floors, actual inventory, new writes and retained
restart in both image forms. It uses fixture fencing and three embedded Nodes
in one process, not the Docker permanent launch-fencing drill or load gate.
The owned backend is stopped with its volume retained. Inspect preservation and
publication records for exact commit, backup and any later live handles.

Next restore/adapt the 21-file executable-consumer WIP recorded below. The new
public recovery authority/activation/close owner is ready for that integration.
Finish disjoint replacement members, serial catalog activation/partial inventory,
managed archive ownership/enrollment, strict Python oracles and 128-cell budgets.
Then complete all original public gates, exact managed S3 learner activation and
source-qualified Docker/RustFS load/recovery. Keep the full CG-01–16 goal active
and PR #160 draft. Preserve all eight diagrams and both MR basename exclusions.

## Public recovered-node startup in qualification

Read the new progress checkpoint and ignored public_recovery_work continuation
first. Capture CG-07-public-recovery-11 passes the complete native archive target
(30 passed, six backend cases ignored), including public Node recovery after
source disk deletion, both image forms, held-verification close, restored S3
receipts/floors, actual physical inventory, new writes and retained restart.
The component checks at capture 11 are terminal: managed ten, archive-controller
sixteen, host three, public SDK one, counter and native-only pass. Static checks
pass; strict lint/plan/package retain recorded failures. The later joined-startup
cleanup fix passes all three startup unit cases at startup-13. Full library is
1062 passed, the same retired inspection failure and two Docker skips. Final capture CG-07-public-recovery-14 uses the identical Rust mapping as
startup-13. Archive thirty, managed ten, archive-controller sixteen, host three,
public SDK one, counter and native-only are green again. Static/lint/plan checks
and real-RustFS public recovery are still being finalized; inspect terminal
records before a final qualification claim. Keep the goal active and PR #160 draft.

The 21-file performance consumer WIP is preserved at the path recorded in
perf_cutover_work, with manifest SHA256
56a5989ea7e61312e0c265a89bbe745877e839b549ede39d9f413603680e6366.
It is not qualified or in the proposed checkpoint. Restore/adapt it after this
public recovery checkpoint; preserve the new services.recovery field and fixed
transport_query_reply_write Python metric inventory. The intermediate bin check
cleared 27 errors, but that did not complete Python/managed/disaster consumers.
Finish disjoint recovery members, serial catalog activation/partial inventory,
managed dynamic archive ownership/enrollment, Python fixtures/oracles and coherent
128-cell budgets. Do not publish compile-only legacy disaster behavior.

## Latest public physical-group controls checkpoint

Capture CG-07-group-controls-02 passes all ten managed cases, retaining all nine
parent names. The added public SDK case covers both image forms: actual physical
identity/occupancy, guarded transfer refusals and deadlines, real election,
receipt replay, old-token reads and new writes. The original membership-floor
case now holds real engine sync to prove a queued transfer expires before mutation.
Public counter inventory observes all three actual group owners.

The SDK exposes physical log observations and separate historical archive status.
Neither grants quorum, serving or compaction permission; retained entry count is
not disk usage. Guarded transfer preserves caller term/revision/target and checks
the invocation deadline at owner execution. Lost/expired replies remain uncertain
about admission. There is no extra worker, bank or raised resource ceiling.

The Rust manifest has 2133 inputs, SHA256
09f5447c42949fb573c90a8d28fc0d5fc7ecedaa3bf10efbaef705d6c19029cd.
Shared execution passes 179 cases with two ignored fixtures. The three host
cases, public SDK case, counter build, native-only library compilation and five
static checks pass. All 181 execution names remain. Strict Clippy retains 222
diagnostics, 202 dead_code, with unchanged keys; package builds retain 27
performance errors. Plan validation retains its index/Purpose and reviewed-anchor
failures; all seven recorded inputs match 824e0a20. Do not refresh baselines merely
to pass. The first failed capture and corrected source/artifacts are retained.
Full library and RustFS were not rerun; the dedicated backend VM is stopped.

Next feature priority remains the original performance/fleet consumer cutover:
physical group layout/placement, replicated cell enrollment, cell versions/tokens,
all HTTP/read/retry options and whole-group recovery. Complete the original four
remaining public gates, lifecycle failure/cancellation and retained nonvoting debt.
Then implement exact-reference S3 learner activation/archive-hold retirement and
refresh same-source RustFS recovery/load. Keep CG-07 IN_PROGRESS, CG-09–16 TODO,
the goal active and PR #160 draft. Consult group_controls_work in both ignored
continuations for preservation/publication and any later live handles. Preserve
the eight diagrams and exclude both requested MR progress basenames.

## Latest managed maintenance checkpoint

This section supersedes the historical checkpoints below. Source
CG-07-managed-maintenance-16 passes all nine managed Node cases (102.06 seconds),
retaining all eight earlier names. Both image forms complete repair, maintenance stop submitted by the survivor leader, actual Node join/signed offline proof, retained paused return,
fresh resume, terminal capacity/disruption settlement and returned-leader writes
for initial and joined members. Duplicate receipts and old tokens survive. Direct
paused writes, old-boot stop and wrong-child same-new-boot resume refuse; the wrong
child preserves PayloadConflict, an unchanged root and paused admission.

Implementation adds bounded complete physical-group leader-load sampling, exact
returned-boot retained startup without genesis/missing-claim creation, and a
barrier-captured temporary application refusal. Effect scheduling handles the
resume race without quarantining a temporary refusal. Peer maintenance stop/resume
release their transport waiters after exact rooted preflight and bounded worker
enqueue, returning Unconfirmed while fresh proof and guard sync remain Node-owned.
This breaks the three-RPC/two-slot metadata dependency without raising capacity
or accepting queued work. Local/non-maintenance semantics stay intact. Reconcile
uncertainty through actual joined closure or fresh resumed proof, using the same
rooted intent; a submission storm competes with the worker's proof budget.

The final Rust manifest has 2130 files, SHA256
55e9323085d42f58d0fa77d5eb4b806eb8412e3528c7e129aab14a74b04b789d.
Broader qualification is terminal. Catalog 23 and shared execution 179 pass;
two original owned process fixtures remain ignored and all 181 names remain.
Unit build, scan five, admission three, fleet 28 (two existing Docker Engine
cases ignored), fleet-action wire six and query-wire twenty pass. Full library
is 1061 passed, the same retired inspection-protocol failure and two ignored.
All 1059 parent names remain with five scan cases added. Host three, public SDK
one, counter/effects builds, retained effects smoke, locked native-only library
compilation and five static checks pass. Strict Clippy remains 222/202 dead_code
with unchanged diagnostic keys; package builds retain 27 performance errors.
Plan validation remains 35 passed, one generated index/Purpose failure and one
reviewed-anchor error, with all seven recorded inputs unchanged from 004d1051.
No baseline, assertion, timeout, quota or stack was relaxed. Local opt-level-zero
profiles keep assertions/overflow checks; effects smoke uses the SQLite store.

Consult managed_maintenance_work in both ignored continuations for final checks,
immutable evidence, publication and any later owned handles. All current checks
are terminal. Preserve failed captures, source/artifacts and the eight diagrams. Both requested MR progress basenames
remain excluded. No final-source RustFS, independent-host, load or release claim.

Next feature priority is original executable consumers and public lifecycle/
ingress/occupancy/feature-off acceptance, including the 27 performance compilation
errors, retained nonvoting inventory and lifecycle failure/cancellation
ownership. Then implement exact-reference
S3 learner activation/archive-hold retirement and refresh same-source RustFS
recovery plus replication/reclamation load. The retired inspection oracle, strict
lint and plan anchor/index gates remain required. CG-09–16 retain their complete
scope. Keep the goal active and PR #160 draft; do not merge.

## Latest managed peer replacement checkpoint

The follow-up on e8f9352d exports the nested startup cause through the SDK and
adds managed_group_replacement_and_joined_restart. All eight managed cases pass;
all seven original cases remain. Both image forms qualify actual peer seeding,
RawNode catch-up, joint finish, durable settlement replay, retained removed-member
physical debt, actual leader handoff, survivor writes and canonical retained
joined-member startup. Duplicate receipts, old tokens and new writes survive;
the old target-boot grant refuses before submission with no root mutation.
No runtime guard, timeout or quota was changed. The fault drill reproduces a
committed terminal CAS with lost write/confirmation replies. Provider I/O from
that settlement now becomes Unconfirmed at the movement reconciler boundary;
the next invocation resolves its permanent receipt. Corruption/authority errors
retain their typed failures. Initial promotion NotReady is also uncertain;
reconcile the same admitted intent and retain its debit.

Final checks pass the library build, 28 fleet unit and six wire cases (two existing Docker Engine cases ignored), native-only
library compilation and five static checks. Strict Clippy remains 222/202 dead_code
with the same diagnostic keys; package compilation retains 27 performance errors.
The added plan-validator run exposes two pre-existing failures: reviewed anchor
drift and the generated index/Purpose mismatch. Their inputs match e8f9352d.
Review the anchors and generator contract; never refresh hashes merely to pass.

This remains a local TLS/SQLite component gate with fixture catalog/attestations.
It does not complete managed_group_lifecycle. Next implement/qualify the rooted
maintenance gate, readiness, owned stop, offline proof, retained return and
fresh resume/capacity settlement for a joined member, including failure and
cancellation ownership. Then port original fleet/performance consumers, repair
the retired inspection oracle and strict lint/build gates, implement exact S3
learner seeding/archive holds and refresh same-source RustFS recovery/load.
CG-09–16 remain required. Keep the PR draft and goal active. Consult
managed_lifecycle_work in both ignored continuations for captures, immutable
artifacts, preservation, publication and any owned live handles. Preserve all
eight user diagrams and exclude both requested MR progress basenames.

## Latest cold managed group checkpoint

The follow-up on b9be4de7 implements explicit standby inventory and exact-root
first range selection, journaled import freeze, catalog-owned namespace execution
and boot-bound capacity at initial birth admission. An Active hint cannot reuse
old-boot capacity. The negative admission case preserves the root; fresh actual
Ready/Active admission permits the identical proposal. Unselected reservations
retain their physical references.

Final source CG-07-cold-managed-group-06 passes all seven managed Node cases and
23 catalog cases. Both image forms complete RF3 genesis, two independent cells,
joined close, canonical retained startup, duplicate receipts, old-token reads and
new quorum writes. Deployment bounds are explicit fixture attestations. Full
shared execution is 179 passed, two owned process fixtures ignored. Twenty wire
cases, three host cases and one public SDK case pass, along with counter/effects
builds, the original retained smoke, native-only library compilation and five
static checks. Full library has 1056 passed, one retired inspection failure and
two ignored. Package builds still fail on 27 performance errors; strict lint remains 222 diagnostics, 202 dead_code.

All qualification jobs are terminal. Consult cold_bootstrap_work in the ignored
continuation for immutable artifacts, source hashes, failed attempts, preservation
and publication. Next feature priority is joined-member startup and whole-group
repair/drain/maintenance/stop/return/resume with real debt/accounting, then original
consumers/public gates, exact-reference S3 learner activation and current-source
RustFS recovery/load. The full managed lifecycle and CG-09–16 remain required.
Keep PR #160 draft and the end-to-end goal incomplete. Preserve all eight user
diagrams and exclude both requested MR progress basenames.

## Latest shared membership and managed ownership work

The user-ordered merged-source checkpoint is published to draft PR #160 at
2e400133 on origin/main 981a5417. This follow-up implements the shared
finite Ready/send fence, exact physical message admission retention, committed
configuration announcements and joined managed boot/directory/Node stop owners.
The entered-socket regression reproduced a send-fence/unreachable-hint cycle;
source-04 releases the source permit after physical exchange before advisory
feedback, retaining each actual checkpoint producer independently.

Source-04 passes full shared execution179/0/2, managed component3, membership9/0/1,
wire20, host3, public SDK1, counter/effects builds, original effects retained smoke
and five static checks. Full library1055/1/2 retains only the retired inspection
protocol failure. Strict Clippy222/202dead remains a failing gate, with no newly
unused methods; performance compilation still has27 errors. No release/MVP claim.

Final review reproduced rejected advertised endpoints and an invalid log owner
consuming a rooted boot. Source-06 validates node/disk before engine opening and
all immutable descriptor fields before pin/boot mutation, preserves advertised
addresses separately from bind addresses, and passes all five managed Node cases
plus the membership selection (nine passed, one owned child fixture ignored).
The final broader chain is terminal: 179 execution cases passed, two child
fixtures ignored; library 1055 passed, one retired inspection-protocol failure
and two ignored; wire 20, host three and public SDK one passed. Counter/effects
builds, the original retained effects smoke and five static checks pass. The
locked native-only cellar/cellar-python library check passes with default
features disabled and no Python runtime. Strict Clippy retains 222 diagnostics,
202 dead_code, with the same code/message/primary-file set as source-04.
Component Cargo builds still fail on 27 performance-binary errors.
Consult managed_fence_work in the ignored continuation for exact immutable
artifacts, failed attempts, backups, publication and any remaining owned handles.

Next feature priority: nonempty managed group lifecycle and legitimate cold
range/inventory/capacity/birth bootstrap, then original consumers/inspection,
exact-reference S3 learner activation, remaining public gates and current-source
RustFS recovery/load. Active-node fixture input and metadata-only standby startup
cannot establish that full gate. CG-09–16 remain required; keep PR draft and do
not merge. Preserve eight untracked diagrams and exclude the requested MR JSONs.

## Latest merged-source qualification and requested next work

Local merge 9df1389f contains counter checkpoint 41ab8b4d and origin/main
981a5417 (PR #165). Capture CG-07-public-counter-03 passes the rebuilt counter,
original public SDK case, twenty query-wire cases, three namespace-host cases
(both image forms), effects build/original retained smoke and all five static
checks. Full normal library is 1055 passed, one failed and two ignored; the
failure remains the retired inspection-cancellation protocol. Performance binary
compilation and strict lint remain separate failing gates; see progress for
final source-bound diagnostics. No current combined RustFS/CI matrix claim.

The user requests finishing this qualification and updating draft PR #160 before
implementing the shared membership fence, managed boot, owned directory refresh
and Node stop services. The upstream fence changes the retired owner only; the
shared runtime must retain prior messages through physical sends and freeze a
finite Ready boundary before membership publication. Managed startup must bind
and sync the exact boot before group attachment/publication, use managed group
permits, join directory work on shutdown, and install Node's existing stop owner.
Keep all original guards until their real replacements and tests exist. Preserve
the remaining public cases, S3 learner activation and CG-09–16 scope.

Newest state: local counter checkpoint41ab8b4d and merge9df1389f include newly
fetched main981a5417 (PR165). PR160 remains at published fc4a8d31; do not describe
the new merged source as published or qualified. Three merge conflicts are
resolved without restoring the predecessor dispatcher or weakening assertions.
Post-merge source03 qualification is next. Record/poll its exact owned handle;
do not edit Rust while live. Source02/earlier evidence retains its original base.
Audit the upstream membership-send fence against the separate CellGroupOwner
Ready/effect/send ownership before qualifying managed moves. The next complete
feature remains actual managed boot/directory/stop integration and dependent
consumer ports; four original public gates and all backend/CG09–16 scope remain.

Latest unpublished work on fc4a8d31 ports the public counter to one shared group
and two independent cells per node, with explicit public namespace/archive setup,
replicated enrollment and typed native/Axum projection. No production verification
imports or per-cell registration remain in that executable. Its original smoke
passes three full drills; the extra HTTP contract and missing-catalog guard pass.
The native_cell_groups_public target now exists and passes the original
sdk_many_cells_share_group case. The other four public cases remain missing;
do not replace their managed/admin/feature-off oracles with the counter result.
Source-02's overall native Cargo invocation still fails on twenty-seven old
performance API errors despite emitting its fresh public test executable.
Current-source checks: wire20 pass; host3 pass across both image forms; normal
library build and original two-run effects smoke pass. Full library1049/1/2 retains
only the old inspection-cancellation failure. Strict library Clippy234/214dead_code
is unchanged by code/message/primary-file comparison. All five static checks pass.
The next feature dependency is actual managed startup: registration refuses
managed namespaces/node-directory options; Replica bootstrap is unmanaged; Node
startup returns no Fleet stop services. Preserve capability digests, exact
catalog/node/disk/process/storage-instance boot binding, synced lifecycle guards,
permanent claims and fresh group authorization when wiring those owners. Do not
make fleet/performance callers compile by dropping their managed behavior. Read
public_counter_work in both ignored continuations for exact source/artifact hashes,
retained setup failure, completed cases and owned live handles. Do not edit Rust
while an owned build/test/format job remains live. No timeout/quota/stack increase
or assertion weakening is permitted. This newest section governs over historical
checkpoints below; the goal and CG-07 remain incomplete.

PR #160 is the authorized draft checkpoint; do not merge. Preserve/exclude the
user's eight diagram files and both MR progress basenames. Keep the canonical PR
checkout and isolated effects checkout aligned after publication. All CG-01–16
requirements remain intact, and the end-to-end goal remains incomplete.

Start with [remaining work and priorities](remaining-work.md). The next MVP work
is the focused public SDK surface and counter/native/Axum/performance/fleet
consumer ports, then managed directory/startup and whole-group lifecycle,
exact-reference S3 learner activation/archive holds, and all original public,
build and current-source RustFS/DR/load gates. Transfers, split/merge, placement,
hibernation, managed recovery and full load/release qualification remain required.

Latest source adds controller-owned public replica candidates, per-attempt
limits and an untried observed leader fallback under the original invocation,
input, minimum token, deadline and attempt bank. Authenticated reply advice is
not authority. Incoming RPCs execute locally. Queries retain physical SQL and
transport ownership after waiter expiry; responses expose the actual replica.
A reproduced SQL deadline-envelope race is fixed without increasing timeouts or
changing ordinary storage refusals.

Fixed-08 passes twenty-one focused cases and the complete native execution suite:
177 passed, zero failed, two ignored. Fixed-07's forty routing repetitions apply
to unchanged production/new cases. The library has 1049 passed, one failed and
two ignored; all twenty wire cases pass. Host-fixed-09 passes all three host cases
across both image forms. Strict library Clippy still has 234 diagnostics, with no
additional code/message/primary-file diagnostic versus the prior checkpoint.
The overall native Cargo command still fails on unconverted counter/performance
APIs. Do not present the emitted component artifact as a package pass.

The effects example now retries only definite-unsubmitted readiness refusals
under the same command ID/input/deadline, and lets Node drain before inspecting
Raft's final report. Original close assertions and the original smoke are intact;
close diagnostics are removed. All six original smoke trials pass at
drain-fixed-12, twelve process runs including retained-disk restart.
Production/library Rust matches fixed-08; the only later Rust
changes are the fixture's owning Entry import and this example. Effects smoke
uses the SQLite development object store. Current combined RustFS, managed DR,
load and public orchestration remain unqualified.

Read public_replica_routing_work in the ignored continuation for exact source
hashes, immutable executables, retained failures, backup and owned handles. Finish
every owned job before staging Rust. An observation timeout is not failure; never
restart a live build/test merely because output has not arrived. Historical
sections below describe scoped checkpoints; this newest section governs.

Latest unpublished WIP fixes retained-preparation reuse and the completion phase
of an already synced seed. Boundary probes reproduced the previous three native
failures: repeated sync of the same retained page root, and a source-process
watch rejecting completion after persistence succeeds. The probes are removed.
The original LOCK, no-extra-sync, queued-revocation, uncertainty, recovery and
fresh-quorum assertions remain. An added entered-fence expiry case preserves the
original deadline and checks cold recovery of the actual completed write.

CG-07-seed-retained-fixed-02 passes all three formerly failing native cases,
including both image forms and the added entered-fence expiry cut. Only that new
case has a two-second operation deadline inside the unchanged peer five-second
guard; original cases retain ten seconds. Its complete native execution suite
passes: 167 passed, zero failed and two ignored in 452.06 seconds. All owned
build/test/check jobs are terminal. The full WIP, source inputs and immutable
executables are preserved under the normal checkout-specific qualification target.
Fixed-01's production/library and example Rust are identical to fixed-02. Its
normal unit target and effects binary build; original two-run effects smoke and
five static checks pass. Full library: 1048 passed, one failed, two ignored
(retired inspection protocol). Strict Clippy: 235 diagnostics, including 215
dead_code, with none in the six production files changed for these fixes.
The overall native Cargo command still fails on fifteen counter-binary API errors.

The earlier gateway-backend-fixed-03 checkpoint has 164 passed, three failed and
two ignored; all 21 targeted gateway/cold cases and 39 lifecycle cases pass.
Fixed-02 resolves those remaining three failures and passes the complete native
suite. This component result does not replace the failing package/library and
strict Clippy gates.

Canonical archive startup creates/syncs its scratch parent before archive work.
The effects example retries typed busy/overload with the same command identity,
input and original deadline. Eight retained runs pass at the earlier fixed-02
source and two more at gateway-backend-fixed-03. These are SQLite development
object-store smoke runs, not RustFS, managed recovery or load qualification.
Fixture backend declarations and cold oracles retain exact immutable namespace
metadata. Runtime/domain/schema/backend guards remain unchanged.

Next port public counter/performance binaries and real managed shared inspection
cancellation,
finish canonical managed directory/startup and exact-reference S3 learner
activation. All five original CG-07 public gates, refreshed real Docker-fenced
RustFS recovery/load qualification, CG-09 through CG-16 and the combined hard
cutover remain required. Strict Clippy and the old inspection cancellation test
are open. At that earlier checkpoint the WIP remained unpublished; no final
system/MVP completion was claimed.
Historical sections below describe scoped checkpoints, not combined qualification.

The executable design and implementation plan is delivered. This handoff scopes
the remaining end-to-end implementation and hard cutover, including the full task
and release gates, for subsequent execution.
This handoff does not claim completion of the
shared runtime, a production cutover or measured TiKV
performance parity. The target is the same partitioned multi-Raft pattern: many
whole cells per group, one Raft machine per group replica, and many groups sharing
node resources. A group spans voter nodes; it is not all cells on one node.

## Starting point

Reuse codex/shared-cell-groups and [PR 160](https://github.com/crabbuild/cellar/pull/160).
Keep the isolated effects checkout and PR checkout aligned at each published checkpoint.
Preserve the user's untracked diagram and both excluded MR progress basenames.
The current goal remains incomplete: the SDK now uses the shared host, while
managed startup, remaining public consumers and the final combined release/load
envelope are unqualified. Historical sections below describe earlier checkpoints;
the newest progress section governs current implementation and validation.

CG-01 through CG-06 are DONE at their scoped native boundaries. Their refreshed
records remain under .cellar/cell-groups-evidence/CG-01-06-gates-e32115aa-02/.
CG-06 also passes the actual Docker-fenced, all-voter-disks-deleted RustFS drill
in both image forms at f8aacd05. Fresh history/genesis/quorum activation, receipt
restoration without replay, S3 minima, old-launch refusal, new writes and retained
restart are qualified at that unmanaged local boundary. Its Docker record is
.cellar/cell-groups-evidence/CG-06-docker-f8aacd05/qualification.json.

CG-08 is now DONE at 4ea70e483e84ca88d77ca062278edb5ff2389646. All twenty-two current-source commands
pass, including all ten original required commands, ten exact native effects
cases, twenty-four library regressions and the full shared execution target
(164 passed, 2 ignored), and the affected archive-controller suite
(16 passed, 20 explicit RustFS ignores). The same-source/executable real RustFS case passes
both image modes with seven signed probes and independent full archive replay.
The backend and dedicated VM are stopped, data retained and default context
preserved. Source preflight and unchanged task evidence validation pass.
Record: .cellar/cell-groups-evidence/CG-08-gates-4ea70e48-01/record.json
SHA256: a072fb6fd8957b6afd5fdf4dffc88c312a0e34c2e1f5c4cfd81b4d2456ea9d0c
Executable SHA256: 85ceb50508a519e2b1fd5198f47969185438f77c30d09e9de6ab884fd6a7cce6
All source hashes, real streams, original capture record and executable are
retained locally and backed up. See [progress](progress.md) for scope and failures.

The namespace-host component now passes its ten-command checkpoint. It has
bounded namespace/class registrations, history-derived SQL paths, logical cell
handles, controller-owned queries and original enrollment deadlines. All three
new host cases pass both image forms, including eight cells in one physical group
on every voter and held-query shutdown. Execution/archive/effects regressions and
strict checks pass. Evidence is under
.cellar/cell-groups-evidence/CG-07-namespace-host-01/record.json.
This binds already bootstrapped services; canonical startup, public SDK routing,
ingress and managed whole-group lifecycle remain unqualified. Move to those
consumers next, using this component rather than another per-cell binding owner.

CG-07's synchronous command-admission checkpoint now passes all nine focused
commands: the exact new regression, full execution/effects/archive suites,
all-target strict Clippy, format/layout and dependency/docs checks. The record is
.cellar/cell-groups-evidence/CG-07-command-admission-fixed-02/record.json.
Its source patch, 4680 source hashes, three executables and actual streams are
retained and independently backed up. This is a shared-runtime prerequisite;
the public SDK/fleet cutover and all original CG-07 acceptance cases remain open.
Next implement the canonical namespace/class registry and shared host with logical
cell handles, then complete managed whole-group lifecycle and accounting.

The latest managed routing/repair work converts Begin/Promote/Finish to actual
physical-group controls (Abort is also implemented). Rooted history, permit/plan,
phase/revision and full occupant placement checks precede normal configuration;
actual durable apply plus a fresh quorum precede success. Native RawNode catch-up
and original deadline/uncertain-result rules remain. At that historical checkpoint Activate was still the old per-cell consumer.
The later peer learner work has converted it; S3 exact-reference transfer and
current-source qualification remain open, without peer fallback for S3.

Managed route discovery projects committed joining bindings through rooted node
views. Configuration apply/checkpoint install trigger reconciliation; ordinary
known-peer traffic and cell writes keep their hot path. One missing-target retry
is bounded before frame admission. Stable physical/checkpoint factory lifetimes
survive advisory refresh; individual transfers retain exact route generations.
Explicit replacement/removal still revokes old owners and stale refreshes. New
factory views are selected once per transfer, not per chunk. Two new parked-engine
registration regressions are uncompiled/unexecuted. The existing query-auth test
body is byte-identical after moving its fixture to a reusable sibling.

Final CG-07-managed-routing-advance-04 retains 4726 inputs (SHA256
bfdbc3c3ff638d7cfd20b8034626e825e33c9fd09e3e9be78beb8713e6f14053)
and the same 36 inherited library errors, with no new route/repair diagnostic or
non-vendor warning. Intermediate type errors and their fixes remain recorded.
The standard unit-test compile attempt, CG-07-managed-routing-test-01, stopped at
that ordinary-library failure before test modules compiled; it ran no tests.
Read the newest progress section and exact owned handles before editing. Full
managed startup, all five original gates, fresh native/RustFS/load qualification,
archive hold retirement and CG-09–16 remain open. Do not publish unqualified WIP.

The latest managed-genesis implementation replaces the receiver's old cell
registration/activation with activate_managed_initial_group. Catalog I/O enters
the installed execution domain even when polled elsewhere. The SDK rechecks its
namespace capability, rooted birth and actual initial voter plus synced boot,
then delegates whole-group recovery/attachment to the existing provisioning
owner. It returns only the actual durable fleet guard, never a quorum/serving
certificate. Original deadlines, late-reply suppression, owned physical joins,
retained-preparation retry and current-roster/shared-engine failure checks remain.
Attached retries validate without reopening pages or adopting the existing
registration lifecycle. Immutable namespace/directory/backend profiles share the
node image inventories and a single preparation/parallel bank. Their caches and
fixed peer metadata are charged within the original total. Canonical startup
configures these explicit resources; the managed startup gate is not lifted.

The first two locked builds report 36 errors rather than 40, retiring all four
genesis receiver errors with no direct new code diagnostics or non-vendor
warnings. Final capture CG-07-managed-genesis-advance-04 includes original
unconsumed-reply expiry, the existing 60-second maximum and typed catalog-error
preservation. Its terminal result also has 36 remaining errors and no direct
new diagnostic/non-vendor warning. All 4723 final source inputs are retained
(SHA256 25b5a30439963dea58e34d16208b4f2572f37d6fa257c1c35dc2c8afca4ae3c6),
and all captured Rust inputs match at validation closure. All four compiler
handles are terminal. Final formatting, layout, dependency isolation,
documentation and diff checks pass; all owned validation processes are terminal.
Static review retains all 43 original assertions plus seven new profile refusal
assertions, without executing or compiling them. Read its review-resolution.json
and the newest progress section before editing; no Rust edit while an owned
build/check is live. Existing provisioning
behavioral assertions remain, with namespace profile/backend registration and
new early-owner/budget/duplicate refusals. The tests are still uncompiled and
unexecuted. Next use these profiles/owners for managed peer/S3 learner activation,
real group repair and trusted target routes, then remaining legacy retirement,
node-directory/managed startup and all five original public gates. No managed
native/RustFS qualification or full-goal completion is claimed.

The latest path correction makes canonical startup, controller provisioning and
independent archive replay share ManifestPageStore::group_pages_path. Serving
owners use groups/<cluster>/<namespace>/<group>/<incarnation>/pages under the
same node base; the verifier still has an independent base. Existing physical
fault/restart test bodies are byte-identical outside their independent expected
path helper. Their original assertions remain unexecuted and uncompiled. The
workspace-volume locked library check still has the same 40 errors, with no new
primary path-code error or non-vendor warning. CG-07-provision-path-advance-01
retains 4722 source inputs (SHA256
87cdfd5273f790446ac1753f5593bdfe88d3e5ee8f0a6fb2a095298e5496bad3).
Final formatting, layout, dependency isolation, documentation and diff checks
pass; all owned validation processes are terminal. The new path is implemented
but unqualified. Continue namespace-bound image
profiles and existing controller-owned managed activation/registration, followed
by real repair/genesis consumers, old caller retirement and the original gates.

The newest seed implementation adds prepare_managed_group_seed on the existing
shared complete-checkpoint stream. Fresh root admission binds the active target
reservation and the selected source's member/node/disk/process boot. Authenticated
metadata must contain the exact Seeding permit/plan; revisions cannot regress and
catalog time consumes the original deadline. The serialized engine checks its
last synced destination boot at stage and before install fence. Late delivery
cannot erase durable receipt/debt or report late startup success. Managed joined
bootstrap/revalidation requires the actual receipt, permanent claim, rooted Live
group and exact running boot. Both genesis-guarded and later-enrolled source
origins retain normal successor checks. Unmanaged entry points check namespace
ownership. Catalog preflight/staging/joined delivery use the original transport
deadline plus process/shutdown cancellation; catalog and handshake time is deducted
before forwarding, and ownership reads stay inside directory operation bounds.
All three checks report the same 40 outstanding
legacy errors, with no direct new seed/storage/bootstrap/source-auth diagnostic
or non-vendor warning. All 4722 captured source inputs are retained and all Rust
inputs matched the final CG-07-managed-seed-advance-03 at its validation point. The workspace volume is writable
again; the reviewed build/checks return to its normal checkout-specific target.
The final formatting, layout, dependency, documentation and diff checks pass;
all owned validation processes are terminal.
Five new descriptive profile/origin/guard regressions are unexecuted and grant no
physical/quorum proof. No managed/native/RustFS qualification follows. Read the
newest progress section and invariant-source-review.json. Next use existing
controller provision/registration ownership for managed learner activation, add
actual group repair begin/advance and managed genesis consumers, finish managed
S3 learner restore, remove old seed/inspection/host callers and pass all five
original CG-07 cases. Hold retirement, refreshed native/backend gates and CG-09–16
remain open. The subsequent path correction described above unifies provisioning
and canonical startup. Its one image-backend profile still needs immutable
namespace-bound profiles sharing node admissions. Retain/extract the common
seed_transport deadline/process/shutdown helpers when removing old seed RPCs.
Do not enable managed canonical startup or publish before qualification.

The newest query cutover removes retired per-cell SDK query admission/types,
host query execution, routing loop and request/reply body codec. QueryRoute now
accepts only a physical group plus logical cell, refusing the old Cell variant.
Current query/command/enrollment/receipt framing remains purpose separated. Common
MAC/framing, exchange, origin permission and deadline/cancellation/revocation regions
are byte-identical to baseline; the source review is not executed qualification.
Wire security oracles now use logical tokens/physical routes. The original grant
oracle uses synced shared engines/start_shared transport and retains all 18
assertions; a new regression requires old route/request/reply refusal. Tests are
unexecuted. The sequential locked check falls from 65 to 40 errors, with no primary
query-path error or non-vendor warning. Remaining host.rs errors concern predecessor
startup services. All 4719 captured source inputs are retained and all Rust inputs
still match the reviewed final CG-07-query-cutover-advance-03 capture. All three
sequential checks report 40 errors. Review restored exact returned-token equality
in the ported wire oracle before the final formatted source; tests remain unrun.
Format/layout, native dependency,
documentation and diff checks pass; all owned validation jobs are terminal.
The workspace target remains EPERM;
only this checkout's ignored temporary system-disk target is reused. No new tests,
Clippy, RustFS or managed qualification is claimed. See the newest progress section.
Next finish actual complete-group managed repair/learner seed and genesis owners,
remove old seed/inspection/host consumers, install directory/startup ownership and
pass all five original CG-07 cases. Convert old public read/Axum fixtures without
weakening oracles. Hold retirement, refreshed native/backend gates, CG-09–16 and
the release matrix remain open. Do not publish unqualified WIP or mark the goal done.

The newest action work routes fleet execution through the installed shared SDK,
with synchronous original-deadline/control admission, exact synced boot checks,
internal observers and unchanged authenticated remote receiver checks. Restart
handoff/resume now address GroupHistory. Actual serialized group owners recheck
RF3 term/revision/committed and survivor matched/active progress, plus the exact
synced quiescence selector for transfer. Expiry is tightened to the original call;
late entered work stays uncertain. Obsolete per-cell fleet action dispatch is
removed and restart reporting carries physical histories. The first diagnostic
falls from 90 to 70 errors; after fixing stale report types the final rebuilt
library reports 65. All captured Rust inputs match; no primary diagnostic is in
the converted action/readiness/handoff/resume paths. Four new regressions are
unexecuted and no runtime/backend qualification follows. Format/layout, native
dependency, documentation and diff checks pass; all owned jobs are terminal. Read
CG-07-group-actions-advance-01/-02 and the newest progress section. The workspace
volume still returned EPERM after cleanup; the final rebuild uses a fresh ignored
checkout-specific system-disk target, as disclosed and recorded in environment.json.
Preserve the original evidence and user diagrams. Next remove legacy query
consumers while retaining shared authenticated framing/security oracles; finish
actual whole-group managed learner/repair/genesis and installed directory/startup.
All five original CG-07 cases, explicit hold retirement, refreshed native/backend
qualification and CG-09–16 remain required. The goal is incomplete.

The newest fleet decision core uses physical GroupHistory throughout reservation,
topology and isolated repair, with GroupRepairPlacement results and no cell-name
identity. One replica costs one engine slot while full image/staging/memory debt
remains charged. Namespace-qualified group IDs stay distinct; two current
incarnations cannot coexist in topology, and a new incarnation cannot reuse or
erase old reservation debt. Docker recovery now takes RangeDirectory handles and
checks rooted group authorization before repair observations. All 96 enabled core
tests and strict all-target Clippy pass, including three new identity/debt cases;
the first missing-import build failure is retained. Eight binaries and 4718 source
inputs are hashed under CG-07-group-model-advance-02. The runtime diagnostic falls
from 100 to 90 errors, with no primary error/warning in the converted paths and no
captured Rust input changes. Format/layout, dependency, documentation and diff
checks pass; all owned validation jobs are terminal. No public SDK, managed,
Docker or RustFS qualification follows from pure core tests. Preserve shared TLS query/command/enrollment/receipt framing while
removing the old per-cell query consumers, then complete group action RPCs,
directory ownership, startup and all original CG-07 gates. Persistent hold
retirement, refreshed native/backend gates and CG-09–16 remain unfinished.

The newest implementation replaces both managed removal verifier callers with
complete group replay and explicit private physical inventories/shared pools.
A persistent acquire journal chooses one intent before S3 mutation, restores the
same fixed cut after restart, and reconciles its exact allocation after lost
responses. A new intent needs a fresh registry proof that the previous revision
can no longer commit. Receiver admission precedes page scans and follows physical
ownership through cancellation. Format passes. The locked diagnostic falls from
112 to 100 errors, with no primary error/warning in the new paths. All captured
Rust inputs still match. Read CG-07-managed-archive-advance-01 and the newest
progress section. Format/layout, dependency isolation, documentation and diff
checks pass in the corrected toolchain environment; all owned jobs are terminal.
Five new regressions and Clippy are unexecuted while the library fails. Persistent hold retirement remains explicit and
unfinished; do not release on drop or borrow a publisher hold. Next close remaining
group models/action RPCs/legacy consumers/directory/startup, convert old verifier
fixtures, and pass all original CG-07 and refreshed native/backend gates. CG-09–16
and full release qualification remain open. No runtime changes are published.

The newest work cuts fleet quorum RPCs over to the actual shared SDK gateway
and complete physical group roots. Published cuts commit full membership plus
configuration; authenticated subtree mutation summaries distinguish data changes
from protocol-only progress. Fleet archive verification now uses complete group
checkpoint/tail replay and exact persistent holds. Live receipt payloads are
hash-addressed under the existing page bound while index rows and batch byte
ceilings remain unchanged. Per-cell fleet quorum requests/read variants and the
old host RPC implementation are removed. The first library check has 120 errors;
the second and final checks each have 112, with no primary error in the new
metadata/coverage/summary/receipt modules. The final check includes configuration
order and descriptor ownership review. All 4714 source inputs are captured and
all captured Rust inputs still match. Read CG-07-fleet-root-advance-01/-02/-03
source captures and the newest progress section. Format/layout, dependency,
documentation and diff checks pass. Regressions and Clippy are unexecuted while
the library fails. All owned jobs are terminal. No native/backend qualification
or publishable runtime is claimed.
Next implement the owned hold-acquire journal and full replay receivers for both
managed verification adapters; do not reintroduce a single-image archive or fake
scope. Then group placement/repair, action RPCs, node directory, managed startup
and all original CG-07 gates. The changed marker-1 root shape needs fresh full
qualification; earlier CG-06/08 backend evidence remains historical/source-bound.

The newest SDK work adds physical node inventory and authenticated inspection
from the real shared engine/roster, preserving pending provisioning debt,
quarantined/unattached slots and original deadline/budget ownership. Transport
routing uses a weak shared-SDK gateway and the actual installed trust cut. Local
node profiles can now be configured; managed startup is still gated. The first
sequential diagnostic reports 124 errors with no primary error in the new node
metadata modules. The second locked check also reports 124 errors with all
captured Rust bytes unchanged. Follower-safe membership metadata is implemented: its distinct
ReadIndex context binds the origin member and accepts replies only from the
current leader, while execution/seed contexts and follower execution refusal
remain unchanged. The new two-image, three-engine regression is unexecuted while
the library fails. Read CG-07-node-inventory-advance-01/-02 captures and the newest
progress section. Next convert the whole-group fleet observation/publication
codec and complete-root archive/removal proofs, then repair/restart RPCs, the
installed directory owner, managed startup and all five original CG-07 cases.
This is local unqualified implementation, not a native/backend release gate.

The newest SDK work adds guarded physical-group enrollment and permit fencing
with typed refused/uncertain outcomes and a fresh quorum observation after durable
apply. Minimum membership reads defer ReadIndex until apply and re-arm after a
configuration overtakes the barrier, retaining their original budget/deadline.
A fixed control-service registry joins actual movement/restart worker lifetimes
before consensus/storage shutdown; internal observers do not retain the last
external SDK lifetime. Startup checks installed host/boot/lifecycle identity.
Managed canonical startup remains gated. The first diagnostic reports 165
errors; the final captured check reports 157 and no direct diagnostic in the new control/read/service modules. The new
SDK now retains the real transport and sends exact-boot stop/fence RPCs on its
existing authenticated lane, with original deadline and control admission
captured before returning the waiter. The receiver owns admitted mutations and
no cell/group alias is chosen. Captures are CG-07-physical-controls-advance-01 and
-02. The new real-sync and service ownership
regressions are unrun while the library is failing; read the source capture under
CG-07-physical-controls-advance-01 and newest progress section. Do not treat this
as native or RustFS qualification. Next implement the physical RPC/inspection
owners and whole-group archive/removal proofs, then managed startup and all five
original CG-07 acceptance cases.

The latest spare work replaces namespace import's cell inventory with an
admitted physical-group set and an immutable frozen topology cut. It settles
unselected pending births without dropping debt, verifies whole-group quorum
coverage and every selected range, and performs exact-owner adoption plus a
revision-advancing topology unlock. Managed restart birth settlement and the
maintenance/resource/operator inventories now take physical directories. Public
movement/debt views omit a cell field; standalone connection requires explicit
group_directory limits. The first locked diagnostic has 194 errors; its joined
method mismatch and unused re-exports were corrected before the follow-up.
The second diagnostic has 177 errors and no own warning; the import modules
emit no direct diagnostic. Resource/movement/topology/repair models now use
GroupHistory, with final capture CG-07-group-import-advance-03. The new real-CAS
freeze regression remains unrun until the canonical crate builds. Read the three
captures and newest progress section. No
new managed runtime, RustFS, load or release qualification is claimed. Continue
with physical SDK/control RPC owners and whole-group archive/removal proofs,
then managed startup and all five original CG-07 acceptance cases.

Review found that several admitted candidates can share a logical range and
epoch. The fleet range-debt key now includes physical group/incarnation identity;
the directory retains exclusive selected-range ownership. A new invariant test
covers distinct pending keys at the same range/epoch. The third sequential check
reported 174 errors with no own warning before that fix; the final reviewed
source capture is CG-07-group-import-advance-04. The final locked library check reports 174 remaining integration errors;
all captured Rust bytes remain unchanged. The new admission, freeze, import and
inventory modules emit no direct diagnostic, which is not qualification. Both
new regressions remain unexecuted until the canonical library builds.

The newest spare work converts fleet bindings/birth records to physical group
histories and ranges, adds guarded managed genesis and exact local-boot startup
ordering, and adds a fresh ReadIndex membership observation independent of cells.
Inventory traverses complete physical range pages and retained reservation debt.
Earlier cell-bearing records refuse under the new marker-1 protocol identity.
The first diagnostic reported 202 errors and overlapped formatting; it is retained
without qualification. The latest sequential check reports 198 remaining errors
after the later inventory, quorum, boot, typed-error and runtime-history edits.
All new core assertions remain unexecuted, managed startup is
still gated, and old import/cancellation/inspection/movement/restart consumers
must be converted. The separate primary directory pager passes all seven checks
at 66d5ea6a, including nineteen native catalog cases. Its reviewed baseline
passes all four post-gate checks; PR 160 and both checkouts are at c54307c5.
All WIP and diagrams are preserved; managed cutover changes remain unqualified. See the newest progress section and ignored
CG-07-managed-group-advance-01 through -04 records before editing.

The spare SDK is now a group_client component with close, drain and resource
owners. Node shutdown/stop proofs use complete group counts and explicit producer
quiescence; one unfinished command per group is no longer assumed. Transfer uses
actual owner progress with term/revision fencing. Namespace stores are released
by the controller's joined owner, independently of response cancellation. The
latest spare library check has 114 remaining fleet/query/predecessor-host errors;
no canonical acceptance case is qualified. See the newest progress section.
The minimal closed-manifest-pin fix passes twelve checks in the primary checkout
and is published on PR 160 at 110b7a4e (runtime 51d136fb). Both checkouts share
that base with all WIP and eight diagrams preserved. Keep its source-scoped evidence separate from the
unqualified cutover. Its recovery regression retains closed log/group handles
through fresh recovery in both image forms.

CG-07 is IN_PROGRESS in the spare PR checkout. Canonical startup now assembles
namespace registrations, whole-group placements, selected-root recovery, shared
SQL/image resources, controller archival/effects and logical SDK handles. Public
admission and remote ingress are being connected to the same physical owners.
These changes are uncommitted and intentionally incomplete: the first locked
library check reported 132 unconverted SDK/fleet/query/shutdown integration
errors; the second reports 117 after the physical-query and native-effect edits.
No executable or acceptance case is qualified by either run. Preserve all
dirty/new Rust files and the user's diagrams. Do not restore
legacy startup, reinterpret GroupScope.cell or add a mode flag. See the latest
progress section and the diagnostic artifacts in
.cellar/cell-groups-evidence/CG-07-canonical-startup-advance-01/.
The exact source state and remaining work are recorded in the spare checkout's
.cellar/cell-groups-evidence/CG-07-cutover-progress.json.
The previous source preflight is not evidence for these new runtime inputs.
Read plan.py show CG-07 and the existing production callers before editing.

1. Replace canonical host/startup/registration with group placement and cell
   enrollment; do not add a legacy/shared toggle. Use the existing shared runtime,
   controller, coalesced provisioning, directory and registered dispatch owners.
2. Replace per-cell binding capacity with bounded namespace/class registrations
   and separate group/cell occupancy. SDK handles stay cell-addressed and carry
   logical cell versions with their original commit witnesses. Preserve typed
   ambiguity, caller command identities, strong reads and ingress authorization.
3. Convert managed import, capacity, repair, drain, maintenance, stop/return/resume
   and topology to complete group replicas while retaining CAS journals,
   permissions and disruption debt. Update native/Axum/admin/CLI/examples together.
4. Qualify all five original CG-07 cases and its complete source/evidence gate.
   Occupancy one must use the same path. Feature-off Fleet contracts remain intact.

The source-bound investigation record in the spare PR checkout is ignored:
.cellar/cell-groups-evidence/CG-07-startup-inspection-e8edfd12.json.
It records integration gaps, not implementation evidence. CG-09 through CG-16
remain TODO: transfers, topology, placement, hibernation, managed recovery,
workload/crash qualification and deletion of superseded consumers.
The full goal stays active. Final CG-16 repeats every required capability and
profile at one release source; earlier isolated passes cannot qualify it.

Required nullable recovery metadata stays an internal marker-1 hard cutover.
There is no legacy reader or state migration. Prepared recovery data alone is
never engine/serving authority. Keep unknown outcomes and physical joins owned.

The prior whole-group fencing-barrier source is
65c5176975907fb52a53deca58e1ae1f5ba7adec, with 211 native cases and four real RustFS
resume/race scenarios. Its evidence remains at
`.cellar/cell-groups-evidence/CG-06-recovery-fence/`. Historical qualifications
remain scoped to their recorded sources.

The prior bounded-outage qualification source is
1159e9358c106fe1260c3479759e909e413257a4. CG-06 remains IN_PROGRESS. Its
original bounded full-S3-backend outage case now passes in both image forms. The
normal case faults the adapter shared by catalog and archive. The real RustFS
case stops and restarts the owning runner's actual backend container, preserving
its pinned identity, owner, image, volume, resource limits and endpoint. Actual
S3 probe I/O fails during stop and recovers after start; no real-mode wrapper
fault substitutes for that outage.

Warm local Quorum commands progress to the explicit nine-entry retention ceiling
while fresh remote discovery refuses without executing a callback. S3 commands
may commit locally but cannot return S3, and stored minima survive downgrade
attempts. At capacity, callbacks/initialization refuse before execution and
known receipts remain available. Independent complete archive recovery precedes
publication of the held exact checkpoint. Every voter then selects its complete
cut and retires actual debt, allowing new work. A failed remote invocation
retries with unchanged captured inputs, identity, deadline and budget. All three
voter images and logical versions remain exact; eight callbacks occur once.

Twenty exact real RustFS cases pass in both image forms, with seven signed
probes and four owner-checked backend stop/start transitions. Twenty-three
checks pass with 270 Rust cases, seven copied executables and 2580 source
hashes. All four native shared-group suites, all 22 storage cases, locked
all-target Clippy, format/layout, dependency/docs/preflight/plan validation, 37
plan tests, five controller tests, system-Python hashing and independent
source/artifact/selection/credential/backend-transition audit pass. Evidence is
under .cellar/cell-groups-evidence/CG-06-full-backend-outage/. The first-source
inventory mismatch and copied executable reproduction remain retained; the
correction verifies actual indexes 2, 3 and 4 on all voters and fills the
unchanged entry ceiling with one additional real command. Earlier dependency and
physical-reclamation qualifications and the unresolved 8dfe9ff3 slow-reader
timing limitation remain retained.

Four original CG-06 cases pass: whole-group dependencies, bounded S3 outage,
archive tails and physical reclaim/restart. The remaining original case and full
task gate require fenced unmanaged recovery into fresh group/cell incarnations
and a serving replacement quorum. Inventory every possible old voter, including
joins after the selected cut. Use the accepted fencing-authority API plus Docker
qualification, permanently prevent old-host restart, preserve selected-cut
results/receipts, reject old tokens, initialize new histories and require fresh
quorum before serving.

CG-08 effect/cache/result lifetimes precede CG-07 public SDK/fleet cutover.
Irreversible source sealing and activation, split/merge, placement, hibernation,
managed recovery, real load/crash qualification and final legacy removal follow.
Do not add a new cached-authority shortcut: live Seal/Install/Activate controls
still need their durable transition lifecycle and exact publication proofs.
Current outage evidence covers existing static groups, warm local routes and
fresh remote refusals. Host-native voters share one machine and RustFS one VM;
global physical disk bounds, sustained throughput, independent domains and
deleted-voter fresh-incarnation disaster serving remain unqualified. Preserve
all predecessor evidence, excluded MR-13/MR-14 progress basenames and the user's
untracked diagram. The full sixteen-task goal remains active and incomplete.

CG-01 through CG-05 are DONE at their declared native task boundaries. CG-05
closes at `e0550acd` with all five exact snapshot cases and eighteen passing
commands, backed by 205 Rust cases, 337 source hashes and five executables.
Its source-bound record is
`.cellar/cell-groups-evidence/CG-05-completion-admission/qualification/checkpoint.json`.
Independent hashes, full `check_evidence` and the closure audit in [progress](progress.md)
pass. CG-04's earlier 83 exact-case/238-regression gate remains retained at
`69e41e86`; no task requirement or acceptance oracle was removed.

The final CG-05 slice fixes wrong-size wake starvation and transient item charges
from byte-rejected budget attempts. It exposes advisory runtime lane usage and
the existing exact-ticket checkpoint publication boundary. Both image forms fill
all eight completion slots with actual fsynced work, retain the ninth checkpoint
through admission and a held real engine fence, then finish its exact successor.
Two concurrent writers share one checkpoint slot through a bounded 64-enrollment
trace, inspect both newer checkpoints before the writers finish, and verify every
cell and both selected closures on all three nodes. Every new native scenario runs
directly inside the exact resource-bound acceptance case.

Continue with CG-06 complete group S3 archival, verified checkpoint/tail coverage,
safe log reclamation and fenced unmanaged recovery. Follow with CG-08 effects/cache
lifetime, then CG-07 public SDK/fleet cutover. Idle-node orphan maintenance must be
invoked by managed startup with the complete durable-reference inventory. The
entry-count policy retains the idle tail; idle/time/byte checkpoint policy and
coordinated wake remain future work. Real RustFS/load, broader crash schedules,
independent domains, managed disaster recovery and final removal of the old host
remain required later gates. The full end-to-end goal is not complete.

The following checkpoints retain their historical source and partial boundaries.

The preceding checkpoint at `bad0387c` removes checkpoint scheduling's
dependence on free SQL apply slots. The bounded pending scan still visits other
groups when SQL is full, starts checkpoint work within its own capacity, then
defers SQL work without increasing its limit. Two physical image-barrier cases
hold node-zero apply in both image forms while another group's preceding complete
checkpoint publishes. Healthy voters apply its successor; node zero retains its
current root, suffix and SQL ownership until release. Both new cases also run
inside the exact resource-bound snapshot case.

All five exact snapshot cases, 152 execution cases and nineteen storage cases
pass, along with all sixteen commands including the prescribed gate. Its record
under `.cellar/cell-groups-evidence/CG-05-checkpoint-apply-scheduling/qualification/`
binds 335 source hashes and three executables. Both original and diagnostic
failures retain their source/output/executable hashes; independent verification
and `check_evidence` pass. No timeout, assertion or physical fence was weakened.
CG-05 remains IN_PROGRESS pending completion-lane saturation and sustained capture
fairness qualification. S3 archival, public cutover and deployment gates stay open.

The preceding checkpoint at `5cfa9fb6` adds production idle-node orphan
maintenance and authenticated retry on the same interrupted learner disk. All five
exact snapshot cases, 150 execution cases, nineteen Raft-storage cases and 38
relevant LTX cases pass. All nineteen commands pass, including the complete CG-05
prescribed gate and all-target Clippy for the affected crates. Its record under
`.cellar/cell-groups-evidence/CG-05-node-orphan-retry/` binds 335 source hashes,
six executables and frozen inputs; independent hashes and `check_evidence` pass.
CG-05 remains IN_PROGRESS pending broader lifecycle/pressure qualification.

`ReplicaLog::reclaim_cell_storage` requires joined runtime/SQL ownership and one
exact applier per physical engine group, plus every additional durable retained
root. It verifies current/checkpoint closures before bounded deletion, merges
references across shared image stores, preserves live pins and holds both engine
claims through cancelled work. Missing/duplicate/foreign/oversized/busy inventories
refuse. Managed orchestration must supply the complete inventory and call this
idle-node boundary; it is not a serving-node collector or Raft log truncation API.

Four new SIGKILL scenarios interrupt prefix/synced dependencies in both forms.
Original voter disks resume, establish fresh quorum and commit a newer cell;
the same learner disk collects unselected debris and receives a fresh TLS seed.
Ordinary routing refuses until the authenticated install receipt exists. The
learner catches a live suffix; another cold reopen verifies all four independent
cell sequences and current/checkpoint closures. Original voter disks remain intact.
Shared image tests preserve both groups and an independent reader, collect one
file per request and join cancellation. Continue capture fairness, remaining
controller crash/completion-budget and retained-root pressure qualification.

The preceding controller-publication checkpoint at `370dcf34` retains the actual
held publication-sync and cancelled-close cuts in both forms. The healthy two-voter
quorum commits another group's writes while the stalled node retains its lifecycle
slot, captured source, bytes and engine/SQL ownership. Release selects the preceding
checkpoint and joins shutdown. Its source-bound record remains under
`.cellar/cell-groups-evidence/CG-05-controller-checkpoint-shutdown-final/`.

The earlier exact-acceptance checkpoint at `f076731a` delivers
`native_cell_groups_snapshot` with all five required native oracles. Each passes
individually with `--exact --test-threads=1`, and all ten prescribed task commands
pass. Fifteen total commands include 144 execution regression cases and package
checks. The record under `.cellar/cell-groups-evidence/CG-05-snapshot-acceptance/`
binds 332 source hashes and two executables; both independent hashes and the
plan's full `check_evidence` validator pass. CG-05 remains IN_PROGRESS pending the
controller/lifecycle and orphan-retry audit; the new gate is not a release claim.

Shared root-level engine helpers now live in `cell_group_engine_fixture.rs`;
the existing execution-only restart method stays in the original target. Exact
cases compose the real fixtures and preserve owned-child names. Writes now commit
in the replacement and unrelated groups while a learner install fence is held;
cold restart explicitly checks empty and populated cell sequences/images. The
composite membership test constructs futures outside its poll frame after phase
probes reproduced a debug stack overflow. The standalone case passed and the
fixed complete composite passes; no stack limits, timeouts or assertions changed.

The pending-publication cancelled-shutdown and idle-node orphan/retry cuts
now pass above. Continue remaining controller lifecycle/saturation and capture
fairness qualification. Preserve fresh quorum, physical-owner retention and
complete selected-root checks. RustFS/load, independent-domain and public host
cutover qualification remain open.

The earlier interrupted-transfer checkpoint at `6e56f21f` passes all 144
shared-execution tests and nineteen native Raft-storage tests, with eight scoped commands.
Its record under `.cellar/cell-groups-evidence/CG-05-seed-transfer-cuts/` binds
330 source hashes and two executables. The seed crash matrix now includes
12 owned SIGKILL scenarios: four new cases hold partial or synced dependency bytes
in both image modes. Cold recovery preserves the empty stage and refuses startup
without a local install receipt. The production TLS source and receiver perform
these interrupted transfers; the parent checks reached cuts and retained extent
lengths before cold reopen.

Two new revocation tests replace the source process while a physical image write
is held. A refused network waiter does not refund checkpoint/transport admission;
physical release drains it without publishing any seed. Cold recovery again
refuses startup. These revocation cases use an independently authenticated captured
peer. Production runtime code is unchanged. No automatic orphan cleanup/retry,
all-wire-boundary, power-loss, independent-domain or RustFS/load claim is made.
That checkpoint preceded the exact acceptance target delivered above; its
controller/lifecycle and retry-availability limits remain explicit.

The earlier starting fixture mapping for the exact target is below. The newer
checkpoint above implements that target and records its exact five-case gate. Reuse the
real fixture owners and direct assertions, without launching another test binary
as an oracle or replacing any required case.

| Required case | Existing behavior to audit and reuse |
| --- | --- |
| `snapshot_contains_every_cell_at_cut` | `checkpoint_fixture::coherent` captures both forms while quorum writes advance. |
| `partial_snapshot_never_serves` | `refuse_checkpoint`, seed receiver faults and seed crash cuts reject partial/corrupt/foreign state. |
| `whole_group_learner_and_joint_change` | `seed_install`, `membership_lifecycle` and `membership_crash` cover learner promotion, replacement, quorum loss and explicit joint restart. |
| `snapshot_empty_cell_and_extent_restart` | `tcp_publication` transfers the complete populated/empty closure and reopens retained checkpoint plus current suffix in both forms. |
| `snapshot_memory_and_pin_bounds` | `transfer_pressure` and `local_shutdown` retain bounded physical work and old reader images through concurrent apply/shutdown. |

The shared imports, `Voter`, `Cluster` and image/apply helpers are now extracted
without semantic changes into `cell_group_engine_fixture.rs`. Both integration
targets include them at their root, preserving support-module paths and exact
ignored child names used by owned-process tests.

The earlier pressure checkpoint at `a2036e50` passes all 142 native
shared-execution tests and eight scoped commands. Its record under
`.cellar/cell-groups-evidence/CG-05-checkpoint-pressure/` binds
327 source hashes and one executable. Two new cases transfer 32 cells with
bounded chunks and scratch in both image forms. A held receiver does not prevent
two original voters from advancing other cell versions. Separate item/byte limits
and materialized scratch contention refuse without refunding live owners. Complete
received digests remain at the captured cut and do not publish before installation.

The old source tree becomes reclaimable after transfer release. A unique old cell
image stays readable through its independent physical pin, then is actually deleted
after that reader releases. Production runtime is unchanged. The pressure fixture
uses direct physical streaming in one process; it is not a measured RSS/TLS/load or
RustFS qualification. The complete execution run also retains the earlier seed and
explicit joint-consensus crash coverage. Next finish missing mid-stream and
controller-lifecycle faults and all five exact CG-05 acceptance cases.

The earlier joint-restart checkpoint at `5f30cc6b` passes 16 selected
seed/membership tests and nine scoped commands. Its record under
`.cellar/cell-groups-evidence/CG-05-joint-process-restart/` binds 326 source
hashes and one executable. Four owned SIGKILL scenarios cover replicated explicit
joint entry and exit in both image forms. Three retained replica disks reopen
with new process identities; complete roots, membership revisions and incoming/
outgoing voter and learner sets match before admission. Production TLS/controllers
regain quorum, commit a cell, finish the pending transition, commit another cell
and satisfy linearizable reads for all four cells at unchanged logical sequences.

Production runtime code is unchanged. Shared crash/catalog fixture helpers keep
the seed regressions passing. These are replicated-boundary cuts with all original
replicas in one killed child; every in-flight/automatic-transition crash boundary,
independent domains, power loss, RustFS/load and zero-quorum remain unqualified.
Next address large-group transfer/pin pressure and consolidate all five exact
CG-05 acceptance cases, retaining the remaining mid-stream and lifecycle faults.

The earlier seed-process checkpoint at `b997a48b` passes 11 selected seed tests
and eight scoped commands. The record under
`.cellar/cell-groups-evidence/CG-05-seed-process-crash/` binds 324 source hashes
and one executable. Two parent tests perform eight owned SIGKILL runs across both
image forms: durable stage, before engine sync, after sync and after publication.
Production TLS source/receiver transfer real quorum-authorized seeds. Cold reopen
checks the complete selected/retained root and local receipt; a stage refuses
startup and a recovered learner refuses valid writes without quorum.

The frozen synthetic catalog preserves pre-fault external claims only for the
fixture. It is not S3 durability or a recovery API. All source voters and the
learner share the killed child; independent voter failure domains, power loss,
mid-stream cuts, joint restart, RustFS/load and zero-quorum recovery remain open.
The newer joint-restart checkpoint above covers retained-disk explicit transition
restart/completion. Bounded pressure and the exact CG-05 gate remain open.

The earlier persistence checkpoint at `3ea90fb5` passes 9 selected seed tests
and eight scoped commands. Its record under
`.cellar/cell-groups-evidence/CG-05-seed-persistence/` binds 323 source hashes
and one executable. In both image forms, queued source-process revocation refuses
before the seed fence; revocation after entering the fence retains physical owners
and reconciles the complete seed. Sync errors before/after the underlying sync
close all engine admission and cold recovery verifies the complete root and local
receipt together. Recovered learners still refuse valid proposals without quorum.
Production receiver/storage code was unchanged. These are native one-process
fixtures, not process-kill, power-loss, managed fleet or RustFS qualification.

The newer seed-process checkpoint above covers the staged and engine-boundary
process-kill cases. Joint-transition recovery, mid-stream revocation/crash, signed
minority receipts, pressure and the full CG-05 gate remain open.

The earlier receiver-fault checkpoint at `3db498ea` passes 167 selected Rust
cases across shared execution/catalog/storage and eight gate commands. Its record
under `.cellar/cell-groups-evidence/CG-05-seed-receiver-faults/` binds 322 source
hashes and three executables. Two new cases cover ten malformed reply and eleven
chunk/end scenarios in both image forms, followed by successful same-engine install.
A newer published NodeView revokes an admitted pre-install grant and stale source
hints. Current and retained roots remain unchanged. Both seed and ordinary
checkpoint loops now observe physical verifier failure while network input is
pending; reproduced held-open offset failures no longer retain admission until
timeout. Unchanged legacy snapshot/storage suites were not rerun in this scoped gate.

The newer persistence checkpoint above adds queued/entered revocation and sync
errors. Transfer-time revocation, process-kill outcomes, joint-transition restart,
signed minority receipts, pressure and all five exact CG-05 cases remain open.

The earlier seed-fault/reconnect checkpoint at `de552f6d` passes 238 Rust
cases and eight commands. Its record under
`.cellar/cell-groups-evidence/CG-05-seed-fault-reconnect/` binds 321 source hashes
and five copied executables. Both image forms refuse eleven invalid seed requests,
five post-reply source faults and revoked/expired destination sessions without
minting startup permission. After retained cold recovery, fresh runtime/transport/
controller owners reconnect over TLS with a new process generation, regain quorum
and commit. Isolation cannot advance applied state or satisfy a linearizable read;
after stepdown new proposals refuse. This is one OS process with explicit routes
and clock advancement, not managed fleet or process-kill qualification.

The newer receiver checkpoint above adds reply/chunk faults and pre-install
process revocation. The remaining queued/entered persistence and full-task gaps
are listed above. Source capture fairness and controller pressure remain open.

The earlier learner-install checkpoint at `ab2a308a` passes 238 Rust cases,
eight gate commands and 37 validator tests. Its record under
`.cellar/cell-groups-evidence/CG-05-learner-install-final/` binds 320 source hashes and
five copied executables. Authenticated seed exchange, permanent claims, non-serving
staging, atomic local receipt, joined-member bootstrap and same-owner unknown-result
reconciliation are implemented. Both image forms replace a deleted voter disk,
catch up the post-capture suffix, promote/retire through joint consensus, transfer
leadership and commit new state. Cold recovery checks both retained and current
closures. Held-sync receipt refusal and materialized caller cancellation pass.
The tests caught and fixed noncanonical configuration equality after joint leave.

The newer checkpoint above extends this installation slice with source wire faults,
revoked/expired destination sessions, retained-peer reconnection and minority
commit/read refusal. Preserve the remaining acceptance requirements listed above.

The earlier seed-source checkpoint at `0c3769ec` passes 236 selected Rust
cases, eight gate commands and 37 validator tests. Its record under
`.cellar/cell-groups-evidence/CG-05-seed-source/` binds 312 source hashes and five
copied executables. `seed_authority` uses a fresh group ReadIndex, including for
empty groups, and binds a complete applied root to a committed joining learner.
Capture requires that exact root; the source then tolerates ordinary writes while
revoking on membership/leadership/shutdown/deadline changes. Read and checkpoint
budgets remain owned through physical work. Both image forms, receiver verification,
stale/invalid targets, bounded admission, held-sink revocation, final-chunk expiry,
isolated ready-leader refusal and independent group progress pass local tests.

That source-only checkpoint did not authorize destination startup. The newer
learner-install checkpoint above supplies authenticated exchange, permanent claims,
installation, catch-up/promotion and native deleted-disk replacement. Continuous-write
capture fairness and the full five-case CG-05/RustFS/load/crash gates remain open.

The receiver checkpoint at `cb164e02` passes 226 selected Rust cases,
9 gate commands and 37 validator tests. Its evidence binds 295 source hashes
and 6 copied executables under
`.cellar/cell-groups-evidence/CG-05-checkpoint-receiver/`. Three native cases cover
complete receive/install, both representations and empty cells, held engine sync,
transfer refusal/bounds, later real quorum writes and joined storage reopen.
A missing checkpoint-only page refuses recovery while the current tree remains
complete. A reproduced cached-destination corruption gap is fixed by independent
destination reread/sync. Preserve failed and interrupted diagnostic evidence.

The latest owner/runtime checkpoint at `096cfb13` passes 146 selected Rust
cases, 8 gate commands and 37 validator tests. Its record under
`.cellar/cell-groups-evidence/CG-05-snapshot-owner/` binds 296 source hashes
and 3 copied executables. Explicit `step_checkpoint` admits a verified
closure, binds the exact RawNode Ready to engine persistence, and advances applied
state and acknowledgement only after the matching completion. Matching retained
logs commit/replay without installing received roots. Both image forms, held
sync, invalid/overflow refusal, subsequent quorum writes and joined runtime close
are covered. The tests construct the envelope from a captured source; they do
not qualify Raft-generated outbound snapshots or snapshot RPC.

The latest local-publication checkpoint at `742b1e6d` passes 222 selected
Rust cases, 8 gate commands and 37 validator tests. Its record under
`.cellar/cell-groups-evidence/CG-05-local-checkpoint/` binds 298 source hashes
and 5 copied executables. The owner admits an exact captured current cut,
preserves every later log entry and applied/hard state through publication, and
emits `CheckpointPublished` after its persistence ticket completes. Outbound capture
pins the retained checkpoint named by Raft's exact snapshot, after current apply
has advanced. Tests prove actual RawNode-generated catch-up, suffix replay, cold
leader engine/root recovery and re-stream, plus held publication shutdown in both
image formats. Materialized source recovery uses its fixture filename resolver;
extent recovery and destination replay use production adapters.

The latest transport checkpoint at `ceb7ed31` passes 227 selected Rust cases,
8 gate commands and 37 validator tests. Its record under
`.cellar/cell-groups-evidence/CG-05-snapshot-transport/` binds 306 source hashes
and 5 copied executables. Five TLS cases qualify both physical image forms,
real Raft-generated catch-up and retry after refusal, suffix/cold recovery,
dropped delivery ownership, negative authenticated framing, revocation/replacement
and unrelated-group progress during an admitted receive. Controller registrations
retain exact appliers/routes. Reserved coalesced snapshot feedback survives
ordinary request pressure; transport ownership lasts through feedback admission
or shutdown. The wire acknowledgement remains admission only. See
[progress](progress.md) for exact limits and retained intermediate diagnostics.

The latest membership checkpoint at `1814b278` passes 233 selected Rust
cases, 8 gate commands and 37 validator tests. Its record under
`.cellar/cell-groups-evidence/CG-05-group-membership/` binds 310 source hashes
and 5 copied executables. Route/revision-bound configuration entries atomically
sync membership/configuration and the unchanged complete cell root before live
Raft changes. Learner bindings, promotion checks, explicit/automatic joint changes,
leader handoff, demotion fencing and retryable discovery lag are implemented.
Two real-TCP controller cases cover both image forms; a third holds configuration
sync through continued operation and cancelled/joined shutdown. Automatic joint
leave now replicates immediately without another write or tick.

That earlier membership fixture intentionally did not start learner 4. The newer
learner-install fixture above covers that integration. Metadata reopen still cannot
replace complete physical recovery or serving permission. Birth-member bootstrap
retains its original contract; joined bootstrap requires the new local seed receipt. Preserve all five CG-05 cases, outstanding crash/pressure cuts and
shared RustFS/load qualification. See [progress](progress.md) for exact evidence
and the retained intermediate failures.

The latest controller checkpoint at `c27dfb41` passes 230 selected Rust
cases, 8 gate commands and 37 validator tests. Its record under
`.cellar/cell-groups-evidence/CG-05-controller-checkpoints/` binds 308 source
hashes and 5 copied executables. The controller holds a successor apply ticket,
captures its preceding durable root on a blocking owner, and publishes through
reserved completion capacity. Exact ticket/root validation prevents capture from
racing current apply. The matching persistence event releases successor work;
the runtime admission reply alone cannot. One slot spans this lifecycle. The
transport's shared checkpoint pool and initial endpoint registrations are reused.
Busy admission backs off until a later apply boundary, allowing writes to continue.

The three new cases prove repeated compaction across two groups in both image
forms and progress/recovery while the checkpoint pool is saturated. The policy
retains the final idle tail. Continuous-saturation fairness, exhausted apply and
completion budgets, held sync/cancelled close, checkpoint failure/quarantine capacity
and retained-root pressure remain qualification gaps. The newer learner-install
checkpoint above covers native fresh-disk replacement; receiver crash/sync-error
cuts remain required. All five declared CG-05 acceptance cases remain required. See
[progress](progress.md) for limits and intermediate failures.

The source checkpoint at `b15da415` passes 138 Rust cases, eight gate commands
and 37 validator tests. Transfer
`.cellar/cell-groups-evidence/CG-05-checkpoint-source/` with its predecessors;
its record binds 290 source hashes and three copied executables. The four new
cases cover concurrent real quorum writes while streaming a held cut, both image
representations, empty enrollment, obsolete-page retention/release, bounds,
cancelled physical ownership, stale/foreign/unpublished roots, corruption and
closed engines. Those are the preceding embedded source tests; the receiver slice above extends
storage coverage. At that source checkpoint, snapshot RPC, membership recovery
and new process/RustFS/load qualification were still open.

The following records describe the preceding incremental checkpoints.

The preceding reviewed source baseline is `69e41e86`, adding bounded explicit local
provisioning from already selected initial-member assignments. The controller owns
birth/bootstrap, blocking root recovery and attachment. Exact directory/group
requests coalesce; waiter admission is independent from commands. Failed recovered
owners remain charged and retry without reopening pinned page stores. Joined close
waits for physical work. Registration refusals preserve healthy groups, while
shared engine uncertainty remains node-wide. Five new native cases cover both
image modes, actual application receipts, ownership/capacity refusals, cancelled
physical close and all-voter joined engine/page-store recovery. A missing selected
page refuses without reset; restored bytes plus fresh quorum recover the receipt.
The record `.cellar/cell-groups-evidence/CG-04-local-provisioning-final/checkpoint.json`
binds 238 Rust cases, twelve commands, 288 source inputs and 4 executables.
Transfer this ignored evidence with its predecessors. This incremental checkpoint
preceded the complete CG-04 gate above. Automatic production dispatch/voter
startup and managed fleet authorization remain in CG-07. Membership recovery,
public cutover, shared RustFS, independent-process/power-loss and load remain
unqualified under their later task gates.

The preceding reviewed source baseline is `41121a7d`, adding retained group quarantine.
Group-local failure revokes admission and runtime execution while retaining group
capacity, apply tickets and ambiguous producers. Captured leader authority refuses;
late persistence cannot restore it. Shared engine failures and lost shared SQL
worker replies remain node-wide. The original group cause and quarantine count
are observable; recovery requires joined restart. Two native cases cover both
image modes with actual manifest/engine sync faults. The healthy group completes
controller enrollment/command/exact retry and a linearizable SQL read while the
failed producer remains retained. Capacity refusal and joined cleanup are checked.
The record `.cellar/cell-groups-evidence/CG-04-group-quarantine-final/checkpoint.json`
binds 233 Rust cases, twelve commands, 283 source inputs and 4 executables.
Transfer this ignored directory and its predecessors. CG-04 remains IN_PROGRESS.
Next wire bounded request-driven provisioning into registration, then complete
configuration lifecycle and public host/SDK integration under the plan dependencies.
Shared RustFS disaster recovery and load remain unqualified.
The preceding reviewed source baseline is `4326421a`, adding bounded dynamic group
registration and empty-controller startup. Exact engine/root/applier page ownership
and exclusive transport registration precede existing bootstrap revalidation.
The applier is registered before attachment can emit events; active membership
still requires a successful attachment and serving requires current-term quorum.
Pending groups share capacity with active groups, and queued/unconsumed work uses
the existing item/byte budget. Lost waiters cannot abandon attachment; shutdown
joins it before closing physical services. Failed slots release before response.
Four native cases cover both image modes, live TLS progress during a catalog
stall, ownership/capacity refusals, failed registration retry, cancelled close,
and all-voter joined engine/page-store restart into empty controllers with exact
receipt replay. Image-store handles remain live in one process.
The record `.cellar/cell-groups-evidence/CG-04-dynamic-registration/checkpoint.json`
binds 231 Rust cases, twelve commands, 281 source inputs and 4 executables.
Transfer this ignored evidence directory with previous checkpoints. CG-04 remains
IN_PROGRESS. Next isolate group-local failures without closing healthy groups
(shared engine sync failures still quarantine the engine), then wire
request-driven provisioning/lazy birth into registration. Configuration lifecycle,
public SDK cutover and shared RustFS/load remain unfinished.
The preceding reviewed source baseline is `fbc15053`, adding standalone local and
remote receipt inspection with distinct authenticated purpose and explicit command
permission. Registered contract/digest/identity validation precedes immutable SQL
on a fresh catalog-bound quorum image. Exact retained results and ambiguous
absence carry signed cell observations; lookup never invokes callbacks or retires
another producer. Corrupt schema, expiry and conflict refuse. SQL admission stays
bounded; cancelled queued reads retain physical ownership through completion.
Controller read service references are weak, so closed handles cannot retain the
SQL engine claim. Three native cases cover both image modes; remote cases use
four TLS endpoints in one OS process. Three wire cases and one added SQLite case
cover identity, empty results, absence, capacity and schema loss.
The record at `.cellar/cell-groups-evidence/CG-04-receipt-rpc/checkpoint.json`
binds 227 Rust cases, twelve commands, 279 source inputs and 4 executables.
Transfer the ignored evidence directory with previous checkpoints. CG-04 remains
IN_PROGRESS. Next implement bounded dynamic controller registration/lazy birth,
then isolate per-group failures. Public SDK/discovery and configuration lifecycle
remain open; shared-group RustFS recovery and load remain unqualified.
The preceding reviewed source baseline is `0fe665d0`, adding remote enrollment over
the same bounded write exchange and exact controller registration as commands.
Query, Command and Enrollment have distinct authenticated mandatory purposes.
Explicit namespace/process write grants gate initialization; discovery/read grants
and voter membership do not. Captured creation identity, inputs, preview and
original routing budget survive transport. Receiver fresh catalog/leader checks
precede controller ownership, which survives disconnect, revocation and expiry.
Exact committed creation records survive later mutations and duplicate retries.
Four both-image native cases plus three wire cases qualify these boundaries.
The record at `.cellar/cell-groups-evidence/CG-04-enrollment-rpc/checkpoint.json`
binds 216 Rust cases, eleven commands, 276 source inputs and 4 executables.
Transfer this directory with previous evidence. CG-04 remains IN_PROGRESS. Next
implement standalone safe receipt lookup: validate the registered contract and
request identity, inspect the committed cell image without invoking application
code, and keep absence ambiguous unless the existing reconciliation proof excludes
the original proposal. Public SDK/discovery, dynamic roster and per-group failure
isolation follow. Shared RustFS recovery and load remain unqualified.
The preceding reviewed source baseline is `5fd44437`, adding remote commands over
the bounded TLS application RPC lane. Mandatory authenticated command purpose and
independent namespace/process write grants prevent read/voter authority from
becoming write permission. The exact controller owns accepted work through
response loss or revocation, verifies fresh catalog binding and real leader
execution authority, and returns committed receipts with logical cell tokens.
Three both-image native cases cover nonmember ingress, grant/identity/follower
refusals, duplicates/conflicts, held-SQL disconnect/revocation and cleanup. Wire
and transport tests cover bounded independent grants and authenticated payloads.
The record is `.cellar/cell-groups-evidence/CG-04-command-rpc/checkpoint.json`:
209 Rust cases, eleven commands, 273 source inputs and 4 executables. Transfer
this directory with prior evidence. CG-04 remains IN_PROGRESS. Next implement
remote enrollment and standalone safe receipt lookup, then public-host discovery/
SDK binding, dynamic roster and per-group isolation. Destination caching still
requires replicated transfer seals; shared RustFS/load remains unqualified.
The preceding reviewed source baseline is `06652e36`, adding bounded range hints
shared across query, command and enrollment invocations. Entry/byte reservations,
LRU eviction and verified head invalidation bound retention; a superseded in-flight
lookup cannot refill the cache. Three catalog cases measure real metadata reads;
a native case runs both image modes during a catalog outage, retaining local
quorum authority and fresh remote admission. The record is
`.cellar/cell-groups-evidence/CG-04-dispatch-route-cache-final/checkpoint.json`: 202 Rust
cases, eleven commands, 265 source inputs and 4 executables. Transfer this
directory with prior evidence. CG-04 remains IN_PROGRESS. Next implement explicit
write-authorized command/enrollment RPC and safe receipt lookup, reusing existing
controller ownership. Destination cache removal depends on replicated transfer
seals/admission invalidation; stale hints must not grant serving authority.
Public-host discovery/SDK binding, dynamic roster, per-group failure isolation,
configuration lifecycle and shared RustFS/load qualification remain incomplete.
The preceding reviewed source baseline is `c25f0d97`, adding explicit nonmember
read discovery on the shared query lane. Discovery allocates no local replica or
voting identity; namespace/process grants remain independent. New TLS fixtures
cover both image modes, foreign/missing grants, original-budget leader retries,
held-SQL revocation, stale grant revisions, late replies under replaced discovery,
route/peer bounds and cleanup. The record is
`.cellar/cell-groups-evidence/CG-04-nonmember-queries/checkpoint.json`: 198 Rust cases,
eleven commands, 262 source inputs and 4 executables. Transfer this directory
with prior evidence. CG-04 remains IN_PROGRESS. Next address bounded destination
routing-cache integration, write-authorized mutation/enrollment RPC and safe
receipt lookup. Public-host automatic discovery and SDK binding, dynamic roster,
per-group failure isolation and RustFS/load qualification remain incomplete.
The preceding reviewed source baseline is `da79a696`, adding attached-peer shared
query RPC on the existing TLS lane. Physical group and logical cell identity,
route epoch/birth, actual read authority and signed cell observations remain bound.
Host-owned weak gateway registration checks engine/domain owners; replies retain
admission and cancelled/expired reads retain physical SQL until joined shutdown.
Shared and old-host queries use one read-only grant/revocation guard. The record is
`.cellar/cell-groups-evidence/CG-04-remote-queries-final/checkpoint.json`: 195 Rust cases,
eleven commands, 260 source inputs and 4 executables. Three native cases run
both image modes; three new wire cases and existing transport/host regressions
also pass. Transfer this directory with previous evidence. CG-04 remains
IN_PROGRESS. Nonmember shared discovery, bounded destination route caching and
write-authorized command/enrollment RPC are next integration gaps; the gateway
currently resolves the catalog per RPC. Public SDK cutover, dynamic roster,
per-group failure isolation, configuration/cache lifecycle and RustFS/load remain
unqualified.
The preceding reviewed source baseline is `f77d0d93`, adding registered,
catalog-routed local enrollment to the shared controller. Initializer digests bind
voting schema; old-host validation refuses this unsupported registration. Creation
identity and captured inputs remain owned independently from response lifetime.
Commands and enrollments share admission, response deadlines and physical shutdown.
Exact enrollment records survive subsequent mutations; conflicts refuse without
reinitialization. The partial record is
`.cellar/cell-groups-evidence/CG-04-enrollment-controller-qualified/checkpoint.json`: 90
selected Rust cases, ten commands, 254 source inputs and four executables.
Eight new native cases cover registration and lifecycle/fault boundaries, with
seven running both image modes. Transfer this directory with prior evidence.
CG-04 remains IN_PROGRESS; public SDK/remote RPC integration, lazy birth/dynamic
roster, per-group failure isolation and configuration/cache lifecycle are pending.
The public host has not cut over; shared-group RustFS/load remains unqualified.
The preceding reviewed source baseline is `8c615ac9`, adding bounded command
ownership to the shared node controller. Response disconnect/deadline cannot drop
entered SQL or ambiguous submission ownership. Only never-attempted preparations
can be sealed; exact receipts or newer applied-term proof resolve submitted work.
Received stage errors release completed ownership, while lost replies require
resolution or joined shutdown. The partial record is
`.cellar/cell-groups-evidence/CG-04-command-owner/checkpoint.json`: 83 selected Rust
cases, nine commands, 248 source inputs and three executables. Seven new
native cases each cover both image modes; three unit cases cover submission seals.
Transfer this directory with earlier evidence. CG-04 remains IN_PROGRESS; routed
enrollment, remote dispatch, SDK integration, dynamic roster and per-group failure
isolation remain gaps. The public host has not cut over; RustFS/load is unqualified.
The preceding reviewed source baseline is `ee684c33`, adding a fixed-roster node
controller that drives existing shared TLS/apply owners without fixture pumping.
Its partial record is `.cellar/cell-groups-evidence/CG-04-event-controller-qualified/checkpoint.json`:
58 shared-execution cases, eight commands, 244 source inputs and
one executable. The preceding `61aa7752` gate passed 289 Rust regressions before
Clippy found a duplicated test fixture import; only that test import changed, and
the affected execution suite was rerun. Transfer both gates with prior evidence.
Six new cases
cover two groups on one SQL worker, both image modes, exact ownership, real
manifest sync failure, cancelled close and final-handle cleanup. Commands still
require caller-retained invocations; post-response resolution is not implemented.
Dynamic roster and per-group failure isolation remain gaps. CG-04 stays IN_PROGRESS.
The preceding reviewed source baseline is `eb99a242`, connecting physical groups
to the existing production TLS transport without constructing the legacy runtime.
Its partial record is `.cellar/cell-groups-evidence/CG-04-physical-transport/checkpoint.json`:
192 native cases, 91 library cases, nine commands, 241 source inputs and
eight selected executables. Transfer that directory with prior evidence. The
three new native cases qualify shared peer pools and routed command settlement
over TLS in both image modes. They still use fixture-driven runtime events, not
a production controller after ingress cancellation. Complete-group snapshots
explicitly refuse. CG-04 remains IN_PROGRESS.
The preceding reviewed source baseline is `1f014f42`, adding retained routed
command phases over the existing catalog, consensus and SQL owners. Its partial
record is `.cellar/cell-groups-evidence/CG-04-routed-commands-qualified/checkpoint.json`:
105 native cases, eight commands, 229 source inputs and four selected executables.
Transfer that directory and the retained failed `CG-04-routed-commands` and
`CG-04-routed-commands-final` gates with prior evidence. Cancellation tests retain the invocation; production controller
ownership after ingress cancellation remains unqualified. The command phases
preserve captured inputs across proven-non-commit retry and never equate proposal
acceptance with durability. S3 minima refuse pending real shared archive proof.
CG-04 remains IN_PROGRESS; follow the next execution priorities below.
The preceding source baseline is `8723db2d`, adding catalog-bound query
invocations over the existing runtime/SQL owners. Its partial record is
`.cellar/cell-groups-evidence/CG-04-routed-queries/checkpoint.json`: 103 native
cases across four affected suites, eight successful commands, 227 source inputs
and four selected executables. Transfer the complete directory with prior evidence.
This qualifies local routed queries, including authenticated cell tokens,
unchanged deadlines/attempt budgets and cancellation ownership. It does not
qualify live movement, command/enrollment routing, remote transports or the public
SDK/controller cutover. CG-04 remains IN_PROGRESS.
The preceding source baseline is `7a79511d`, adding registered queries with exact
cell observations on the existing workers. Its partial checkpoint is
`.cellar/cell-groups-evidence/CG-04-registered-queries/checkpoint.json`: 319 selected
Rust cases, seventeen successful commands, 225 source inputs and sixteen selected
executables. Transfer its entire directory with prior evidence. That checkpoint
preceded the local catalog-routed query integration; CG-04 remains IN_PROGRESS. The
explicit temporary `QueryVersion::GroupCut` and `invoke_group_query` must be
removed with the old host by CG-16.
The preceding baseline is `b28078af`, adding registered commands on shared
SQL workers and logical command/effect identities. Its partial checkpoint is
`.cellar/cell-groups-evidence/CG-04-registered/checkpoint.json`: 295 selected Rust
cases, seventeen successful commands, 221 source inputs and fifteen selected
executables. Transfer its entire directory with prior evidence. It does not
complete CG-04, qualify shared effect scheduling or implement the public cutover.
The preceding `1ec2eeaa`
checkpoint qualifies selected-image recovery and physical apply fault coverage.
Its retained record is `.cellar/cell-groups-evidence/CG-04-apply-recovery/checkpoint.json`:
260 selected Rust cases, fifteen commands, 205 source inputs and twelve executables.
Transfer that entire directory with prior evidence. It qualifies joined cold
restart, not whole-process kill or power loss. The preceding `c9100ec7` checkpoint
qualifies committed preparation on shared workers (`2085cc96`). The preceding `ed84df5d` checkpoint retains exact
cell-version witnesses in authenticated manifests and query/receipt observations. The preceding read
checkpoint at `3da4481e` decouples pin capacity from transport limits and repairs
the fixture macro. The initial read implementation is `88c4717d`. Earlier checkpoints cover prepared submission sealing
and exact rejection cleanup (`0cf89c40`) and bounded proposal acceptance and
enrollment capacity (`446dd905`). Earlier checkpoints cover shared-worker initialization
and term fencing (`6e09bbc7`, formatted at `82ae6877`), receipt lookup (`91c3ecfc`),
applied-barrier reconciliation (`8a0cf640`), the fixed SQL pool (`51dff0e5`),
the SQL producer (`f807b2f7`) and shared-node runtime (`aec4029e`).
See the latest checkpoint in [progress](progress.md) for qualification and limits.
The branch integrates `origin/main` at `8a93ffd7` (documentation consolidation,
PR 161). The design package now lives in `docs/design/multi-raft/cell-groups/`;
use the commands below. Historical evidence keeps its original tested source,
paths and hashes. Recheck origin before publishing later changes.

The [TiKV investigation](../density-decision.md) pins the supplied checkout at
`b3995dab28308f09cbb7c125bf32f789dbc203fe`. Follow its Region ownership and shared
worker model, adapting storage to independent SQLite/LTX cells. Do not copy KV
transactions, split a cell's SQLite history, or assume TiKV sizing thresholds.

Read [design](design.md), [protocols](protocols.md),
[implementation order](implementation-plan.md) and
[qualification](qualification.md). `tasks.json` is the source for task ownership,
dependencies, steps, exact tests and acceptance oracles. `profiles.json` freezes
candidate workload and performance gates; those numbers are targets, not results.

## Current implementation checkpoint

The CG-04 node runtime is committed in
`crates/cellar/durability/raft/cell_groups/runtime/`. It multiplexes physical owners,
batches engine persistence across groups, retains event admission through apply,
and joins submitted physical work on close. Native cases use independent SQLite
images and actual node workers; see [progress](progress.md) for qualification.
The prior uncommitted runtime draft has been incorporated into this source.

The per-cell SQL producer is now committed at `f3d48bdc`. It adds
`cell_groups/execution_authority.rs`, `execution/cell.rs`, shared receipt
transaction helpers in `execution/command.rs`, and `tests/support/cell_group_sql.rs`,
with changes to physical image capture, owner/runtime authority and native tests.
It separates a selected cell image/version from group progress and requires exact
receipt settlement in both image modes. The partial gate passes at `f807b2f7`:
133 native tests and eight verification commands. It does not complete CG-04.

The fixed SQL pool now accepts cell-history jobs on the existing blocking workers.
Admission, pending proposals and retained outputs survive waiter cancellation;
node/group quotas and an exclusive engine lease bound their ownership. Extent
workspaces are created and closed on those workers. The partial gate passes at
`51dff0e5`: 184 selected Rust tests and ten verification commands. It does not
complete CG-04 or qualify the production dispatcher.

Per-cell reconciliation now runs on the pool's reserved progress path. A verified
current-term applied cell pin can be inspected on a follower. Matching original
receipts resolve from later images; absence requires a strictly newer applied
term before closing the old producer. Foreign engines, wrong proposals, stale
cell pins and an unapplied new-term barrier refuse without releasing ownership.
Missing producers report uncertainty. Production retry dispatch and real
snapshot/compaction integration remain required.

Receipt lookup now uses `receipts::lookup_identity`, preserving identity, floor,
sequence and allocation checks independently from new-client admission. Command
admission retains both ceilings. Native fixtures now cover saturated identity
tables, replicated expiry floors and conflicting identities in both image modes,
including callback suppression and later successful command admission.

Initialization now runs through `CellGroupSqlPool::initialize` and
`CellPrivateEnrollment`, using `CellEnrollmentAuthority` from the real leader.
Logical name admission covers both commands and initialization, including competing
incarnations. `CellEnrollmentState` reads verified current-term applied creation
state on leaders or followers; `resolve_enrollment` preserves the original record,
requires a newer applied term for absent/conflicting old producers, and never
reexecutes callbacks. Prepared outputs carry their term; the guarded submission
path checks it on the actual owner before append, including after that node
regains leadership. Cached acceptance grants no new authority.
The four native cases exercise materialized/extents, concurrent creation, other
cell progress, three cells in one group, retries after mutation, cancelled close,
and absent/conflicting/committed enrollment recovery. All 191 selected Rust cases
and all-target Clippy pass at `6e09bbc7`. The retained partial checkpoint is
`.cellar/cell-groups-evidence/CG-04-initialization/checkpoint.json`; it includes the
initial formatting failure. Formatting-only successor verification is recorded in
`.cellar/cell-groups-evidence/CG-04-initialization-format/gate-commands.json`: all
six checks pass, including formatting, layout, dependencies, docs, preflight and
37 validator tests. These records do not mark CG-04 DONE.

The current admission change counts applied cells and accepted pending creations
against `max_cells_per_group` before append. Pending acceptance is keyed by logical
cell name, binds proposal identity to exact bytes, and returns the original
position on a retry. Conflicting bytes refuse; another proposal for the same
pending name waits. Independent cells remain eligible. Once applied, stale bases
and existing enrollments refuse another append and require receipt/creation
resolution. Acceptance metadata has a separate shared node budget so saturation
cannot prevent Ready or completion work. All 195 selected Rust cases and ten
verification commands pass at `446dd905`; the source-bound checkpoint is
`.cellar/cell-groups-evidence/CG-04-proposal-admission/checkpoint.json`, with 187
source inputs and eight copied executables. See [progress](progress.md) for the
retained intermediate failures and qualification limits. This does not complete
CG-04.

Prepared SQL submission now shares an irreversible decision across clones. Only
an actual owner's definitive pre-append capacity refusal seals the preparation;
a generic queue error leaves its outcome unresolved. The exact seal can be
recovered locally after a lost response, and the worker accepts it only for that
same preparation and engine. It closes the private producer before releasing
name admission. A fresh preparation with the same proposal ID cannot be closed by
the old proof. Accepted preparations retain their original position/digest even
after apply; this remains provisional acceptance, never commitment. Prepared
submission also closes byte-only proposal entry points on that owner.

Next connect catalog routing for SDK creation/commands and the production host
controller to the registered workers. Local catalog-routed query invocations now
consume exact cell-version observations. Use `CellSqlPrepared::submit` and its typed result;
never release a producer from generic overload or same-term absence. Preserve
the original request fingerprint, deadline and attempt budget across redirects. Do not synthesize a legacy `GroupScope` to
satisfy callback/effect identities. The arbitrary-callback `stage` API remains a verification boundary; use
`stage_registered` for compiled commands. Public SDK routing is still pending. Real compaction/production retries
and preview/cache lifecycle remain required. These cases do not complete CG-04.

The remaining coupling is concrete: `execution::CommandAuthority` binds the
old `GroupLog`/`GroupStatus`; `execution::images::Published` exposes `GroupScope`;
and the old `host_sql::Cell` still keys its execution state by that scope. The
new pool path already keys by cell history and exact image pins; replace the
production dispatcher with that path while keeping group authority separate.
Reuse the existing receipt transaction and callback machinery; do not manufacture
a synthetic cell-scoped group to satisfy the old interfaces.
A later mutation of another cell must not settle the first cell's pending output.

The registered command boundary now carries `CellHistory` through
`CommandContext`, inbox authentication, effect targets and system-client identity.
`CellGroupSqlPool::stage_registered` validates the operation, full class schema,
normalized input digest and authenticated identity before receipt lookup, then
uses the existing shared worker and exact proposal settlement path. Signed effect
wire and the class manifest use distinct marker-1 domains; there is no old-wire
reader. The temporary single-cell host projects its actual logical binding.
The shared command path derives identity directly from cell execution authority.

Registered query contexts still expose `CommittedVersion`/`GroupScope`. Replace
that boundary with the selected logical cell version and witness before the public
cutover; never infer a mutation sequence from group progress. The catalog/SDK
adapter must select the authorized class and preserve invocation deadline,
fingerprint and retry budget. Full shared effect scheduling remains CG-08 work
before CG-07. Reuse the existing SQL workers and joined shutdown.
A cancelled caller cannot release physical callback ownership or allow a second
producer for that cell.

Shared read selection and SQL execution now exist. Use
`CellGroupRuntime::read_authority` with the original absolute domain deadline,
then consume its pin through `CellGroupSqlPool::query`. Strong reads correlate
fresh quorum to that invocation and wait for contiguous apply; Stale/AtLeast
select logical cell versions. The immutable pin, node/group reservations and
worker-owned query survive publication and cancellation. A returned query result
borrows retained bytes and exposes its logical `CellVersion`.

Registered query integration must still replace
`application/consensus/class.rs::QueryContext`'s `CommittedVersion`/`GroupScope`
identity with the logical cell version. Preserve operation/schema validation,
read-only callback restrictions, version-token authentication and installed
transfer lineage. `CellExecutionAuthority` and `CellReconciliationAuthority`
still grant no strong-read authority; use the new request-owned read path.
Do not synthesize a cell-scoped legacy group or treat the group barrier index
as the target cell's mutation position. SDK token issuance should consume `CellSqlQueryResult::observation()` or
`CellCommittedReceipt::observation()`. These retain the selected version's actual
cell decision witness. Real compaction integration must preserve it; never use
the latest group progress or the retried command's proposal as a substitute.


## First executor session

### Design delivery check, 2026-10-30

The requested deliverable is the executable design and implementation plan.
The existing runtime checkpoints remain implementation evidence at their stated
boundaries; this delivery does not complete CG-04 or authorize a release claim.
Fetching origin confirmed that the branch contains `origin/main` at `8a93ffd7`.
The supplied TiKV checkout still matches the investigation pin above.

Package validation passes: 16 tasks, 95 required cases, 14 invariants and nine
profiles. Repository documentation validation also passes. In the current working
tree, preflight deliberately refuses source drift in
`crates/cellar/durability/raft/host_sql/mod.rs`; consequently 36 of the 37 plan
validator tests pass and the actual-source preflight test errors. Do not refresh
the baseline merely to silence this refusal.

At that design-delivery check, `cell_groups/apply/` and
`host_sql/cell_groups/apply.rs` were uncommitted drafts. Subsequent execution
completed that adapter at `2085cc96` and repaired the regression fixture at
`c9100ec7`; see the current checkpoint in [progress](progress.md). The untracked
`diagram/` directory remains separate existing work and is excluded from this
implementation checkpoint.

### Resume implementation

Inspect `git status` and the existing diff before editing. The physical owner in
`crates/cellar/durability/raft/cell_groups/owner.rs` and its native execution
fixture now use real three-voter Raft with complete group manifests and separate
SQLite images. The initial fixture compilation failures have been repaired.
The owner now runs on the shared node scheduler; public SDK and per-cell SQL
integration remain incomplete. Preserve its persistence, completion and physical
lease boundaries during integration;
do not mistake the low-level owner cases for the full CG-04 gate.

The SQL checkpoint includes `native_raft_execution` and `native_raft_rooted`
as well as the shared-group execution suite. Both cell receipt cases include
the final callback/owner-close extension. Preserve authority revocation, exact
committed entry matching and duplicate callback suppression during integration.
The pool now provides applied-barrier receipt reconciliation; production retry
dispatch, real compaction integration and preview/cache retention still need the
owning host. Reuse the old executor's current-term
applied-barrier rule when replacing it: a submitted producer cannot be discarded
from a sampled leader status, timeout or missing response. Resolve the original
command against the authoritative cell receipt before admitting another producer. These regressions supplement, and do not replace, the full task
gate printed by `show CG-04`. Registered SDK dispatch remains absent; registered query callbacks now consume
the existing read-authority and immutable-query paths.

The selected version's complete commit witness now persists in the authenticated
cell leaf and flows through query and receipt observations. The source-bound gate
at `ed84df5d` qualifies exact entry matching, unchanged-cell and older-pin
provenance, restart/image-collection recovery and token round-trips in both image
modes. Actual log-compaction and group-snapshot integration remain unqualified.

Local query invocations now connect catalog sessions to registered query workers.
Next connect command/enrollment routing and the public host without synthesizing
legacy group identities. Preserve original invocation deadlines,
contracts and retry identities. Query callbacks must receive logical cell versions;
returned tokens must use the selected observation. `CellGroupApplier` now consumes the startup manifest-page owner, and
`CellGroupSqlPool::prepare_apply` prepares committed cell images and complete
manifests on the existing workers. Consume its retained output with
`CellGroupPreparedApply::complete`; that queues owner publication and is not a
commit acknowledgement. The new native fixture uses this adapter on all three
voters. Registered host dispatch must now consume these APIs instead of copying
fixture image preparation. Keep physical apply position separate from provenance
in later group transfers.

Run from the repository root with Python 3.11+ and Rust 1.98.1:

```sh
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_TARGET_DIR="$HOME/Workspace/crabbuild-target/cellar-3617-cell-groups"
python3 docs/design/multi-raft/cell-groups/plan.py validate
python3 docs/design/multi-raft/cell-groups/plan.py preflight
python3 docs/design/multi-raft/cell-groups/plan.py show CG-05
python3 -m unittest discover -s docs/design/multi-raft/cell-groups -p 'test_*.py'
```

Choose a different private target directory for a different checkout. The plan
runner validates and prints commands; it does not execute Rust tests or provision
infrastructure. `ready` now returns CG-05 because CG-01 through CG-04 have passed
their scoped gates. Start CG-05 under its declared requirements. Global preflight
rejects any further unreviewed source drift; record
a reviewed successor source after reconciling each implementation change.

The four DONE records require their retained evidence directories listed in
[README](README.md). Transfer those artifacts with the source when validating on
another machine. Missing evidence must refuse; do not replace it with a pass flag
or reset completed tasks merely to bypass validation.

An earlier passing partial CG-04 record is
`.cellar/cell-groups-evidence/CG-04-apply-final/checkpoint.json` at `c9100ec7`:
254 selected Rust cases, fifteen successful commands, 202 source inputs and
12 copied executables. Transfer the entire directory and its failed predecessor
`CG-04-apply` with the prior evidence. It qualifies committed image preparation
on the existing SQL workers and retention through held publication, not direct
image-I/O cancellation/crash cuts or registered host serving. See the priorities
below before continuing CG-04.

The preceding durable-witness record is
`.cellar/cell-groups-evidence/CG-04-witness/checkpoint.json` at `ed84df5d`:
214 selected Rust cases, thirteen successful commands, 194 source inputs and nine
copied executables. Transfer the full directory with prior evidence. It qualifies
durable selected-version witnesses and read/receipt observations; registered SDK
serving, real compaction, CG-04 and the release gate remain incomplete.

The preceding coherent-read record is
`.cellar/cell-groups-evidence/CG-04-reads-final/checkpoint.json` at `3da4481e`:
204 selected Rust cases, twelve successful commands, 194 source inputs and eight
copied executables. Transfer the entire directory, including intermediate failures,
with the prior evidence. This qualifies low-level coherent reads and immutable
SQL in both image modes; it does not complete registered SDK query serving,
production compaction, CG-04 or the release gate.

The preceding submission record is
`.cellar/cell-groups-evidence/CG-04-submission/checkpoint.json` at `0cf89c40`:
197 selected Rust cases, ten successful commands, 189 source inputs and eight
copied executables. Transfer the entire directory, including intermediate failures,
with the prior evidence. Both image modes exercise rejection cleanup for creation
and mutation, exact proof matching, remembered acceptance and delayed retries.
This remains a partial CG-04 checkpoint; it does not qualify production dispatch,
coherent reads, RustFS or the hard cutover.

The earlier receipt-lookup partial CG-04 record is
`.cellar/cell-groups-evidence/CG-04-receipt-lookup/checkpoint.json` at `91c3ecfc`:
187 selected Rust cases, ten successful commands, 181 source inputs and eight
copied executables. Transfer its entire directory with the earlier checkpoints.
It qualifies saturated-capacity lookup, replicated expiry/conflict and existing
reconciliation paths in both image modes; it does not complete CG-04.

The prior reconciliation record is
`.cellar/cell-groups-evidence/CG-04-reconciliation/checkpoint.json` at `8a0cf640`:
181 selected Rust cases, nine successful commands, 179 source inputs and eight
copied executables. Transfer its entire directory along with the prior records.
It qualifies the new pool reconciliation boundary in both image modes, not actual
compaction, production retry dispatch or the full task gate. See [progress](progress.md)
for the historical tested boundary and subsequent lookup/refusal qualification.

The prior partial CG-04 evidence is retained at
`.cellar/cell-groups-evidence/CG-04-sql-pool/checkpoint.json`. Transfer that entire
directory, including copied binaries and intermediate/successful logs, with the
prior SQL-producer, runtime/owner and DONE-task evidence. The pool checkpoint
binds 178 source inputs, eight executables, 184 selected Rust cases and ten
verification commands. It cannot stand in for the complete CG-04
contract. Three RustFS-specific cases remain explicitly unrun at this checkpoint.

## Next execution priorities

Deliver CG tasks in dependency order and keep the status at its actual qualified
boundary. At the end of each turn, record the completed behavior, evidence and
limits, then identify the most critical remaining gap and the concrete next step.
Do not let plan maintenance replace implementation.

1. Implement CG-06 complete-group checkpoints plus contiguous committed tails.
   Replay cell-addressed LTX, enrollments, membership and administrative entries;
   validate every cell base chain and dependency before publishing coverage.
2. Keep Quorum progress separate from S3 settlement. Bound archive lag/unarchived
   bytes and tie actual local truncation/purge to covering checkpoints, configured
   archive policy and all live group/reader/transition pins. Verify unmanaged
   fresh-incarnation seeding through the existing fencing authority.
3. Follow CG-08 then CG-07 for effect/cache scheduling and production SDK/fleet
   cutover. Preserve catalog/current-term authorization, captured inputs, exact
   receipt reconciliation, cancellation ownership and group-local quarantine.
4. Complete CG-09 through CG-12 for irreversible transfer, split/merge, placement
   and authority-checked coordinated hibernation/wake. Retain independent cell
   histories and versions; never derive them from a physical group log position.
5. Build CG-14's real-infrastructure harness, then qualify managed/in-transition
   S3 recovery in CG-13 and the complete crash/load/domain-loss matrix in CG-15.
   CG-16 removes the old host, `TransportRuntime::Legacy`, cell-scoped transport,
   `QueryVersion::GroupCut` and `RaftClass::invoke_group_query`, and reruns all gates
   at one immutable source. These are required parts of the full hard cutover.

Start from `cell_groups/checkpoint/`, `cell_groups/reclaim.rs`, existing `archive/`
and `disaster.rs`, plus `cache.rs`/`storage.rs` for group log cuts and pins. Read
`plan.py show CG-06` before creating its planned archive module/native target.
Preserve fresh quorum, permanent fencing authority and complete physical recovery;
source metadata and uploaded objects alone cannot establish those proofs.

The opportunity is to reuse the existing shared consensus, SQL, read, apply and
provisioning paths. Avoid adding per-cell workers or another serving mode while
integrating the remaining protocols.

## Delivery sequence

| Milestone | Tasks | Required outcome |
| --- | --- | --- |
| Contracts and storage | CG-01–03, scoped gates already passed | Separate cell/group history, complete durable roots, bounded range routing and startup preparation |
| Shared runtime | CG-04–06 | Real multi-cell consensus and execution, complete-group snapshots, verified S3 archive and safe reclamation |
| Public cutover | CG-08 then CG-07 | Preserve effects and idle caches; route SDK and managed fleet through the shared runtime |
| Adaptive groups | CG-09–12 | Fenced transfers, split/merge, placement and coordinated hibernation/wake |
| Recovery and qualification | CG-14, CG-13, CG-15 | Reproducible load harness, fenced fresh-incarnation recovery, real RustFS and independent-domain tests |
| Final delivery | CG-16 | Remove the superseded one-cell architecture and pass all release gates at one revision |

Use the generated dependency order for exact scheduling. A hot cell may occupy
one group through the same runtime. Do not introduce a permanent old/new mode or
an old-format migration reader; preserve marker 1 with explicit domain separation
and refuse unsupported persisted layouts. Never delete existing user data as
part of the hard cutover.

CG-04's completed gate remains in its source-bound evidence. CG-05's complete
brief prints the five required acceptance cases, owning paths and exact commands.
The source, receiver and owner checkpoints above establish partial boundaries;
they cannot replace full snapshot, membership and lost-disk recovery qualification.

## Release boundary

Preserve local quorum as the Quorum acknowledgement boundary. S3 protection
requires a verified complete checkpoint and contiguous tail; uploaded log bytes
alone do not authorize reclaiming local recovery dependencies. A failed complete
group restore refuses admission. Disaster recovery requires the chosen fencing
authority API, Docker qualification, permanent old-host restart prevention and
fresh group/cell incarnations, including incomplete topology transitions.

Measure occupancies 1/8/32/64/128, both image modes, resource use and request
latency under the frozen profiles. Report wake latency by its actual phases and
include timeouts and refusals. No fixed cost saving or immediate hibernation
response is promised before measurement. Local Docker/RustFS results and
independent failure-domain evidence are separate gates.

Retain source, binary and output hashes, including failed runs. Update task status
only after its full gate passes. CG-16 reruns the complete capability matrix at
one release revision; `plan.py release` must continue to refuse until then.
Keep the requested MR-13/MR-14 progress JSON files excluded from the PR. Reuse the
active PR, report qualification limits and leave merging to a separate action.
