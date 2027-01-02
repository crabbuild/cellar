# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Validate one complete managed, mixed or RustFS rejoin at a time."""

import json
from pathlib import Path
import re
import sys

import discovery_scale as scale

RUSTFS_REJOIN = "raft::discovery::quorum_tests::rustfs_all_paths_thousand_rejoin"
RUSTFS_INTERRUPTED = "raft::discovery::quorum_tests::rustfs_all_paths_thousand_interrupted"


def interruption(take):
    def batch(stage):
        [pair] = take(rf"repair {stage}: verified 4 quorum writes across 2 groups, "
                      r"group ([01]) joint at revision ([1-9]\d*)")
        return tuple(map(int, pair))

    take("repair Witnessed: verified 4 quorum writes across 2 groups")
    first = batch("Joint")
    take("repair interrupted: 999 listeners suspended with joint reservation retained and controller stopped")
    [loss] = take(r"repair second loss: group ([01]) revision ([1-9]\d*) stopped ([123]) "
                  r"partitioned ([123]) leader ([1234]) blocked ([1-9]\d*) surviving replies ([1-9]\d*) "
                  r"no write receipt or ReadIndex")
    group, revision, stopped, partitioned, leader, blocked, replies = map(int, loss)
    if (group, revision) != first or len({stopped, partitioned, leader}) != 3:
        raise ValueError("Second loss did not leave only the incoming majority at the held joint revision")
    take("repair interrupted: verified 996 original service process echoes")
    restored = batch("Suspended")
    take("repair second loss: reconciled original command under both majorities")
    [slow] = take(r"repair SlowDown: ([1-9]\d*) ms, youngest trust ([1-9]\d*) ms, 3 stale refusals, "
                  r"996 original service echoes, 3 exact peers restored")
    elapsed, youngest = map(int, slow)
    if min(elapsed, youngest) < 5000:
        raise ValueError("Managed trust did not expire during S3 throttling")
    if restored != first or batch("Restarted") != first:
        raise ValueError("Joint membership changed across the controller restart")
    second = batch("Second")
    if second[0] == first[0]:
        raise ValueError("Missing joint writes for the other group")
    take("repair restarted: verified original operation, 1 isolation and 2 settled movements")
    return dict(joint_revisions={str(group): revision for group, revision in (first, second)},
                interrupted_group=first[0], suspended=999, process_echoes=996,
                slow_down=dict(elapsed_ms=elapsed, minimum_age_ms=youngest, stale_refusals=3,
                               process_echoes=996, restored_peers=3),
                second_loss=dict(stopped=stopped, partitioned=partitioned, leader=leader,
                                 blocked_frames=blocked, surviving_replies=replies,
                                 quorum_receipts=0, membership_proofs=0, reconciled_commands=1),
                quorum_writes=20, repair_replays=20, isolations=1, settled_movements=2)


def trial(output, partitions, *, mixed=False, rustfs=False, interrupted=False):
    if interrupted and not rustfs:
        raise ValueError("Interrupted recovery requires the full storage profile")
    cases = {1: scale.FALLBACK_LOOPBACK, 7: scale.PARTITION_FALLBACK}[partitions]
    if mixed or rustfs:
        if partitions != 7 or mixed == rustfs:
            raise ValueError("Expected one service profile across seven partitions")
        cases = (RUSTFS_REJOIN,) if rustfs else scale.NAMED_REJOIN
        if interrupted:
            cases = (RUSTFS_INTERRUPTED,)
    scale.verify(output, cases)
    suffix = "" if partitions == 1 else " across 7 partitions"
    cursor = 0

    def take(pattern, count=1):
        nonlocal cursor
        hits = list(re.finditer("^" + pattern + "$", output, re.M))
        if len(hits) != count or hits[0].start() < cursor:
            raise ValueError(f"Incomplete or unordered rejoin evidence for {partitions} partitions: {pattern}")
        cursor = hits[-1].end()
        return [match.groups() for match in hits]

    calls = {}

    def checkpoint(stage):
        if rustfs:
            take(f"rejoin {stage}: verified 996 original service process echoes")
            if stage == "Suspended":
                for group in range(2):
                    take(f"rejoin Suspended: verified 60 pre-loss receipts on voter 4 for group {group}")
                    if interrupted:
                        take(f"rejoin Suspended: verified 10 repair receipts on voter 4 for group {group}")
            calls[stage] = 996
        elif mixed:
            [pair] = take(rf"named {stage}: completed echoes advanced from (\d+) to (\d+)")
            before, after = map(int, pair)
            if before < max((v["after"] for v in calls.values()), default=0) or after < before + 2:
                raise ValueError(f"No complete named call inside {stage}")
            calls[stage] = dict(before=before, after=after)
        take(f"rejoin {stage}: verified 4 quorum writes, 4 exact replays and "
             "4 linearizable reads on voter 4 across 2 RF3 groups")

    convergence = r"converged: 1000 owners in (\d+) ms" + suffix
    if mixed or rustfs:
        boots = 996 if rustfs else 984
        take(f"verified {boots} service-only publications outside the managed roster")
        take(rf"registered {boots} live services, 0 prepublished, launch \d+ ms")
        boundaries = list(re.finditer("^" + convergence + "$", output, re.M))
        if len(boundaries) != (3 if rustfs else 2) or boundaries[0].start() < cursor:
            raise ValueError("Missing or misplaced service convergence barrier")
        cursor = boundaries[0].end()
        if rustfs:
            # The extra pre-load barrier precedes both heartbeat handoffs.
            pre_load = int(boundaries[0].group(1))
            take("verified automatic heartbeat takeover shards=32 epoch=2")
            take("verified automatic heartbeat takeover shards=32 epoch=3")
        else:
            take("verified service rejoin at generation 2")
            take("verified rejection of authenticated cross-partition announcement")
        if boundaries[1].start() < cursor:
            raise ValueError("Roster converged before the service challenge or handoffs")
        cursor = boundaries[-1].end()
        initial, rotated = (b.groups() for b in boundaries[-2:])
    else:
        initial, rotated = take(convergence, 2)
    if not interrupted:
        take("all 1000 Foca listeners suspended before loss")
    elif "Foca listeners suspended before loss" in output:
        raise ValueError("Interrupted trial suspended before voter loss")
    if rustfs:
        for name in ("idle", "hot", "uniform", "repair"):
            take("all-paths start " + name)
            if name != "repair":
                take(r'verified fleet S3 .*"window": *"' + name + '".*')
    if interrupted:
        incident = interruption(take)
    take("verified two repaired RF3 groups, four cell receipts and terminal removal")
    if rustfs:
        take(r'verified fleet S3 .*"window": *"repair".*')
        take("all-paths start rejoin")
    checkpoint("Suspended")
    take("resumed 1 of 999 owners")
    if rustfs:
        take("resumed 401 of 999 owners")
    checkpoint("Rejoining")
    if rustfs:
        take("resumed 501 of 999 owners")
    take("resumed 901 of 999 owners")
    if mixed or rustfs:
        take(f"verified {boots} unchanged service boots outside the managed roster after resume")
    [(advanced,)] = take(r"resumed all survivors, (\d+) publishers observed a later verified revision")
    [(payload,)] = take(r"verified rejoin convergence (.+)")
    view = json.loads(payload)
    fields = ("owners", "edges", "expected_edges", "p99_ms", "last_ms")
    if not isinstance(view, dict) or any(type(view.get(k)) is not int for k in fields):
        raise ValueError("Missing rejoin convergence counters")
    # Even a perfectly balanced partitioning requires this many directed observations.
    size, larger = divmod(999, partitions)
    minimum = 999 * (size - 1) + larger * (size + 1)
    if (view["owners"] != 999 or not 0 < view["p99_ms"] <= view["last_ms"]
            or not minimum <= view["edges"] == view["expected_edges"] <= 999 * 998
            or view["edges"] % 2 or (partitions > 1 and view["edges"] == 999 * 998)):
        raise ValueError("Incomplete rejoin coverage or inconsistent sample times")
    [(resumed,)] = take(r"converged: 999 owners in (\d+) ms" + suffix)
    checkpoint("Converged")
    if rustfs:
        take(r'verified fleet S3 .*"window": *"rejoin".*')
    [totals] = take(r"resume only: (\d+) outbound failures, missing peers: "
                    r"(\d+) admitted, (\d+) failed, (\d+) deferred")
    failures, admitted, missed, deferred = map(int, totals)
    [(reduced, late)] = take(r"resume cold: (\d+) reduced rounds, (\d+) late preferences")
    [(samples,)] = take(r"resume final: (\d+) connected samples scheduled")
    purposes = ("cold", "resumed", "ordinary", "supplemental", "missing", "protocol")
    rows = take(r"resume dials (\w+): (\d+) completed, (\d+) failed, (\d+) timed out", len(purposes))
    dials = {}
    for name, completed, failed, expired in rows:
        if name not in purposes or name in dials or not int(expired) <= int(failed) <= int(completed):
            raise ValueError(f"Inconsistent rejoin dial totals for {name}")
        dials[name] = dict(completed=int(completed), failed=int(failed), timed_out=int(expired))
    [split] = take(r"resume deferrals: (\d+) during growth, (\d+) during backoff")
    growth, backoff = map(int, split)
    if (sum(row["failed"] for row in dials.values()) != failures
            or dials["missing"]["failed"] != missed
            or dials["missing"]["completed"] > admitted or not missed
            or growth + backoff != deferred or not min(growth, backoff)
            or int(advanced) > 999 or int(late) > 999 or int(samples) > 3 * 999):
        raise ValueError("Rejoin totals do not reconcile")
    services = None
    if rustfs:
        [(minimum,)] = take(r"verified 996 current service heartbeats after repair, minimum sequence (\d+)")
        take(r"verified 996 withdrawals in \d+ ms, 0 services retained")
        if int(minimum) <= 1:
            raise ValueError("Missing post-rejoin service heartbeat renewal")
        services = dict(boots=996, process_echoes=sum(calls.values()), stages=calls,
                        pre_load_ms=pre_load, minimum_heartbeat_sequence=int(minimum), withdrawn=996)
    elif mixed:
        [(total,)] = take(r"verified (\d+) named application echoes across 984 service boots through RF3 repair")
        [(minimum,)] = take(r"verified 984 current service heartbeats after repair, minimum sequence (\d+)")
        take(r"verified 984 withdrawals in \d+ ms, 0 services retained")
        if int(total) < max(984, calls["Converged"]["after"]) or int(minimum) <= 1:
            raise ValueError("Incomplete named service coverage or heartbeat renewal")
        services = dict(boots=984, named_echoes=int(total), stages=calls,
                        minimum_heartbeat_sequence=int(minimum), withdrawn=984)
    return dict(**({"interruption": incident} if interrupted else {}),
                partitions=partitions, survivors=999, later_revision=int(advanced), services=services,
                from_final_resume_start=view,
                full_convergence_ms=dict(initial=int(initial[0]), rotated=int(rotated[0]),
                                         after_last_resume=int(resumed)),
                quorum_writes=12, exact_replays=12, linearizable_reads=12,
                missing_admitted=admitted, growth_deferrals=growth, backoff_deferrals=backoff,
                outbound_failures=failures, dials=dials,
                cold_rounds_reduced=int(reduced), late_preferences=int(late),
                final_samples_scheduled=int(samples))


def report(log):
    # stderr streams during the process. The runner prints the libtest
    # summary after exit. Never combine evidence across Cargo commands.
    commands = [section.partition("\n") for section in
                re.split(r"^cargo test --locked ", log, flags=re.M)[1:]]
    profiles = []
    for partitions, cases in ((1, scale.FALLBACK_LOOPBACK), (7, scale.PARTITION_FALLBACK),
                              (7, scale.NAMED_REJOIN)):
        matches = [output for args, _, output in commands if args.split()[-1:] == list(cases)]
        if len(matches) != 1:
            raise ValueError(f"Expected exactly one invocation of {cases[0]}")
        profiles.append(trial(matches[0], partitions, mixed=cases == scale.NAMED_REJOIN))
    return profiles


if __name__ == "__main__":
    evidence = report(Path(sys.argv[1]).read_text())
    Path(sys.argv[2]).write_text(json.dumps(evidence, indent=2) + "\n")
