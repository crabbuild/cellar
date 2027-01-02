# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Validate each managed rejoin independently in a streamed discovery-scale log."""

import json
from pathlib import Path
import re
import sys

import discovery_scale as scale


def trial(output, partitions):
    cases = {1: scale.FALLBACK_LOOPBACK, 7: scale.PARTITION_FALLBACK}[partitions]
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

    def checkpoint(stage):
        take(f"rejoin {stage}: verified 4 quorum writes, 4 exact replays and "
             "4 linearizable reads on voter 4 across 2 RF3 groups")

    initial, rotated = take(r"converged: 1000 owners in (\d+) ms" + suffix, 2)
    take("all 1000 Foca listeners suspended before loss")
    take("verified two repaired RF3 groups, four cell receipts and terminal removal")
    checkpoint("Suspended")
    take("resumed 1 of 999 owners")
    checkpoint("Rejoining")
    take("resumed 901 of 999 owners")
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
    return dict(partitions=partitions, survivors=999, later_revision=int(advanced),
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
    for partitions, cases in ((1, scale.FALLBACK_LOOPBACK), (7, scale.PARTITION_FALLBACK)):
        matches = [output for args, _, output in commands if args.split()[-1:] == list(cases)]
        if len(matches) != 1:
            raise ValueError(f"Expected exactly one invocation of {cases[0]}")
        profiles.append(trial(matches[0], partitions))
    return profiles


if __name__ == "__main__":
    evidence = report(Path(sys.argv[1]).read_text())
    Path(sys.argv[2]).write_text(json.dumps(evidence, indent=2) + "\n")
