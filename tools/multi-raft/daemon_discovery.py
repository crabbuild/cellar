# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Cross-check the discovery observations against the daemon repair journal."""

import re


def require(condition, message):
    if not condition:
        raise ValueError(message)


def node(member):
    # The fixture's NodeId uses [index + 3; 16] and its Raft member is index + 1.
    return f"{member + 2:02x}" * 16


def roster(event, members, suspended=False, revision=1):
    stage = event["phase"]
    pages = event["pages"]
    require([page["observer"] for page in pages] == list(map(node, members)),
            f"{stage} observers differ from the process inventory")
    local = {page["observer"]: page for page in pages}
    epochs = {}
    for observer, page in local.items():
        peers = set(local) - {observer}
        require(page["fresh"] is True and 0 <= page["trust_age_ms"] < 5000
                and page["observed_revision"] >= revision and page["generation"] > 0
                and page["next_cursor"] is None and page["revoked_peers"] == 0
                and page["partitions"] == 1 and page["remote_participants"] == 0
                and page["eligible_peers"] == len(page["members"]) == len(peers)
                and {peer["node"] for peer in page["members"]} == peers,
                f"{stage} incomplete or stale local trust roster")
        if suspended:
            require(page["mode"] == "targeted_only" and page["phase"] == "suspended"
                    and page["observed_peers"] == 0 and page["exchange_age_ms"] is None,
                    f"{stage} requires every Foca listener suspended")
        else:
            require(page["mode"] == page["phase"] == "active" and page["observed_peers"] == len(peers)
                    and page["exchange_age_ms"] is not None,
                    f"{stage} missing authenticated Foca exchanges")
        for peer in page["members"]:
            name = peer["node"]
            require(peer["observed"] is (not suspended)
                    and peer["service_only"] is False and peer["revoked"] is False
                    and peer["generation"] == local[name]["generation"]
                    and peer["epoch"] == epochs.setdefault(name, peer["epoch"]) > 0,
                    f"{stage} peer evidence differs from the current boot")
    return {name: (epochs[name], page["certificate_sha256"], page["generation"]) for name, page in local.items()}


def verify(events):
    phases = ("foca_initial", "before_hard_kill", "restarted", "foca_rejoined", "maintenance_ready",
              "maintenance_complete", "repair_standby_ready", "foca_standby", "foca_suspended",
              "repair_worker_ready", "repair_failure_joined", "repair_removed", "foca_repaired",
              "repair_replacement_sql", "repair_replacement_sql", "foca_resumed", "repair_drain_complete")
    ordered = [event for event in events if event["phase"] in phases or event["phase"].startswith("foca_")]
    require(tuple(event["phase"] for event in ordered) == phases, "missing ordered Foca repair proof")
    by_phase = {event["phase"]: event for event in ordered}
    pages = [page for event in ordered if event["phase"].startswith("foca_") for page in event["pages"]]
    for field, width in (("catalog_id", 64), ("fleet_id", 32), ("trust_bundle", 64)):
        values = {page[field] for page in pages}
        require(len(values) == 1 and re.fullmatch(rf"[a-f0-9]{{{width}}}", next(iter(values))),
                f"Foca repair changed {field}")
    original = (1, 2, 3)
    initial = roster(by_phase["foca_initial"], original)
    rejoined = roster(by_phase["foca_rejoined"], original)
    spare = by_phase["repair_standby_ready"]
    require(spare["node"] == node(4), "unexpected Foca standby")
    four = (*original, 4)
    active = roster(by_phase["foca_standby"], four, revision=spare["capacity_revision"])
    paused = roster(by_phase["foca_suspended"], four, True, spare["capacity_revision"])
    require(paused == active, "suspending Foca changed a boot or generation")
    for before, after, phase in ((initial, rejoined, "restarted"), (rejoined, active, "maintenance_ready")):
        changed = node(by_phase[phase]["member"])
        require(changed in before and after[changed][0] > before[changed][0]
                and after[changed][1] != before[changed][1]
                and all(after[name][:2] == before[name][:2] for name in before if name != changed),
                f"{phase} did not replace exactly the restarted discovery identity")
    leaves = {identity[1] for cut in (initial, rejoined, active) for identity in cut.values()}
    require(len(leaves) == 6 and all(re.fullmatch(r"[a-f0-9]{64}", leaf) for leaf in leaves),
            "Foca certificates must be unique across all six boots")
    removed = by_phase["repair_removed"]
    repaired = (removed["replacement"], 2, 3)
    require(removed["voters"] == sorted(repaired) == [2, 3, 4], "unexpected replacement voters")
    after = roster(by_phase["foca_repaired"], repaired, True, removed["revision"])
    resumed = roster(by_phase["foca_resumed"], repaired, revision=removed["revision"])
    require(all(after[name] == paused[name] and record[:2] == after[name][:2]
                and record[2] > after[name][2] for name, record in resumed.items())
            and all(page["last_renewal"] == "resume" for page in by_phase["foca_resumed"]["pages"]),
            "replacement or Foca resume reused a generation or changed a surviving boot")
