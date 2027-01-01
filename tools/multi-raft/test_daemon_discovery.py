# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Reject plausible but incomplete evidence of a Foca repair."""

import unittest

from daemon_discovery import verify


def campaign():
    events = []
    nodes = {i: f"{i + 2:02x}" * 16 for i in range(1, 5)}
    boots = {i: i for i in nodes}

    def event(phase, **fields):
        events.append(dict(phase=phase, **fields))

    def cut(name, members=(1, 2, 3), suspended=False, generation=1):
        pages = []
        for member in members:
            peers = [dict(node=nodes[i], epoch=boots[i], generation=generation, observed=not suspended,
                          service_only=False, revoked=False) for i in members if i != member]
            pages.append(dict(observer=nodes[member], generation=generation, trust_age_ms=20, fresh=True,
                              observed_revision=10 + len(events), catalog_id="a" * 64, fleet_id="b" * 32,
                              certificate_sha256=str(boots[member]) * 64, trust_bundle="c" * 64, partitions=1,
                              remote_participants=0, eligible_peers=len(peers), revoked_peers=0, members=peers,
                              observed_peers=0 if suspended else len(peers), next_cursor=None,
                              exchange_age_ms=None if suspended else 10, mode="targeted_only" if suspended else "active",
                              phase="suspended" if suspended else "active", last_renewal="resume" if generation > 1 else None))
        event(name, pages=pages)

    cut("foca_initial")
    event("before_hard_kill", member=3)
    event("restarted", member=3)
    boots[3] = 5
    cut("foca_rejoined")
    event("maintenance_ready", member=2)
    event("maintenance_complete")
    boots[2] = 6
    event("repair_standby_ready", node=nodes[4], capacity_revision=14)
    cut("foca_standby", (1, 2, 3, 4))
    cut("foca_suspended", (1, 2, 3, 4), suspended=True)
    event("repair_worker_ready")
    event("repair_failure_joined")
    event("repair_removed", voters=[2, 3, 4], replacement=4, revision=21)
    cut("foca_repaired", (4, 2, 3), suspended=True)
    event("repair_replacement_sql")
    event("repair_replacement_sql")
    cut("foca_resumed", (4, 2, 3), generation=2)
    event("repair_drain_complete")
    return events


class DiscoveryRepair(unittest.TestCase):
    def test_verified(self):
        verify(campaign())

    def test_requires_every_cut_in_order(self):
        for i, event in enumerate(campaign()):
            with self.subTest(omitted=event["phase"]), self.assertRaises(ValueError):
                events = campaign()
                events.pop(i)
                verify(events)
        events = campaign()
        events[-2], events[-3] = events[-3], events[-2]
        with self.assertRaises(ValueError):
            verify(events)

    def test_false_positives(self):
        for name, index, change in [
            ("initial", 0, dict(fresh=False)),
            ("rejoined", 2, dict(certificate_sha256="3" * 64)),
            ("standby", 3, dict(observed_peers=2)),
            ("standby", 1, dict(trust_bundle="f" * 64)),
            ("suspended", 3, dict(exchange_age_ms=1)),
            ("repaired", 0, dict(mode="active")),
            ("repaired", 1, dict(observed_revision=20)),
            ("resumed", 0, dict(generation=1)),
            ("resumed", 2, dict(last_renewal="defunct")),
            ("resumed", 0, dict(observer="03" * 16)),
        ]:
            with self.subTest(stage=name, change=change), self.assertRaises(ValueError):
                events = campaign()
                next(e for e in events if e["phase"] == "foca_" + name)["pages"][index].update(change)
                verify(events)

    def test_rejects_stale_peer_even_when_totals_agree(self):
        for change in [dict(node="03" * 16), dict(epoch=1), dict(generation=1), dict(observed=False),
                       dict(revoked=True), dict(service_only=True)]:
            with self.subTest(change=change), self.assertRaises(ValueError):
                events = campaign()
                events[-2]["pages"][0]["members"][0].update(change)
                verify(events)


if __name__ == "__main__":
    unittest.main()
