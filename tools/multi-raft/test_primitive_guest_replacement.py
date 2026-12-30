# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

from types import SimpleNamespace
import time
import unittest
from unittest.mock import patch

import primitive_guest_replacement as replacement


class GuestReplacementTests(unittest.TestCase):
    PROBE = "probe/" + "a" * 32 + "/" + "b" * 32
    SQL = "sql/" + "c" * 32 + "/" + "d" * 32

    def setUp(self):
        voters = []
        for slot in range(4):
            container = str(slot + 1) * 64
            voters.append({"slot": slot, "container": container, "plan": {"id": container},
                           "identity": {"node": str(slot + 1) * 32, "disk": "a" * 32}})
        voters[3].update(admitted=True, used_durable_bytes=4096, limits={"memory.current": "2048"})
        self.platform = SimpleNamespace(voters=voters, address=lambda slot, port: f"voter{slot}-{port}")
        self.boot = {"catalog": [3] * 32, "node": [0x44] * 16, "disk": [0xAA] * 16,
                     "process": [0xBB] * 16}
        self.admitted = {"process": voters[3]["container"], "admin": "http://voter0-admin", "capacity": {
            "boot": self.boot, "profile_revision": 4, "evidence_digest": [5] * 32,
            "evidence_reference": f"docker:{voters[3]['container']}",
            "used_memory_bytes": 2048, "used_durable_bytes": 4096,
        }}
        self.standby = {"slot": 3, "standby": True, "mode": "managed", "node": "4" * 32,
                        "process": "b" * 32, "groups": [{"history": self.PROBE, "voters": [1, 2, 4]}]}

    def proof(self, slot, members, *, term=2, index=8, revision=5):
        namespace, group, incarnation = self.SQL.split("/")
        return {"namespace": namespace, "group": group, "incarnation": incarnation,
                "node": self.platform.voters[slot]["identity"]["node"], "member": slot + 1,
                "voters": members, "outgoing": [], "learners": [], "learners_next": [],
                "term": term, "index": index, "revision": revision}

    def test_replays_the_same_reservation_and_requires_a_newer_quorum_cut(self):
        calls = []
        self.standby["groups"][0]["voters"] = [4, 1, 2]
        moves = iter(({"phase": "Seeding", "settled": False, "observed_revision": 12},
                      {"phase": "Complete", "settled": True, "observed_revision": 14}))

        def request(platform, slot, path, *, payload=replacement.GET, admin=False, deadline):
            self.assertIs(platform, self.platform)
            calls.append((slot, path, payload, admin))
            if path == "/membership/sql":
                return 200, (self.proof(0, [1, 2, 3]) if slot == 0 else
                             self.proof(3, [4, 1, 2], term=3, index=13, revision=11))
            if path == "/observe":
                return 200, self.standby
            if path.endswith("/status"):
                return 200, {"catalog_id": "03" * 32, "observed_revision": 11}
            if path.endswith("/reserve"):
                if sum(item[1].endswith("/reserve") for item in calls) == 1:
                    return None, None
                return 200, {"reservation": payload["reservation"], "applied_revision": 12}
            return 200, {**next(moves), "reservation": payload["reservation"]}

        with patch.object(replacement, "_request", side_effect=request), patch.object(replacement.time, "sleep"):
            original, joined = replacement.replace(self.platform, self.SQL, source=0, removed=2,
                                                   admitted=self.admitted)
        self.assertEqual(original["index"], 8)
        self.assertEqual(joined["index"], 13)
        self.assertEqual(joined["revision"], 11)
        self.assertEqual(joined["voters"], [self.platform.voters[slot]["container"] for slot in (0, 1, 3)])
        reserves = [payload for _, endpoint, payload, _ in calls if endpoint.endswith("/reserve")]
        self.assertEqual(len(reserves), 3)
        self.assertTrue(all(request == reserves[0] for request in reserves))
        self.assertEqual(reserves[0]["membership_revision"], 5)
        self.assertEqual(reserves[0]["fleet_revision"], 11)
        self.assertEqual(reserves[0]["attestation"]["used"], {
            "engine_slots": 1, "durable_bytes": 4096, "memory_bytes": 2048,
        })
        advances = [payload for _, endpoint, payload, _ in calls if endpoint.endswith("/advance")]
        self.assertEqual(advances, [{"reservation": reserves[0]["reservation"],
                                     "attestation": reserves[0]["attestation"], "from_s3": False}] * 2)

    def test_rejects_wrong_or_duplicate_prior_voters(self):
        for voters in ([1, 3, 4], [1, 1, 4], [True, 2, 4]):
            with self.subTest(voters=voters):
                self.standby["groups"][0]["voters"] = voters
                with patch.object(replacement, "_available", side_effect=[self.proof(0, [1, 2, 3]), self.standby]):
                    with self.assertRaisesRegex(replacement.RunnerError, "prior guest replacement"):
                        replacement.replace(self.platform, self.SQL, source=0, removed=2, admitted=self.admitted)

    def test_rejects_unrelated_standby_capacity_and_regressed_retained_membership(self):
        deadline = time.monotonic() + 3
        self.standby["process"] = "c" * 32
        with patch.object(replacement, "_available", side_effect=[self.proof(0, [1, 2, 3]), self.standby]):
            with self.assertRaisesRegex(replacement.RunnerError, "measured live standby boot"):
                replacement.replace(self.platform, self.SQL, source=0, removed=2, admitted=self.admitted)

        with patch.object(replacement, "_available", return_value=self.proof(3, [1, 2, 4])):
            joined = replacement.membership(self.platform, 3, self.SQL, (0, 1, 3), deadline=deadline)
        for proof in (self.proof(3, [1, 2, 4], index=7),
                      self.proof(3, [1, 2, 4], revision=6),
                      self.proof(3, [1, 3, 4])):
            with self.subTest(proof=proof):
                with patch.object(replacement, "_available", return_value=proof):
                    with self.assertRaises(replacement.RunnerError):
                        replacement.retained_membership(self.platform, self.SQL, joined, (0, 1, 3), deadline=deadline)


if __name__ == "__main__":
    unittest.main()
