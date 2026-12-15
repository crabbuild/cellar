# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import unittest

import leader_load_model as model


class LeaderLoadModelTests(unittest.TestCase):
    def test_reference_fleet_has_equal_leader_counts(self):
        voters, leaders = model.fleet(5, 500)
        self.assertEqual(len(voters), 500)
        self.assertEqual([leaders.count(node) for node in range(5)], [100] * 5)
        self.assertTrue(all(leader in group for group, leader in zip(voters, leaders)))

    def test_projection_refuses_a_higher_peak_and_equal_energy(self):
        self.assertIsNone(model.project([50, 40, 10], 100, 0, 1, 30))
        self.assertEqual(model.project([50, 40, 10], 100, 0, 2, 20), 40)
        # The peak is unchanged elsewhere; only a lower E is accepted.
        self.assertEqual(model.project([60, 40, 10], 100, 1, 2, 10), 60)
        self.assertIsNone(model.project([60, 40, 10], 100, 1, 2, 30))

    def test_simulation_is_deterministic(self):
        self.assertEqual(model.simulate(3, minutes=10), model.simulate(3, minutes=10))

    def test_balancing_lowers_the_peak_within_the_offline_bound(self):
        for seed in range(3):
            run = model.simulate(seed, minutes=20)
            static = model.simulate(seed, minutes=20, balance=False)
            self.assertLess(run["final_peak"], static["final_peak"])
            self.assertGreaterEqual(run["final_peak"], run["lower_bound"] - 0.01)
            self.assertGreater(run["transfers"], 0)

    def test_without_load_skew_nothing_moves(self):
        run = model.simulate(0, zipf=0.0, noise=0.0, minutes=10)
        self.assertEqual(run["transfers"], 0)


if __name__ == "__main__":
    unittest.main()
