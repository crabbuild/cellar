# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Verify hardware benchmark accounting without Hypervisor.framework."""

import unittest
from unittest.mock import Mock

from tools.qualification.unkernel import compare, fetch, hvf


def process(hit=True, times=(10, 20)):
    return dict(engine="hvf", cache_hit=hit, boot_run_retire_us=list(times),
                syscall_exits=[11] * len(times), durable_syscall_exits=9,
                ninep=[dict(case=op, elapsed_us=50, syscall_exits=3) for op in ("metadata", "read", "write")],
                live_reserved_bytes=288 << 20, peak_reserved_bytes=320 << 20,
                peak_checkpoint_bytes=32 << 20)


class Hardware(unittest.TestCase):
    def test_pins_match_the_portable_comparison(self):
        self.assertEqual(fetch.SMP_URL, hvf.KERNEL)
        self.assertEqual(fetch.SMP_SHA256, hvf.SHA256)
        self.assertEqual(hvf.REVISION, compare.REVISION)
        self.assertEqual(hvf.SHA256, compare.DIGESTS["smp.wasm"])

    def test_peer_must_run_the_primer_and_every_guest_on_hardware(self):
        marker = b"[host] native lane: on (Hypervisor.framework, 1 CPU)\n"
        self.assertEqual(hvf.peer_samples(b"[30,40]", marker * 3, 2), [30, 40])
        for log in (marker * 2, marker * 4, marker.replace(b"1 CPU", b"2 CPUs") * 3):
            with self.assertRaises(ValueError):
                hvf.peer_samples(b"[30,40]", log, 2)

    def test_reverse_order_and_combined_percentiles(self):
        calls = Mock()
        calls.cellule.side_effect = [process(False, (99, 100)), process(),
                                    process(times=(30, 40))]
        calls.peer.side_effect = [[20, 40], [60, 80]]
        result = hvf.campaign(calls.cellule, calls.peer, 2)
        order = [name for name, args, _ in calls.mock_calls]
        self.assertEqual(order, ["cellule", "cellule", "peer", "peer", "cellule"])
        self.assertEqual(result["cellule_us"], {"p50": 20, "p95": 40})
        self.assertEqual(result["wasmkernel_us"], {"p50": 40, "p95": 80})
        self.assertEqual(result["uncached_probe_us"], [99, 100])
        self.assertEqual(result["syscall_exits"], [11] * 4)
        self.assertEqual(result["durable_syscall_exits"], 18)
        self.assertEqual(result["relative_to_wasmkernel"], {"p50": .5, "p95": .5})

    def test_second_pass_cannot_hide_a_failed_probe(self):
        no_exits = process()["ninep"]
        no_exits[2]["syscall_exits"] = 0
        for bad in (dict(ninep=[]), dict(ninep=no_exits), dict(engine="software"), dict(cache_hit=False),
                    dict(boot_run_retire_us=[1, True]), dict(syscall_exits=[1, 0]),
                    dict(durable_syscall_exits=0), dict(peak_checkpoint_bytes=129 << 20),
                    dict(live_reserved_bytes=256 << 20), dict(peak_reserved_bytes=417 << 20)):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                runs = [process(False), process(), {**process(), **bad}]
                hvf.campaign(Mock(side_effect=runs), Mock(return_value=[3, 4]), 2)

    def test_each_process_must_supply_all_samples(self):
        with self.assertRaises(ValueError):
            hvf.campaign(Mock(side_effect=[process(False), process()]),
                         Mock(side_effect=[[1, 2, 3], [4]]), 2)
        with self.assertRaises(ValueError):
            hvf.campaign(Mock(return_value=process(False, (1,))), None, 2)

    def test_single_host_keeps_the_requested_round_count(self):
        cellule = Mock(side_effect=[process(False), process(times=(20, 40, 60))])
        result = hvf.campaign(cellule, None, 3)
        self.assertEqual(result["cellule_us"], {"p50": 40, "p95": 60})
        self.assertNotIn("relative_to_wasmkernel", result)
