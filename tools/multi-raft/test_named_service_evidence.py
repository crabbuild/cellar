# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import unittest

from named_service_evidence import observations


def service_windows():
    lines = []
    for providers in (1, 4, 3):
        for mode in ("Active", "TargetedOnly"):
            for path in ("Exact", "Named", "Generated"):
                hits = {1: [12, 0, 0, 0], 4: [3, 3, 3, 3], 3: [4, 4, 4, 0]}
                distribution = hits[1 if path == "Exact" else providers]
                for reader in (6, 1):
                    lines.append(f"verified_service_window reader={reader} mode={mode} path={path} "
                                 f"providers={providers} scheduled=12 completed=12 distribution={distribution} "
                                 f"foreground_reads=74 pin_head_pairs=24 max_ms={reader}\n")
    return "".join(lines)


class ServiceEvidenceTests(unittest.TestCase):
    def test_both_readers_and_all_three_paths(self):
        output = service_windows()
        rows = output.splitlines(keepends=True)
        rows[0], rows[1] = rows[1], rows[0]
        report = observations("irrelevant diagnostics\n" + "".join(rows))
        self.assertEqual(len(report["windows"]), 36)
        self.assertEqual(set(report["summary"]), {"Exact", "Named", "Generated"})
        for value in report["summary"].values():
            self.assertEqual(value, dict(scheduled=144, completed=144, foreground_reads=888,
                                         pin_head_pairs=288, max_ms=6))

    def test_partial_repeated_and_inconsistent_windows_are_rejected(self):
        sample = service_windows()
        for old, new in (
            ("reader=6", "reader=1"), ("mode=Active", "mode=TargetedOnly"),
            ("path=Exact", "path=Generated"), ("providers=1", "providers=3"),
            ("scheduled=12", "scheduled=11"), ("completed=12", "completed=11"),
            ("[12, 0, 0, 0]", "[11, 1, 0, 0]"), ("[3, 3, 3, 3]", "[12, 0, 0, 0]"),
            ("[4, 4, 4, 0]", "[3, 3, 3, 3]"), ("reads=74", "reads=47"),
            ("pairs=24", "pairs=23"), ("pairs=24", "pairs=25"), ("max_ms=6", "max_ms=-1"),
        ):
            with self.subTest(old=old, new=new), self.assertRaises(ValueError):
                observations(sample.replace(old, new, 1))
        for output in (sample.split("\n", 1)[1], sample + sample, sample + "verified_service_window"):
            with self.assertRaises(ValueError):
                observations(output)
