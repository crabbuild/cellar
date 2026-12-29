# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Receipt verification must expose lost acknowledgements before any replay."""

import hashlib
import http.server
import io
import json
import pathlib
import struct
import tempfile
import threading
import unittest
from unittest import mock

from fleet_witness import check_cut, check_decisions, operations_from_journal, replica, read_batch, read_journal
from faults import Ledger, LostResponse, audit_run, validate_isolation, validate_reply, validate_snapshot


def operation(key="op1", ack=False, upstream=False):
    digest = hashlib.sha256(b"payload").hexdigest()
    receipt = {"sha256": digest, "ordinal": 1}
    return {"operation_id": key, "sha256": digest, "payload": "payload", "attempts": 1,
            "ack": receipt if ack else None, "upstream_ack": receipt if upstream else None, "observed": None}


class ReceiptOracleTests(unittest.TestCase):
    def state(self, op):
        return {"writes": 1, "receipts": {op["operation_id"]: {"sha256": op["sha256"], "ordinal": 1}}}

    def test_missing_client_acknowledgement_is_rejected_before_replay(self):
        with self.assertRaisesRegex(RuntimeError, "lost acknowledged"):
            validate_snapshot([operation(ack=True)], {"writes": 0, "receipts": {}})

    def test_discarded_upstream_acknowledgement_must_also_survive(self):
        with self.assertRaisesRegex(RuntimeError, "lost acknowledged"):
            validate_snapshot([operation(upstream=True)], {"writes": 0, "receipts": {}})

    def test_ambiguous_commit_may_be_present_or_absent_but_final_replay_is_exact(self):
        op = operation()
        absent = {"writes": 0, "receipts": {}}
        self.assertEqual(validate_snapshot([op], absent)["ambiguous_absent"], 1)
        self.assertEqual(validate_snapshot([op], self.state(op))["ambiguous_present"], 1)
        with self.assertRaises(RuntimeError):
            validate_snapshot([op], absent, final=True)
        self.assertEqual(validate_snapshot([op], self.state(op), final=True)["writes"], 1)

    def test_receipt_with_wrong_payload_is_not_a_durable_write(self):
        op = operation()
        state = self.state(op)
        state["receipts"]["op1"]["sha256"] = "0" * 64
        with self.assertRaises(RuntimeError):
            validate_snapshot([op], state)

    def test_counter_increment_without_distinct_receipt_is_rejected(self):
        op = operation()
        state = self.state(op)
        state["writes"] = 2
        with self.assertRaisesRegex(RuntimeError, "counter"):
            validate_snapshot([op], state)

    def test_duplicate_ordinals_cannot_hide_duplicate_execution(self):
        ops = [operation("a"), operation("b")]
        state = {"writes": 2, "receipts": {op["operation_id"]: {"sha256": op["sha256"], "ordinal": 1} for op in ops}}
        with self.assertRaisesRegex(RuntimeError, "counter increment"):
            validate_snapshot(ops, state)

    def test_receipts_require_an_issued_operation(self):
        op = operation()
        op["attempts"] = 0
        with self.assertRaisesRegex(RuntimeError, "never issued"):
            validate_snapshot([op], self.state(op))

    def test_recovery_and_retry_must_preserve_original_receipt(self):
        op = operation(ack=True)
        op["ack"] = dict(op["ack"], ordinal=2)
        with self.assertRaisesRegex(RuntimeError, "original receipt"):
            validate_snapshot([op], self.state(op))

    def test_boolean_counters_and_ordinals_are_not_numbers(self):
        op = operation()
        for value in ({"writes": True, "receipts": self.state(op)["receipts"]},
                      {"writes": 1, "receipts": {"op1": {"sha256": op["sha256"], "ordinal": True}}}):
            with self.subTest(value=value), self.assertRaises(RuntimeError):
                validate_snapshot([op], value)

    def test_wrong_operation_response_is_not_accepted(self):
        op = operation()
        with self.assertRaises(RuntimeError):
            validate_reply(op, {"operation_id": "wrong", "receipt": self.state(op)["receipts"]["op1"], "node": "node1"})

    def test_completion_flag_without_required_stage_evidence_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "metadata.json").write_text(json.dumps({"arguments": {"scenario": ["fleet"], "cells": 1}}))
            (root / "results.json").write_text(json.dumps({"completed": True, "failures": []}))
            with mock.patch("faults.verify_image_sources"), self.assertRaises(FileNotFoundError):
                audit_run(root)


class ResponseLossTests(unittest.TestCase):
    def test_acknowledgement_journal_failure_is_fatal_not_a_network_ambiguity(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = Ledger(pathlib.Path(directory) / "operations.json", 1, 1)
            try:
                op = ledger.operations[0]
                reply = {"operation_id": op["operation_id"], "receipt": {"sha256": op["sha256"], "ordinal": 1}, "node": "node1"}
                with mock.patch("faults.os.fsync", side_effect=[None, OSError("journal unavailable"), None]), mock.patch(
                        "faults.urllib.request.urlopen", return_value=io.BytesIO(json.dumps(reply).encode())):
                    with self.assertRaises(RuntimeError):
                        ledger.attempt(op, "http://fixture/cells/0000")
                self.assertTrue(ledger.fatal)
                self.assertIsNone(op["ack"])
                self.assertFalse(ledger.pending)
                events = [json.loads(l)["event"] for l in ledger.path.with_suffix(".jsonl").read_text().splitlines()]
                self.assertNotIn("ambiguous", events)
                self.assertIn("protocol_failure", events)
            finally:
                ledger.close()

    def test_real_client_socket_loses_response_after_upstream_acknowledges(self):
        class Backend(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                write = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                body = json.dumps({"operation_id": write["operation_id"],
                    "receipt": {"sha256": hashlib.sha256(write["payload"].encode()).hexdigest(), "ordinal": 1}, "node": "node1"}).encode()
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        backend = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Backend)
        thread = threading.Thread(target=backend.serve_forever, daemon=True)
        thread.start()
        try:
            with tempfile.TemporaryDirectory() as directory:
                path = pathlib.Path(directory) / "operations.json"
                ledger = Ledger(path, cells=1, burst=1)
                try:
                    op = next(o for o in ledger.operations if o["phase"] == "lost-response")
                    upstream = f"http://127.0.0.1:{backend.server_port}/cells/0000"
                    with LostResponse(ledger, op, upstream) as url:
                        self.assertFalse(ledger.attempt(op, url))
                    self.assertIsNone(op["ack"])
                    self.assertIsNotNone(op["upstream_ack"])
                    self.assertFalse(ledger.pending)
                    ledger.save()
                    events = [json.loads(l)["event"] for l in path.with_suffix(".jsonl").read_text().splitlines()]
                    self.assertEqual(events, ["plan", "attempt", "upstream_ack_response_dropped", "ambiguous"])
                finally:
                    ledger.close()
        finally:
            backend.shutdown()
            backend.server_close()
            thread.join(timeout=5)


class IsolationProofTests(unittest.TestCase):
    def value(self):
        return {"exit_code": 1, "networks_before": 1, "networks_after": 0,
                "proof": {"outcome": "fenced", "reason": "node_lease_expired",
                          "fence_code": 3, "caller_executors_alive": True}}

    def test_authority_loss_and_replication_failure_remain_distinct(self):
        value = self.value()
        validate_isolation(value)
        value["proof"] = {"outcome": "replication_failed", "error_present": True, "caller_executors_alive": True}
        validate_isolation(value)
        value["proof"]["fence_code"] = 3
        with self.assertRaises(RuntimeError):
            validate_isolation(value)

    def test_wrong_or_missing_fence_reason_cannot_be_inferred_from_exit_code(self):
        for reason in (None, "node_lease_missing", "node_lease_mismatch"):
            value = self.value()
            value["proof"]["reason"] = reason
            with self.subTest(reason=reason), self.assertRaises(RuntimeError):
                validate_isolation(value)

    def test_stopped_cancelled_and_core_panics_are_not_isolation_proofs(self):
        for outcome in ("stopped", "cancelled", "core_failed"):
            value = self.value()
            value["proof"]["outcome"] = outcome
            with self.subTest(outcome=outcome), self.assertRaises(RuntimeError):
                validate_isolation(value)

    def test_outcome_requires_actual_detachment_and_surviving_caller_executors(self):
        for field, invalid in (("exit_code", 0), ("exit_code", 137), ("exit_code", True),
                               ("networks_before", True), ("networks_after", 1)):
            value = self.value()
            value[field] = invalid
            with self.subTest(field=field, invalid=invalid), self.assertRaises(RuntimeError):
                validate_isolation(value)
        value = self.value()
        value["proof"]["caller_executors_alive"] = False
        with self.assertRaises(RuntimeError):
            validate_isolation(value)


class WitnessTests(unittest.TestCase):
    def test_final_decisions_require_current_samples_and_fresh_restart(self):
        def sample(generation, accepted):
            rows = {k: dict(accepted=0, released_outputs=0, refused_outputs=0, rejected=0)
                    for k in ("bucket", "fleet", "unknown")}
            rows["fleet"].update(accepted=accepted, released_outputs=accepted)
            return dict(generation=generation, sampled_ms=1, authoritative=True,
                        owner=dict(mode="fleet", installed=1), decisions={"default": rows})

        cut = dict(case="fleet", lease=dict(generation="original", log=dict(ensemble=["node2"])),
                   before=dict(fleet=0, bucket=0), after=dict(fleet=2, bucket=0),
                   samples=[sample("original", 0), sample("original", 2)])
        check_decisions(cut, sample("new", 0))
        for restart in (None, sample("original", 0), sample("new", 1)):
            with self.assertRaisesRegex(RuntimeError, "fresh process"):
                check_decisions(cut, restart)
        cut["samples"][1] = sample("original", 1)
        with self.assertRaisesRegex(RuntimeError, "serial workload"):
            check_decisions(cut, sample("new", 0))
        cut["samples"][1] = None
        with self.assertRaisesRegex(RuntimeError, "missing or stale"):
            check_decisions(cut, sample("new", 0))

    def test_marker_refusal_needs_real_lease_failure_and_bucket_credit(self):
        log = dict(state="open", epoch=1, ensemble=["node2"], may_have_fleet_acks=False)
        cut = dict(lease=dict(node="node1", lineage="a" * 32, generation="b" * 64, log=log),
                   original=dict(node="node1"), previous={}, coverage={"log/node1/a/b/bundle/1": "digest"},
                   before=dict(started=0, fleet=0, bucket=0, errors=0),
                   after=dict(started=3, fleet=0, bucket=3, errors=0),
                   requests=[dict(method="PUT", key="nodes/node1.json", denied=True, status=403)])
        check_cut("marker", cut, 3)
        cut["after"].update(bucket=2, fleet=1)
        with self.assertRaisesRegex(RuntimeError, "adapter proof"):
            check_cut("marker", cut, 3)
        cut["after"].update(bucket=3, fleet=0)
        log["may_have_fleet_acks"] = True
        with self.assertRaisesRegex(RuntimeError, "unexpectedly published"):
            check_cut("marker", cut, 3)
        log["may_have_fleet_acks"] = False
        cut["requests"].clear()
        with self.assertRaisesRegex(RuntimeError, "failed marker"):
            check_cut("marker", cut, 3)

    def test_fault_scope_preserves_leases_and_cell_ownership(self):
        for key in ("log/node1/a/b/bundle/e1-0.ltxb", "cells/Entity:id/ltx/e1/a"):
            self.assertTrue(replica(key))
        for key in ("nodes/node1.json", "cells/Entity:id/own.json", "catalog/node"):
            self.assertFalse(replica(key))

    def test_unsupported_cut_or_invented_peer_proof(self):
        cut = dict(lease=dict(node="node1", lineage="a" * 32, generation="b" * 64,
                              log=dict(state="open", epoch=1, ensemble=["node2"], may_have_fleet_acks=True)),
                   original=dict(node="node1"), disks={"node2": {}}, previous={}, coverage={},
                   before=dict(started=0, fleet=0, bucket=0, errors=0),
                   after=dict(started=3, fleet=3, bucket=0, errors=0),
                   requests=[dict(method="PUT", key="nodes/node1.json", denied=False, status=200),
                             dict(method="PUT", key=f"log/node1/{'a' * 32}/{'b' * 64}/bundle/e1-0.ltxb",
                                  denied=True, status=403)])
        check_cut("withheld", cut, 3)
        with self.assertRaisesRegex(RuntimeError, "unsupported failure cut"):
            check_cut("lost", cut, 3)
        with self.assertRaisesRegex(RuntimeError, "ensemble"):
            check_cut("survivor", cut, 3)
        cut["after"].update(bucket=1, fleet=2)
        with self.assertRaisesRegex(RuntimeError, "adapter proof"):
            check_cut("withheld", cut, 3)
        cut["after"].update(bucket=0, fleet=3)
        cut["lease"]["log"]["may_have_fleet_acks"] = False
        with self.assertRaisesRegex(RuntimeError, "missing Fleet proof"):
            check_cut("withheld", cut, 3)
        cut["lease"]["log"]["may_have_fleet_acks"] = True
        cut["coverage"]["log/node1/bundle"] = "present"
        with self.assertRaisesRegex(RuntimeError, "bucket contains"):
            check_cut("withheld", cut, 3)

    def test_missing_journal_receipt_cannot_be_inferred_from_snapshot(self):
        with tempfile.TemporaryDirectory() as root:
            ledger = Ledger(pathlib.Path(root) / "operations.json", 1, 1)
            ledger._append("attempt", operation_id=ledger.operations[0]["operation_id"], attempt=1)
            ledger.close()
            with self.assertRaisesRegex(RuntimeError, "original receipt"):
                operations_from_journal(ledger.path.with_suffix(".jsonl"))

    def test_held_upload_cut_requires_both_copies_every_end_and_the_next_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            state = dict(fragment_epoch=7, base=0, end=1, sealed_to=0)
            chain = hashlib.sha256(b"start").digest()
            digest = hashlib.sha256(b"cellule-follower-state\0" + struct.pack("<I", 1))
            digest.update(struct.pack("<I", 1) + b"L" + struct.pack("<I", 1) + b"N")
            digest.update(struct.pack("<4Q", 7, 0, 1, 0) + b"chained-journal-1" + bytes([1]) + chain)
            record = dict(format=1, leader="L", node="N", state=state,
                          journal=dict(file=1, chain=list(chain)), checksum=digest.hexdigest())
            (root / "state.json").write_text(json.dumps(record))

            def journal(chain, *seqs):
                """The parts of a file with these records. The last end is not published."""
                copy, ends, block = b"", b"", 4096
                mark = hashlib.sha256(b"next-file-ready-1" + chain).digest()
                for seq in seqs:
                    stamp = struct.pack("<QQ", seq - 1, 7) + chain
                    ends += (stamp + hashlib.sha256(stamp).digest()).ljust(block, b"\xf5")
                    batch = struct.pack("<4sQQQQI", b"CLB1", 7, 0, seq, 0, 1)
                    batch += struct.pack("<4sQHcQQI", b"CLE1", seq, 1, b"c", 1, seq, 1) + b"x"
                    batch += hashlib.sha256(batch).digest()
                    chain = hashlib.sha256(chain + struct.pack("<Q", len(copy)) + batch).digest()
                    frame = struct.pack("<4sI", b"CLJ1", len(batch)) + batch + chain + b"\xa5"
                    copy += frame.ljust(block, b"\xf5")
                stamp = struct.pack("<QQ", seqs[-1], 7) + chain
                last = stamp + hashlib.sha256(stamp).digest()
                return copy, ends, last, mark, chain

            def write(name, copy, ends, mark=b"", second=None):
                parts = ((copy, 1 << 20), (ends, (1 << 20) + 4096), (mark, 4096),
                         (copy if second is None else second, 1 << 20))
                (root / name).write_bytes(b"".join(part.ljust(size, b"\xf5") for part, size in parts))

            def seqs():
                return [row["seq"] for row in read_journal(root, "L", "N", 7, 1)]

            copy, ends, last, mark, following = journal(chain, 2, 3)
            for published in (ends, ends + last):
                write("redo-b.log", copy, published)
                self.assertEqual(seqs(), [2, 3])
            for broken, reason in (((copy, ends[4096:]), "publication"), ((copy, ends[:4096]), "publication"),
                                   ((copy, ends + last[:40]), "suffix"), ((copy, ends, mark[:9]), "mark"),
                                   ((copy, ends, b"", copy[:4096]), "copies")):
                write("redo-b.log", *broken)
                with self.assertRaisesRegex(RuntimeError, reason):
                    seqs()
            write("redo-b.log", copy, ends, mark)
            with self.assertRaisesRegex(RuntimeError, "missing"):
                seqs()
            write("redo-a.log", *journal(following, 4)[:2])
            self.assertEqual(seqs(), [2, 3, 4])
            write("redo-a.log", *journal(chain, 4)[:2])
            with self.assertRaisesRegex(RuntimeError, "chain|publication"):
                seqs()

    def test_damaged_batch_is_not_a_witness(self):
        with self.assertRaisesRegex(RuntimeError, "checksum"):
            read_batch(b"CLB1" + bytes(80))


if __name__ == "__main__":
    unittest.main()
