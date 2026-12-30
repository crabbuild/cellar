# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Synthetic report fixtures exercise refusal, never qualify the runtime."""

import base64
import copy
import itertools
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
import unittest.mock

import primitive_coverage as coverage


def cell_queue_records(symbols, command, config):
    result = f'["{command}","{config["path"]}"]'
    done = f'["{command}",[1,2,1,1],"{command}"]'
    peer = done if config["occupancy"] == 2 else "null"
    state = f'[{done},[0,0,0],{peer}]'
    rows = []
    for symbol in symbols:
        write = symbol.endswith(("::enqueue", "::enqueue_at", "::enqueue_json", "::pop", "::ack", "::retry",
                                 "::dead_letter", "::discard_dead_letter", "::redrive"))
        outcome = {"outcome": "committed" if write else "observed", "error_code": None,
                   "result_sha256": coverage.sha(result.encode()), "state_sha256": coverage.sha(state.encode())}
        rows.append({"symbol": symbol, "identity": f"{command}/{symbol}", "proof": config["minimum"],
                     "duplicate_commits": 0, "expected": outcome, "observed": dict(outcome)})
    return rows


def activity_records(symbols, command, config):
    path = config["path"]
    seq = 4 + ("sdk", "native", "axum").index(path)
    result = f'["{command}",{seq},"lost-{path}"]'
    sibling = "null"
    if config["occupancy"] == 2:
        other = ("native", "axum", "sdk")[seq - 4]
        sibling = f'["{command}",{seq - 3},"lost-{other}"]'
    state = f'[{result},{result},{sibling},[[5,"lost-native"],[6,"lost-axum"]],5,null]'
    if "cellule::sdk::Storage::put_many_json" in symbols:
        state = state[:-1] + f',{result}]'
    records = []
    for symbol in symbols:
        error = {"cellule::sdk::storage::SqlCursorRefusal": "CountLimit",
                 "cellule::sdk::event_log::Error": "CursorExpired", "cellule::sdk::cell_storage::Error": "ReadOnly",
                 "cellule::sdk::TransactionStorage::fs": "CapabilityMissing"}.get(symbol)
        write = (symbol.endswith(("::append", "::put_json", "::execute")) and symbol != "cellule::sdk::Storage::put_json"
                 or symbol.startswith("cellule::sdk::Storage::") and symbol.rsplit("::", 1)[1] in {
                     "sql", "put_many_json", "put_clone", "put_stored_clone", "put_many_clone", "put_many_stored_clone"})
        kind = "committed" if write else "refused" if error else "observed"
        outcome = {"outcome": kind, "result_sha256": coverage.sha(b"5" if error == "CursorExpired" else result.encode()),
                   "state_sha256": coverage.sha(state.encode()), "error_code": error}
        records.append({"symbol": symbol, "identity": f"{command}/{symbol}", "expected": outcome,
                        "observed": dict(outcome), "proof": config["minimum"], "duplicate_commits": 0})
    return records


def successor_cut(voters):
    schemas = {name: coverage.sha(name.encode()) for name in ("probe", "events", "catalog")}
    return {"selection": "successor", "stopped_ns": 1, "started_ns": 2, "ready_ns": 3,
            "retired": f"{1:032x}", "selected": f"{0x11:032x}", "admitted": schemas,
            "voters": [{"process": voter, "resource": f"{0x11:032x}", "state": "active", "schemas": dict(schemas)}
                       for voter in voters]}


def successor_record():
    symbol = coverage.STREAM_SUCCESSOR
    observed = {"outcome": "observed", "result_sha256": "a" * 64, "state_sha256": "b" * 64, "error_code": None}
    return {"symbol": symbol, "identity": f"successor-admin/{symbol}", "expected": observed,
            "observed": dict(observed), "proof": "none", "duplicate_commits": 0}


def docker_event(kind, action, subject, *, time_ns=1, **attributes):
    if kind == "network":
        actor = {"ID": "f" * 64, "Attributes": {"container": subject, **attributes}}
    else:
        actor = {"ID": subject, "Attributes": attributes}
    return json.dumps({"Type": kind, "Action": action, "Actor": actor, "scope": "local",
                       "time": 1, "timeNano": time_ns})


def clock_journal_event(event, time_ns):
    return docker_event("runner-clock", "offset", event["subjects"][0], time_ns=time_ns,
                        before=str(event["clock"]["offset_before_ms"]),
                        after=str(event["clock"]["offset_after_ms"]))


def replacement_cuts(group, removed, joining):
    original = group["voters"]
    voters = [voter for voter in original if voter != removed] + [joining]
    base = {"history": group["history"], "term": 4, "index": 21, "revision": 2}
    return {
        "initial": {**base, "responder": original[1], "voters": original},
        "joined": {**base, "responder": joining, "voters": voters, "term": 5, "index": 25, "revision": 3},
        "retained": {**base, "responder": joining, "voters": voters, "term": 6, "index": 29, "revision": 3},
    }


def clock_cut(before, after):
    return {"offset_before_ms": before, "offset_after_ms": after,
            "wall_before_ms": 25_000 + before, "wall_after_ms": 25_100 + after,
            "mono_before_ms": 1000, "mono_after_ms": 1100}


def fault_kinds(faults):
    for _, order, _ in coverage.SCOPED_SCENARIOS.values():
        if faults == set(order):
            return list(order)
    physical = [kind for kind in coverage.LEADER_FAULT_ORDER if kind in faults]
    return sorted(set(faults) - set(physical) - {"process-resumed"}) + physical + (
        ["process-resumed"] if "process-resumed" in faults else [])


def leader_events(processes):
    leader, follower, _, standby = processes
    schedule = [("leader-killed", [leader]), ("quorum-refused", [leader, follower]),
                ("follower-caught-up", [follower]), ("voter-replaced", [leader, standby]),
                ("retained-restart", [leader])]
    return [{"sequence": sequence, "kind": kind, "subjects": subjects}
            for sequence, (kind, subjects) in enumerate(schedule, 1)]


def kv_readback_rows():
    stream = bytes([165]) * 1048613
    probes = [
        ("get", b'{"bytes":1048613,"sha256":"' + coverage.sha(stream).encode() + b'"}'),
        ("get", b"bytes"), ("get", b"json"), ("get_with_metadata", b"metadata"),
        ("get_many", b"bulk"), ("get_many_with_metadata", b"bulk with metadata"),
        ("list", b"continued page"),
    ]
    records = []
    for index, (name, value) in enumerate(probes):
        outcome = {"outcome": "observed", "result_sha256": coverage.sha(value),
                   "state_sha256": coverage.sha(value), "error_code": None}
        row = {"symbol": f"cellule::sdk::kv::Namespace::{name}", "expected": outcome,
               "observed": outcome, "proof": "none", "duplicate_commits": 0}
        records.extend(({**row, "identity": f"baseline-read-{index}"},
                        {**copy.deepcopy(row), "identity": f"retained/read-{index}"}))
    return records


def kv_clock_fixture(path, voters, history="kv/group/initial"):
    original, successor, follower = voters
    key = f"case30/clock/{path}"

    def clock(voter, before, after, elapsed=0):
        cut = {name: sample + elapsed if name.startswith(("wall_", "mono_")) else sample
               for name, sample in clock_cut(before, after).items()}
        return {"kind": "clock-forward" if after > before else "clock-backward",
                "subjects": [voter], "clock": cut}

    def readback(kind, wall, mono, new_expiry=None):
        committed = {"history": history, "prior_index": 87,
                     "observed_wall_ms": 25_180, "observed_mono_ms": 980,
                     "witness": {"index": 88, "term": 4, "cutoff_ms": 24_500,
                                 "rows": ["absent", {"expires_at": 24_050}, "absent"]}}
        return {"kind": kind, "subjects": [key], "kv_ttl": {
            "voter": successor, "wall_before_ms": wall, "wall_after_ms": wall + 20,
            "mono_before_ms": mono, "mono_after_ms": mono + 20,
            "old_expiry_floor_ms": 24_000, "new_expiry_floor_ms": new_expiry,
            "committed_expiry": committed if kind == "kv-ttl-absent" else None,
        }}

    events = [
        clock(original, 0, 120),
        clock(successor, 0, -120),
        {"kind": "process-suspended", "subjects": [follower]},
        {"kind": "clock-leader-changed", "subjects": [original, successor]},
        {"kind": "process-resumed", "subjects": [follower]},
        clock(successor, -120, 200),
        {"kind": "timer-recovered", "subjects": [successor]},
        *(clock(voter, offset, -2000) for voter, offset in zip(voters, (120, 200, 0))),
        readback("kv-ttl-absent", 23_200, 1200),
        {"kind": "kv-ttl-rearmed", "subjects": [key]},
        *(clock(voter, -2000, 250, elapsed=5000) for voter in voters),
        readback("kv-ttl-survived", 30_450, 6200, 120_000),
    ]
    for index, event in enumerate(events, 1):
        event["sequence"] = index
    symbol = "cellule::sdk::kv::Namespace::get"
    records = []
    original = r'{"title":"durable"}'

    def stored(value, expiry):
        item = {"expiration": expiry, "metadata": {"path": path, "value": value}, "name": key}
        listing = {"cache_status": None, "cursor": None, "keys": [item], "list_complete": True}
        result = {"text": value}
        return tuple(json.dumps(document, separators=(",", ":")).encode()
                     for document in (result, {"list": listing, "value": result}))

    for prefix, (result, state) in (("original/", stored(original, 24)), ("", (b"null", b"null")),
                                   ("rearmed/", stored("rearmed", 120))):
        outcome = {"outcome": "observed", "result_sha256": coverage.sha(result),
                   "state_sha256": coverage.sha(state), "error_code": None}
        records.append({"symbol": symbol, "identity": f"{prefix}{key}/{symbol}",
                        "expected": outcome, "observed": outcome, "proof": "none", "duplicate_commits": 0})
    return events, records


GUEST_PRIMARY = f"probe/{'5' * 32}/{'4' * 32}"
GUEST_PEER = f"sql/{'6' * 32}/{'7' * 32}"


def guest_archive_cut(stage, voters, slot, count, writes, config):
    return {"observer": voters[slot], "operation": "cells/one/" + ("original" if stage == "original" else "next"),
            "cut": {"slot": slot, "stage": stage, "cell": f"StorageProbe:{'a' * 64}",
                    "group": "5" * 32, "incarnation": "4" * 32, "index": writes * 4 + 2, "term": 2,
                    "membership_revision": 1, "cut_sha256": f"{writes:064x}", "image": config["image"],
                    "cells": config["occupancy"], "count": count, "writes": writes}}


def guest_result(count, writes):
    return coverage.sha(f'{{"count":{count},"writes":{writes}}}'.encode())


def guest_sql_child_witness(voters):
    return {"client": "52434231" + "a" * 24, "sequence": 1, "source": voters[0], "target": voters[1],
            "plan_sha256": "c" * 64, "result_sha256": "a" * 64}


def guest_s3_child_witness(proof, voters, config, *, named):
    sequence = proof["sequence"]
    cell = coverage.guest_child_cell(named)
    incarnation = "3" * 32
    history = list(coverage.guest_child_history_digest(cell, incarnation))
    result = list(bytes.fromhex(proof["result_sha256"]))
    dropped = {"covered_index": 4 * sequence, "covered_term": 3, "cell_sequence": sequence + 1,
               "cell_proposal": [sequence] * 16, "archive_index": 4 * sequence + 1, "archive_term": 3,
               "membership_revision": 1, "manifest_sha256": [sequence + 2] * 32, "result_sha256": result,
               "token_sha256": [sequence + 3] * 32, "request_sha256": [sequence + 4] * 32,
               "target_history_sha256": history}
    receipt = {**dropped, "token_sha256": [sequence + 5] * 32}
    restored = {"slot": 2, "history": GUEST_PEER, "cell": cell, "cell_incarnation": incarnation,
                "cell_sequence": dropped["cell_sequence"], "cell_proposal": dropped["cell_proposal"],
                "index": dropped["archive_index"], "term": dropped["archive_term"], "membership_revision": 1,
                "manifest_sha256": dropped["manifest_sha256"], "image": config["image"], "cells": config["occupancy"],
                "client": proof["client"], "sequence": sequence, "result_sha256": proof["result_sha256"],
                "request_sha256": dropped["request_sha256"], "target_history_sha256": history}
    return {"observer": voters[2], "drop": dropped, "receipt": receipt, "restored": restored,
            "origin_token_sha256": receipt["token_sha256"]}


def guest_named_child_rows(entry, voters, config=None):
    events, records = [], []
    for sequence, symbol in enumerate(coverage.GUEST_NAMED_SYMBOLS[entry], 1):
        proof = {**guest_sql_child_witness(voters), "sequence": sequence,
                 "observer": voters[2], "source_term": 2, "target_term": 3,
                 "plan_sha256": f"{sequence:064x}", "result_sha256": f"{sequence + 2:064x}"}
        minimum = config["minimum"] if config is not None else "quorum"
        if minimum == "s3":
            proof["s3"] = guest_s3_child_witness(proof, voters, config, named=True)
        identity = f"named-child/{proof['client']}/{sequence}"
        for kind in ("commit-reply-lost", "same-id-reconciled"):
            events.append({"sequence": len(events) + 1, "kind": kind, "subjects": [identity, symbol],
                           "guest_named_child": dict(proof)})
        outcome = {"outcome": "committed", "result_sha256": proof["result_sha256"],
                   "state_sha256": guest_result(9, 3), "error_code": None}
        records.append({"symbol": symbol, "identity": identity, "proof": minimum, "duplicate_commits": 0,
                        "expected": dict(outcome), "observed": dict(outcome)})
    return events, records


def guest_queue_settlement(source):
    """The guest's batches for `source` and the dead letters of its exhausted publishes."""
    _, plan = coverage.GUEST_QUEUES[source]
    messages, batches = {}, []
    for steps in plan:
        batches.append([])
        for ident, attempts, decision in steps:
            message, timestamp = messages.setdefault(ident, (f"{source}/{ident}", 1000 + len(messages)))
            batches[-1].append({"message": message, "id": ident, "attempts": attempts,
                                "timestamp_ms": timestamp, "decision": decision})
    final = {ident: decision for ident, _, decision in itertools.chain(*plan)}
    letters = []
    for ident, (message, _) in messages.items():
        body = coverage.compact_json({"id": ident, "settle": "retry"})
        if final[ident].startswith("retry"):
            letters.append({"id": message, "bodyBase64": base64.b64encode(body).decode(), "contentType": "json",
                            "size": len(body), "attempts": 0, "state": "visible", "transferTarget": None,
                            "deadLetterSource": source, "enqueuedAt": 2000,
                            "provenance": {"sourceQueue": source, "transferId": f"transfer/{ident}",
                                           "kind": None, "targetQueue": None}})
    return batches, letters


def guest_queue_rows(language, voters, config):
    """Both reply-loss events and the ledger of one guest Queue retry cell."""
    receipt = {"client": "52434231" + "a" * 24, "sequence": 1, "source_incarnation": "1" * 32,
               "target_incarnation": "2" * 32, "minimum": config["minimum"], "result_sha256": "e" * 64,
               "reply": {"backlogCount": 1, "backlogBytes": 32, "oldestMessageTimestamp": 1000}}
    deliveries, queues = {}, {}
    for number, (source, (dead, _)) in enumerate(coverage.GUEST_QUEUES.items()):
        queues[source] = queues[dead] = None
        if number < config["occupancy"]:
            deliveries[source], queues[dead] = guest_queue_settlement(source)
            queues[source] = []
    identity = f"queue-send/{receipt['client']}/1"
    events = [{"sequence": 1, "kind": "commit-reply-lost", "subjects": [identity],
               "guest_queue": {"observer": voters[1], "receipt": receipt}},
              {"sequence": 2, "kind": "same-id-reconciled", "subjects": [identity],
               "guest_queue": {"observer": voters[2], "receipt": copy.deepcopy(receipt),
                               "settlement": {"deliveries": deliveries, "queues": queues}}}]
    published = [{"id": ident, "settle": settle} for ident, settle in coverage.GUEST_QUEUE_PUBLISHED]
    settled = list(itertools.chain(*deliveries["primitive-guest-q0"]))
    records = []
    for symbol, decisions in coverage.GUEST_QUEUE_SYMBOLS[language].items():
        selected = [delivery for delivery in settled if delivery["decision"] in decisions]
        if decisions:
            identity_symbol, proof = f"queue-settlement/primitive-guest-q0/{symbol}", "none"
            outcome = {"outcome": "observed", "result_sha256": coverage.sha(coverage.compact_json(selected)),
                       "state_sha256": coverage.sha(coverage.compact_json(queues)), "error_code": None}
        else:
            identity_symbol, proof = f"{identity}/{symbol}", config["minimum"]
            outcome = {"outcome": "committed", "result_sha256": receipt["result_sha256"],
                       "state_sha256": coverage.sha(coverage.compact_json(published)), "error_code": None}
        records.append({"symbol": symbol, "identity": identity_symbol, "proof": proof, "duplicate_commits": 0,
                        "expected": outcome, "observed": dict(outcome)})
    return events, records


class GuestSqlChildRetryTests(unittest.TestCase):
    def setUp(self):
        self.entry = "javascript-sql-binding"
        self.config = {"backend": "cell-group-raft", "feature": "javascript", "image": "materialized",
                       "namespace": "unmanaged", "minimum": "quorum", "occupancy": 1, "path": "sdk", "provider": "none"}
        self.revision = "a" * 40
        self.case = "primitives_sql_sessions_kv_ttl_and_revision_conditions"
        voters = [f"{index:064x}" for index in range(1, 4)]
        proof = guest_sql_child_witness(voters)
        identity = f"named-child/{proof['client']}/{proof['sequence']}"
        self.binaries = {role: {"artifact": {"sha256": "b" * 64}} for role in coverage.ROLES}
        faults = ("commit-reply-lost", "same-id-reconciled")
        self.faults = set(faults)
        self.observation = {
            "format": 1, "platform": "docker", "source_revision": self.revision, "case": self.case,
            "configuration": self.config,
            "binaries": {role: binary["artifact"]["sha256"] for role, binary in self.binaries.items()},
            "groups": [{"history": history, "cells": 1, "voters": voters} for history in (GUEST_PRIMARY, GUEST_PEER)],
            "processes": [{"id": process, "disk": f"disk-{process}", "cgroup": f"cgroup-{process}",
                           "cpu_millis": 1000, "memory_bytes": 1024**3, "voter_sha256": "b" * 64}
                          for process in voters],
            "events": [{"sequence": seq, "kind": kind, "subjects": [identity], "guest_sql_child": dict(proof)}
                       for seq, kind in enumerate(faults, 1)],
        }
        symbol = coverage.GUEST_SQL_SYMBOLS[self.entry]
        outcome = {"outcome": "committed", "result_sha256": proof["result_sha256"],
                   "state_sha256": "d" * 64, "error_code": None}
        self.ledger = {"records": [{"symbol": symbol, "identity": f"{identity}/{symbol}", "proof": "quorum",
                                    "expected": dict(outcome), "observed": dict(outcome), "duplicate_commits": 0}]}

    def check(self, observation, *, config=None, entry=None, ledger=None):
        config = self.config if config is None else config
        entry = self.entry if entry is None else entry
        ledger = self.ledger if ledger is None else ledger
        coverage.check_observations(observation, config, self.binaries, self.revision, self.case, self.faults,
                                    guest_sql_child=coverage.guest_sql_child_retry_profile(entry, "retry", config))
        coverage.check_sql_kv_reply_recovery(ledger, observation, {"id": entry}, "retry", config)

    def test_verifies_both_groups_in_each_quorum_profile(self):
        profiles = itertools.product(("javascript", "python"), ("managed", "unmanaged"),
                                     ("materialized", "extents"), (1, 2))
        for feature, namespace, image, occupancy in profiles:
            entry = f"{feature}-sql-binding"
            with self.subTest(feature=feature, namespace=namespace, image=image, occupancy=occupancy):
                config = {**self.config, "feature": feature, "namespace": namespace,
                          "image": image, "occupancy": occupancy}
                self.assertTrue(coverage.guest_sql_child_retry_profile(entry, "retry", config))
                observation = copy.deepcopy(self.observation)
                observation["configuration"] = config
                for group in observation["groups"]:
                    group["cells"] = occupancy
                symbol = coverage.GUEST_SQL_SYMBOLS[entry]
                identity, = observation["events"][0]["subjects"]
                row = {**self.ledger["records"][0], "symbol": symbol, "identity": f"{identity}/{symbol}"}
                ledger = {"records": [row]}
                self.check(observation, config=config, entry=entry, ledger=ledger)
                for group in observation["groups"]:
                    group["cells"] = 3 - occupancy
                    with self.assertRaisesRegex(coverage.CoverageError, "RF3 group/occupancy proof"):
                        self.check(observation, config=config, entry=entry, ledger=ledger)
                    group["cells"] = occupancy

    def test_refuses_profiles_outside_durable_sdk_retry(self):
        for change in ({"image": "invalid"}, {"namespace": "ordinary"}, {"minimum": "none"},
                       {"path": "native"}, {"feature": "python"}, {"occupancy": True}, {"occupancy": 3}):
            with self.subTest(change=change):
                self.assertFalse(coverage.guest_sql_child_retry_profile(self.entry, "retry", {**self.config, **change}))
        self.assertFalse(coverage.guest_sql_child_retry_profile(self.entry, "leader", self.config))

    def test_requires_the_exact_typed_child_witness_in_both_events(self):
        self.check(self.observation)
        for index in range(2):
            with self.subTest(index=index):
                observation = copy.deepcopy(self.observation)
                del observation["events"][index]["guest_sql_child"]
                with self.assertRaisesRegex(coverage.CoverageError, "Invalid fault event fields"):
                    self.check(observation)

    def test_refuses_the_wrong_origin_plan_or_durable_receipt(self):
        source = self.observation["events"][0]["guest_sql_child"]["source"]
        for field, value in (("target", source), ("source", "e" * 64), ("sequence", True), ("sequence", 2),
                             ("client", "9" * 32), ("plan_sha256", "f" * 64), ("result_sha256", "e" * 64)):
            with self.subTest(field=field, value=value):
                observation = copy.deepcopy(self.observation)
                observation["events"][1]["guest_sql_child"][field] = value
                with self.assertRaisesRegex(coverage.CoverageError, "Invalid guest SQL|do not match"):
                    self.check(observation)

    def test_refuses_ledger_not_witnessing_the_same_named_child_result(self):
        row, = self.ledger["records"]
        row["observed"]["result_sha256"] = "e" * 64
        with self.assertRaisesRegex(coverage.CoverageError, "exact durable result"):
            self.check(self.observation)
        row["observed"]["result_sha256"] = row["expected"]["result_sha256"]
        row["proof"] = "none"
        with self.assertRaisesRegex(coverage.CoverageError, "exact durable result"):
            self.check(self.observation)

    def s3_report(self):
        config = {**self.config, "minimum": "s3"}
        observation = copy.deepcopy(self.observation)
        observation["configuration"] = config
        voters = [process["id"] for process in observation["processes"]]
        for event in observation["events"]:
            proof = event["guest_sql_child"]
            proof["s3"] = guest_s3_child_witness(proof, voters, config, named=False)
        ledger = {"records": [{**self.ledger["records"][0], "proof": "s3"}]}
        return config, observation, ledger

    def test_s3_recovers_exact_sql_receipt_from_the_same_or_a_later_cut(self):
        config, observation, ledger = self.s3_report()
        self.check(observation, config=config, ledger=ledger)
        for event in observation["events"]:
            s3 = event["guest_sql_child"]["s3"]
            s3["receipt"].update(archive_index=6, manifest_sha256=[10] * 32)
            s3["restored"].update(index=7, manifest_sha256=[11] * 32)
        self.check(observation, config=config, ledger=ledger)

    def test_s3_rejects_invalid_child_archive_metadata_in_both_events(self):
        changes = (
            ("restored", "slot", 0), ("restored", "history", GUEST_PRIMARY),
            ("restored", "cell", "__SQLDatabase:" + "9" * 64),
            ("restored", "cell_incarnation", "4" * 32),
            ("restored", "cells", 2), ("restored", "sequence", True),
            ("restored", "result_sha256", "b" * 64),
            ("restored", "request_sha256", [10] * 32), ("restored", "index", 4),
            ("restored", "manifest_sha256", [10] * 32),
            ("restored", "cell_proposal", [10] * 16), ("restored", "term", 4),
            ("receipt", "covered_index", 6), ("receipt", "request_sha256", [10] * 32),
            ("drop", "cell_sequence", True), ("drop", "membership_revision", 2**64),
        )
        for stage, field, value in changes:
            with self.subTest(stage=stage, field=field, value=value):
                config, observation, ledger = self.s3_report()
                for event in observation["events"]:
                    event["guest_sql_child"]["s3"][stage][field] = value
                with self.assertRaisesRegex(coverage.CoverageError, "Guest S3|Invalid guest S3"):
                    self.check(observation, config=config, ledger=ledger)

    def test_s3_rejects_a_receipt_token_not_authenticated_by_the_origin(self):
        config, observation, ledger = self.s3_report()
        for event in observation["events"]:
            event["guest_sql_child"]["s3"]["origin_token_sha256"] = [11] * 32
        with self.assertRaisesRegex(coverage.CoverageError, "origin did not authenticate"):
            self.check(observation, config=config, ledger=ledger)

    def test_s3_only_evidence_is_required_and_rejected_at_quorum(self):
        config, observation, ledger = self.s3_report()
        observation["configuration"] = self.config
        with self.assertRaisesRegex(coverage.CoverageError, "Invalid guest SQL child reply witness fields"):
            self.check(observation)
        observation["configuration"] = config
        del observation["events"][1]["guest_sql_child"]["s3"]
        with self.assertRaisesRegex(coverage.CoverageError, "Invalid guest SQL child reply witness fields"):
            self.check(observation, config=config, ledger=ledger)

    def test_refuses_an_extra_ledger_row(self):
        row, = self.ledger["records"]
        self.ledger["records"].append({**row, "identity": "another-operation"})
        with self.assertRaisesRegex(coverage.CoverageError, "exact durable result"):
            self.check(self.observation)


class GuestNamedChildRetryTests(unittest.TestCase):
    def setUp(self):
        self.entry = "javascript-named-cell-bindings"
        baseline = GuestSqlChildRetryTests()
        baseline.setUp()
        self.binaries, self.revision, self.config = baseline.binaries, baseline.revision, baseline.config
        self.case = "primitives_http_rpc_and_cross_cell_effects"
        self.observation = {**baseline.observation, "case": self.case}
        self.processes = [process["id"] for process in self.observation["processes"]]
        self.events, self.records = guest_named_child_rows(self.entry, self.processes)
        self.observation["events"] = self.events

    def check(self, observation, records):
        coverage.check_observations(observation, self.config, self.binaries, self.revision, self.case,
                                    {"commit-reply-lost", "same-id-reconciled"}, guest_named_child=True)
        coverage.check_guest_named_child_retry({"records": records}, observation,
                                               {"id": self.entry}, "retry", self.config)

    def test_s3_named_fetch_requires_matching_archive_evidence_for_each_child(self):
        self.config = {**self.config, "minimum": "s3"}
        observation = copy.deepcopy(self.observation)
        observation["configuration"] = self.config
        observation["events"], records = guest_named_child_rows(self.entry, self.processes, self.config)
        self.check(observation, records)
        observation["events"][1]["guest_named_child"]["s3"] = copy.deepcopy(
            observation["events"][3]["guest_named_child"]["s3"])
        with self.assertRaisesRegex(coverage.CoverageError, "Original guest named child"):
            self.check(observation, records)

    def test_verifies_the_quorum_profiles_for_both_features(self):
        profiles = itertools.product(("javascript", "python"), ("managed", "unmanaged"),
                                     ("materialized", "extents"), (1, 2))
        for feature, namespace, image, occupancy in profiles:
            entry = f"{feature}-named-cell-bindings"
            with self.subTest(feature=feature, namespace=namespace, image=image, occupancy=occupancy):
                config = {**self.config, "feature": feature, "namespace": namespace,
                          "image": image, "occupancy": occupancy}
                self.assertTrue(coverage.guest_named_child_retry_profile(entry, "retry", config))
                observation = copy.deepcopy(self.observation)
                observation["configuration"] = config
                for group in observation["groups"]:
                    group["cells"] = occupancy
                observation["events"], records = guest_named_child_rows(entry, self.processes)
                coverage.check_observations(
                    observation, config, self.binaries, self.revision, self.case,
                    {"commit-reply-lost", "same-id-reconciled"}, guest_named_child=True,
                )
                coverage.check_guest_named_child_retry({"records": records}, observation,
                                                       {"id": entry}, "retry", config)
                observation["groups"][1]["cells"] = 3 - occupancy
                with self.assertRaisesRegex(coverage.CoverageError, "RF3 group/occupancy proof"):
                    coverage.check_observations(
                        observation, config, self.binaries, self.revision, self.case,
                        {"commit-reply-lost", "same-id-reconciled"}, guest_named_child=True,
                    )

    def test_keeps_other_named_profiles_outside_the_child_verifier(self):
        profile = {**self.config, "image": "extents", "occupancy": 2}
        for change in ({"namespace": "ordinary"}, {"minimum": "none"}, {"path": "native"},
                       {"feature": "python"}, {"occupancy": True}):
            with self.subTest(change=change):
                self.assertFalse(coverage.guest_named_child_retry_profile(self.entry, "retry", {**profile, **change}))
        self.assertFalse(coverage.guest_named_child_retry_profile(self.entry, "leader", profile))

    def test_requires_both_independently_observed_receipts(self):
        self.check(self.observation, self.records)
        for change in ("missing", "reordered", "wrong-symbol", "wrong-hash", "wrong-observer", "wrong-term",
                       "wrong-sequence", "reused-plan", "split-lane"):
            with self.subTest(change=change):
                observation = copy.deepcopy(self.observation)
                events = observation["events"]
                if change == "missing":
                    del events[3]["guest_named_child"]
                elif change == "reordered":
                    events[1], events[2] = events[2], events[1]
                    for index, event in enumerate(events, 1):
                        event["sequence"] = index
                elif change == "wrong-symbol":
                    for event in events[2:]:
                        event["subjects"][1] = events[0]["subjects"][1]
                elif change == "wrong-hash":
                    events[3]["guest_named_child"]["result_sha256"] = "d" * 64
                elif change == "wrong-observer":
                    events[3]["guest_named_child"]["observer"] = self.processes[1]
                elif change == "wrong-term":
                    events[3]["guest_named_child"]["source_term"] = True
                elif change == "wrong-sequence":
                    events[3]["guest_named_child"]["sequence"] = 1
                elif change == "reused-plan":
                    for event in events[2:]:
                        event["guest_named_child"]["plan_sha256"] = events[0]["guest_named_child"]["plan_sha256"]
                else:
                    for event in events[2:]:
                        client = "52434231" + "b" * 24
                        event["guest_named_child"]["client"] = client
                        event["subjects"][0] = f"named-child/{client}/2"
                records = copy.deepcopy(self.records)
                if change == "split-lane":
                    records[1]["identity"] = events[2]["subjects"][0]
                with self.assertRaisesRegex(coverage.CoverageError, "named|fault event"):
                    self.check(observation, records)

    def test_requires_a_single_durable_effect_and_final_state_per_symbol(self):
        for field, value in (("state_sha256", "e" * 64), ("result_sha256", "d" * 64), ("outcome", "observed")):
            with self.subTest(field=field):
                records = copy.deepcopy(self.records)
                records[1]["expected"][field] = records[1]["observed"][field] = value
                with self.assertRaisesRegex(coverage.CoverageError, "durable result and final peer state"):
                    self.check(self.observation, records)
        records = copy.deepcopy(self.records)
        records[0]["duplicate_commits"] = 1
        with self.assertRaisesRegex(coverage.CoverageError, "durable result and final peer state"):
            self.check(self.observation, records)


class GuestQueueRetryTests(unittest.TestCase):
    LOST = ("events", 0, "guest_queue")
    RECONCILED = ("events", 1, "guest_queue")
    SETTLED = ("events", 1, "guest_queue", "settlement")
    REMOVE = object()

    def setUp(self):
        baseline = GuestSqlChildRetryTests()
        baseline.setUp()
        self.binaries, self.revision = baseline.binaries, baseline.revision
        self.config = {**baseline.config, "feature": "python", "occupancy": 2}
        self.case = "primitives_queue_leases_ack_retry_and_dead_letter"
        self.entry = {"id": "python-queue", "language": "python", "native_entry": "queue",
                      "symbols": list(coverage.GUEST_QUEUE_SYMBOLS["python"])}
        self.voters = [process["id"] for process in baseline.observation["processes"]]
        self.baseline = baseline.observation
        self.valid = self.report(self.config)

    def report(self, config):
        observation = copy.deepcopy(self.baseline)
        observation.update(case=self.case, configuration=config, groups=[
            {"history": f"{name}/{index:032x}/{index:032x}", "cells": config["occupancy"], "voters": self.voters}
            for index, name in enumerate(("probe", "queue", "dlq"), 1)])
        observation["events"], records = guest_queue_rows(self.entry["language"], self.voters, config)
        return {"observation": observation, "records": records}

    def check(self, report, config=None):
        config = self.config if config is None else config
        observation = report["observation"]
        coverage.check_observations(observation, config, self.binaries, self.revision, self.case,
                                    {"commit-reply-lost", "same-id-reconciled"},
                                    guest_queue=coverage.guest_queue_retry_profile(self.entry, "retry", config))
        coverage.check_queue_groups(observation, self.entry, "retry", config)
        coverage.check_guest_queue_retry({"records": report["records"]}, observation, self.entry, "retry", config)

    def refuse(self, changes, pattern, config=None):
        """Apply each (path, value) to a copy of the report; the copy must be refused with `pattern`."""
        for path, value in changes:
            report = copy.deepcopy(self.valid)
            *parents, last = ("observation",) + path if path[0] == "events" else path
            target = report
            for key in parents:
                target = target[key]
            if value is self.REMOVE:
                del target[last]
            else:
                target[last] = value
            with self.subTest(path=path, value=value), self.assertRaisesRegex(coverage.CoverageError, pattern):
                self.check(report, config)

    def test_verifies_each_language_and_durable_retry_profile(self):
        profiles = itertools.product(("javascript", "python"), ("managed", "unmanaged"),
                                     ("materialized", "extents"), ("quorum", "s3"), (1, 2))
        for language, namespace, image, minimum, occupancy in profiles:
            with self.subTest(language=language, namespace=namespace, image=image, minimum=minimum,
                              occupancy=occupancy):
                self.entry = {"id": f"{language}-queue", "language": language, "native_entry": "queue",
                              "symbols": list(coverage.GUEST_QUEUE_SYMBOLS[language])}
                config = {**self.config, "feature": language, "namespace": namespace, "image": image,
                          "minimum": minimum, "occupancy": occupancy}
                self.assertTrue(coverage.guest_queue_retry_profile(self.entry, "retry", config))
                self.check(self.report(config), config)

    def test_keeps_other_profiles_and_the_native_entry_outside_the_guest_verifier(self):
        for change in ({"path": "native"}, {"provider": "rustfs"}, {"feature": "javascript"},
                       {"namespace": "ordinary"}, {"minimum": "none"}, {"occupancy": True}, {"occupancy": 3}):
            with self.subTest(change=change):
                self.assertFalse(coverage.guest_queue_retry_profile(self.entry, "retry", {**self.config, **change}))
        self.assertFalse(coverage.guest_queue_retry_profile(self.entry, "leader", self.config))
        native = {"id": "queue", "symbols": []}
        self.assertFalse(coverage.guest_queue_retry_profile(native, "retry", {**self.config, "feature": "native"}))

    def test_refuses_a_missing_or_altered_send_receipt(self):
        lost, reconciled = self.LOST, self.RECONCILED
        receipt = lost + ("receipt",)
        self.refuse([(lost, self.REMOVE)], "Invalid fault event fields")
        self.refuse([(lost + ("settlement",), {})], "reply witness fields")
        self.refuse([(reconciled + ("settlement",), self.REMOVE)], "reconciliation fields")
        self.refuse([(receipt + ("reply", "metrics"), 1)], "send reply fields")
        self.refuse([(receipt + ("client",), "9" * 32), (receipt + ("sequence",), True), (receipt + ("sequence",), 2),
                     (receipt + ("minimum",), "s3"), (receipt + ("result_sha256",), "0" * 64),
                     (receipt + ("source_incarnation",), "1" * 31), (receipt + ("reply", "backlogCount"), 2),
                     (receipt + ("reply", "backlogCount"), True), (receipt + ("reply", "backlogBytes"), 31),
                     (receipt + ("reply", "oldestMessageTimestamp"), 0)], "Invalid guest Queue send receipt")
        self.refuse([(reconciled + ("receipt", "result_sha256"), "f" * 64), (reconciled + ("observer",), self.voters[1]),
                     (reconciled + ("observer",), "f" * 64)], "Two voters must read")
        other = f"queue-send/52434231{'b' * 24}/1"
        report = copy.deepcopy(self.valid)
        for event in report["observation"]["events"]:
            event["subjects"] = [other]
        with self.assertRaisesRegex(coverage.CoverageError, "must name the original send"):
            self.check(report)

    def test_refuses_deliveries_outside_the_settlement_plan(self):
        source = self.SETTLED + ("deliveries", "primitive-guest-q0")
        batches = self.valid["observation"]["events"][1]["guest_queue"]["settlement"]["deliveries"][
            "primitive-guest-q0"]
        dead = batches[0][1]["message"]
        self.refuse([(source + (3,), self.REMOVE), (source + (2, 1), self.REMOVE)], "batches differ")
        # The filler follows the committed retry, so the retried message leads their batch.
        self.refuse([(source + (1, 0, "attempts"), 3), (source + (0, 1, "decision"), "ack"),
                     (source + (1, 0, "message"), "other"), (source + (1, 0, "timestamp_ms"), 1),
                     (source + (1,), batches[1][::-1])],
                    "delivery differs from its plan or changed its message identity")
        self.refuse([(source + (0, 0, "message"), dead)], "reuse a message ID")
        self.refuse([(source + (0, 0, "lease"), 1)], "Invalid guest Queue delivery fields")
        self.refuse([(self.SETTLED + ("deliveries", "primitive-guest-q1"), self.REMOVE)], "deliveries fields")

    def test_refuses_dead_letters_without_their_original_identity_payload_or_provenance(self):
        letters = self.SETTLED + ("queues", "primitive-dlq0")
        self.refuse([(self.SETTLED + ("queues", "primitive-guest-q0"), [{}])], "kept a settled message")
        letter = self.valid["observation"]["events"][1]["guest_queue"]["settlement"]["queues"]["primitive-dlq0"][0]
        self.refuse([(letters, []), (letters, [letter, {**letter, "id": "other"}])], "dead-lettered other messages")
        self.refuse([(letters + (0, "id"), "other"), (letters + (0, "bodyBase64"), "e30="),
                     (letters + (0, "size"), 31), (letters + (0, "attempts"), False),
                     (letters + (0, "transferTarget"), "primitive-dlq1"), (letters + (0, "deadLetterSource"), self.REMOVE),
                     (letters + (0, "provenance", "sourceQueue"), "primitive-guest-q1"),
                     (letters + (0, "provenance", "transferId"), ""),
                     (self.SETTLED + ("queues", "primitive-dlq1", 1, "provenance", "transferId"), "transfer/neighbor-a")],
                    "lost its original identity, payload or provenance")
        self.refuse([(self.SETTLED + ("queues", "primitive-dlq2"), [])], "broker peeks fields")
        single = {**self.config, "occupancy": 1}
        report = self.report(single)
        report["observation"]["events"][1]["guest_queue"]["settlement"]["queues"]["primitive-guest-q1"] = []
        with self.assertRaisesRegex(coverage.CoverageError, "created the neighbor queues"):
            self.check(report, single)

    def test_refuses_settlement_records_without_the_filler_acknowledgement(self):
        for language in ("javascript", "python"):
            self.entry = {"id": f"{language}-queue", "language": language, "native_entry": "queue",
                          "symbols": list(coverage.GUEST_QUEUE_SYMBOLS[language])}
            config = {**self.config, "feature": language}
            report = self.report(config)
            settled = list(itertools.chain(*report["observation"]["events"][1]["guest_queue"]["settlement"][
                "deliveries"]["primitive-guest-q0"]))
            for index, row in enumerate(report["records"]):
                decisions = coverage.GUEST_QUEUE_SYMBOLS[language][row["symbol"]]
                if "ack" not in decisions:
                    continue
                selected = [delivery for delivery in settled
                            if delivery["decision"] in decisions and delivery["id"] != "filler"]
                changed = copy.deepcopy(report)
                for outcome in ("expected", "observed"):
                    changed["records"][index][outcome]["result_sha256"] = coverage.sha(coverage.compact_json(selected))
                with self.subTest(symbol=row["symbol"]), self.assertRaisesRegex(coverage.CoverageError, "does not bind"):
                    self.check(changed, config)

    def test_refuses_ledger_records_unbound_to_the_receipt_or_settlement(self):
        self.refuse([(("records", 0, "observed", "result_sha256"), "f" * 64), (("records", 0, "proof"), "none"),
                     (("records", 1, "expected", "state_sha256"), "f" * 64), (("records", 1, "proof"), "quorum"),
                     (("records", 4, "identity"), "queue-settlement/primitive-guest-q1/cellule.Batch.ack_all")],
                    "does not bind")
        self.refuse([(("records", 4), self.REMOVE)], "record each public symbol once")

    def test_shares_the_native_queue_group_and_voter_checks(self):
        groups = ("observation", "groups")
        self.refuse([(groups + (2,), self.REMOVE)], "separate probe, source and dead-letter histories")
        report = copy.deepcopy(self.valid)
        extra = dict(report["observation"]["processes"][0], id="f" * 64, disk="disk-extra", cgroup="cgroup-extra")
        report["observation"]["processes"].append(extra)
        report["observation"]["groups"][1]["voters"] = [*self.voters[:2], extra["id"]]
        with self.assertRaisesRegex(coverage.CoverageError, "every group on the same three voters"):
            self.check(report)


class GuestArchiveRetryTests(unittest.TestCase):
    def setUp(self):
        self.entry = coverage.PYTHON_STORAGE_ENTRY
        self.config = {"backend": "cell-group-raft", "feature": "python", "image": "materialized",
                       "namespace": "unmanaged", "minimum": "s3", "occupancy": 1, "path": "sdk", "provider": "none"}
        self.revision = "a" * 40
        self.case = "primitives_storage_sql_kv_atomicity"
        voters = [f"{index:064x}" for index in range(1, 4)]
        self.binaries = {role: {"artifact": {"sha256": "b" * 64}} for role in coverage.ROLES}
        self.faults = {"commit-reply-lost", "same-id-reconciled"}
        self.observation = {
            "format": 1, "platform": "docker", "source_revision": self.revision, "case": self.case,
            "configuration": self.config,
            "binaries": {role: binary["artifact"]["sha256"] for role, binary in self.binaries.items()},
            "groups": [{"history": history, "cells": 1, "voters": voters} for history in (GUEST_PRIMARY, GUEST_PEER)],
            "processes": [{"id": process, "disk": f"disk-{process}", "cgroup": f"cgroup-{process}",
                           "cpu_millis": 1000, "memory_bytes": 1024**3, "voter_sha256": "b" * 64}
                          for process in voters],
            "events": [{"sequence": seq, "kind": kind, "subjects": ["cells/one/original"],
                        "guest_archive": guest_archive_cut(stage, voters, slot, count, writes, self.config)}
                       for seq, kind, stage, slot, count, writes in (
                           (1, "commit-reply-lost", "original", 2, 2, 1),
                           (2, "same-id-reconciled", "later", 1, 6, 2))],
        }
        self.ledger = {"records": []}
        for name, operation, count, writes in (("apply", "original", 2, 1), ("sync", "original", 2, 1),
                                               ("put_json", "original", 2, 1), ("delete", "next", 6, 2)):
            symbol = f"cellule.Storage.{name}"
            self.ledger["records"].append({"symbol": symbol, "proof": "s3", "identity": f"cells/one/{operation}/{symbol}",
                                           "observed": {"outcome": "committed", "result_sha256": guest_result(count, writes)}})

    def check(self, observation):
        archive = coverage.guest_archive_retry_profile(self.entry, "retry", self.config)
        coverage.check_observations(observation, self.config, self.binaries, self.revision, self.case, self.faults,
                                    guest_archive=archive)
        coverage.check_sql_kv_reply_recovery(self.ledger, observation, {"id": self.entry},
                                            "retry", self.config)

    def test_managed_s3_requires_both_exact_cuts(self):
        self.config.update(namespace="managed", image="extents", occupancy=2)
        for group in self.observation["groups"]:
            group["cells"] = 2
        for event in self.observation["events"]:
            event["guest_archive"]["cut"].update(image="extents", cells=2)
        self.check(self.observation)

        for event in self.observation["events"]:
            with self.subTest(event=event["kind"]):
                cut = event.pop("guest_archive")
                with self.assertRaisesRegex(coverage.CoverageError, "Invalid fault event fields"):
                    self.check(self.observation)
                event["guest_archive"] = cut

    def test_archive_cuts_bind_both_public_write_results(self):
        self.check(self.observation)
        self.ledger["records"][-1]["observed"]["result_sha256"] = guest_result(2, 1)
        with self.assertRaisesRegex(coverage.CoverageError, "matching public delete result"):
            self.check(self.observation)

    def test_javascript_requires_apply_and_sync_from_both_cuts(self):
        self.entry = coverage.NODE_STORAGE_ENTRY
        self.config["feature"] = "javascript"
        self.ledger["records"] = [
            {"symbol": symbol, "proof": "s3", "identity": f"cells/one/{operation}/{symbol}",
             "observed": {"outcome": "committed", "result_sha256": guest_result(count, writes)}}
            for operation, count, writes in (("original", 2, 1), ("next", 6, 2))
            for symbol in ("@cellule/sdk::Context.storage.apply", "@cellule/sdk::Context.storage.sync")
        ]
        self.check(self.observation)
        for row in self.ledger["records"][2:]:
            with self.subTest(symbol=row["symbol"]):
                outcome = row["observed"]
                rightful_digest = outcome["result_sha256"]
                outcome["result_sha256"] = guest_result(2, 1)
                with self.assertRaisesRegex(coverage.CoverageError, "matching public (apply|sync) result"):
                    self.check(self.observation)
                outcome["result_sha256"] = rightful_digest
        self.ledger["records"].pop()
        with self.assertRaisesRegex(coverage.CoverageError, "matching public sync result"):
            self.check(self.observation)

    def test_refuses_duplicate_wrong_and_mislabeled_cuts(self):
        original = self.observation["events"][0]["guest_archive"]
        for field, value, error in (
                ("cut_sha256", original["cut"]["cut_sha256"], "distinct and ordered"),
                ("index", original["cut"]["index"], "distinct and ordered"),
                ("cell", f"StorageProbe:{'b' * 64}", "same named cell"),
                ("group", "6" * 32, "selected physical history"),
                ("image", "extents", "wrong stage, deployment or logical state"),
                ("stage", "original", "wrong stage, deployment or logical state")):
            with self.subTest(field=field):
                observation = copy.deepcopy(self.observation)
                observation["events"][1]["guest_archive"]["cut"][field] = value
                with self.assertRaisesRegex(coverage.CoverageError, error):
                    self.check(observation)
        observation = copy.deepcopy(self.observation)
        later = observation["events"][1]["guest_archive"]
        later["cut"]["slot"] = original["cut"]["slot"]
        later["observer"] = original["observer"]
        with self.assertRaisesRegex(coverage.CoverageError, "independently observed voters"):
            self.check(observation)
        del observation["events"][1]["guest_archive"]
        with self.assertRaisesRegex(coverage.CoverageError, "Invalid fault event fields"):
            self.check(observation)


class CoverageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix="cellule-primitive-coverage-")
        cls.addClassCleanup(cls.temp.cleanup)
        cls.root = Path(cls.temp.name)
        cls.revision = "a" * 40
        package = coverage.ROOT / coverage.PACKAGE
        tasks = json.loads((package / "tasks.json").read_bytes())
        task = next(task for task in tasks["tasks"] if task["id"] == "CG-17")
        cls.tasks = cls.encode(tasks)
        cls.cases = {case["name"] for case in task["test_cases"]}
        cls.contracts = {name: (package / name).read_bytes() for name in coverage.CONTRACTS}
        # The synthetic fixture exercises all current cases without changing the source inventory.
        cls.inventory = json.loads(cls.contracts["primitive-inventory.json"])
        cls.inventory["status"] = "reviewed"
        cls.inventory["unclassified"] = []
        cls.contracts["primitive-inventory.json"] = cls.encode(cls.inventory)
        cls.inputs = [{"path": path, "sha256": digest} for path, digest in cls.inventory["sdk_roots"].items()]
        cls.guest_files = {name: source.encode() for name, source in coverage.NODE_STORAGE_FILES.items()}
        cls.inputs.extend({"path": source, "sha256": coverage.sha(cls.guest_files[name])}
                          for name, source in coverage.NODE_STORAGE_FILES.items())
        descriptor = {"handlers": {}, "distributions": []}
        cls.python_files = {"app.py": b"# simulated application\n", "schema.sql": b"-- simulated schema\n",
                            "python_descriptor.json": cls.encode(descriptor)}
        cls.inputs.extend({"path": source, "sha256": coverage.sha(cls.python_files[name])}
                          for name, source in coverage.PYTHON_STORAGE_INPUTS.items())
        cls.python_files["python-inventory.json"] = cls.encode({
            "format": 1, "version": "3.14.5", "target": "aarch64-unknown-linux-gnu",
            "soabi": "cpython-314-aarch64-linux-gnu", "home": "/usr/local",
            "executable": "/usr/local/bin/python3.14", "module_paths": [],
            "source": {"filename": "app.py", "sha256": coverage.sha(cls.python_files["app.py"]),
                       "descriptor": descriptor["handlers"], "distributions": descriptor["distributions"]},
            "files": {"python-runtime": "a" * 64}, "prerequisites": {"native-host": "b" * 64},
        })
        packages = {
            "javascript-application": coverage.pack_node_storage(cls.guest_files),
            "python-application": coverage.pack_storage(cls.python_files, coverage.PYTHON_STORAGE_FILES, "CPython"),
        }
        cls.expected = dict(coverage.cells(cls.inventory))
        cls.binaries = {}
        for feature in coverage.FEATURES:
            cls.binaries[feature] = {}
            for role in ("application", "voter", "cli", "test"):
                ident = f"{feature}-{role}"
                data = packages.get(ident, f"synthetic {feature} {role}".encode())
                cls.binaries[feature][role] = {
                    "id": ident, "role": role, "source_revision": cls.revision, "feature": feature,
                    "artifact": cls.put(f"bin/{ident}", data),
                }
        for feature, sources in coverage.CELL_QUEUE_APPS.items():
            ident = f"{feature}-cell-queue"
            # Use the same synthetic SDK bytes as the Node storage package.
            files = {name: path.encode() for name, path in sources.items()}
            cls.inputs.extend({"path": path, "sha256": coverage.sha(files[name])}
                              for name, path in sources.items() if path not in coverage.NODE_STORAGE_FILES.values())
            package = coverage.pack_storage(files, list(sources), feature)
            cls.binaries[ident] = {"application": {
                "id": ident, "role": "application", "source_revision": cls.revision, "feature": feature,
                "artifact": cls.put(f"bin/{ident}", package),
            }}
        cls.test_sha = cls.binaries["native"]["test"]["artifact"]["sha256"]
        cls.runs = []
        cls.payload = cls.put("payload.bin", b"known restored bytes")
        cls.metadata = cls.put("metadata.json", b'{"content-type":"text/plain"}')
        for index, (cell, (entry, scenario, case, config, faults)) in enumerate(cls.expected.items()):
            binaries = cls.binaries[config["feature"]]
            if entry["id"] == "cell-queue" and config["feature"] in coverage.CELL_QUEUE_APPS:
                binaries = {**binaries, **cls.binaries[config["feature"] + "-cell-queue"]}
            process_ids = [f"{n:064x}" for n in range(1, 5 if scenario == "leader" else 6)]
            range_b_voters = process_ids[:3] if scenario == "leader" else process_ids[2:]
            guest_archive = coverage.guest_archive_retry_profile(entry["id"], scenario, config)
            guest_sql = coverage.guest_sql_child_retry_profile(entry["id"], scenario, config)
            guest_named = coverage.guest_named_child_retry_profile(entry["id"], scenario, config)
            guest_queue = coverage.guest_queue_retry_profile(entry, scenario, config)
            raft = config["backend"] == "cell-group-raft"
            header = {"format": 1, "source_revision": cls.revision, "case": case, "configuration": config}
            observations = {
                **header, "platform": "docker",
                "binaries": {role: binary["artifact"]["sha256"] for role, binary in binaries.items()},
                "groups": [{"history": "range-a/initial", "voters": process_ids[:3], "cells": config["occupancy"]},
                           {"history": "range-b/initial", "voters": range_b_voters, "cells": config["occupancy"]}]
                if raft else [],
                "processes": [{"id": ident, "disk": f"disk-{ident}", "cgroup": f"cgroup-{ident}",
                               "cpu_millis": 1000, "memory_bytes": 3 * 1024**3,
                               "voter_sha256": binaries["voter"]["artifact"]["sha256"]}
                              for ident in process_ids] if raft else [],
                "events": [{"sequence": number, "kind": kind, "subjects": {
                    "voter-replaced": [process_ids[0], process_ids[3]],
                    "retained-restart": [process_ids[3]],
                }.get(kind, process_ids)} for number, kind in enumerate(fault_kinds(faults), 1)],
            }
            if scenario == "clock":
                for event in observations["events"]:
                    if event["kind"] in coverage.CLOCK_DIRECTIONS:
                        event["subjects"] = process_ids[:1]
                        event["clock"] = clock_cut(0, -200) if event["kind"] == "clock-backward" else clock_cut(-200, 0)
            if guest_archive or guest_sql or guest_named:
                observations["processes"] = observations["processes"][:3]
                for group, history in zip(observations["groups"], (GUEST_PRIMARY, GUEST_PEER), strict=True):
                    group["history"] = history
                    group["voters"] = process_ids[:3]
            if guest_queue:
                observations["processes"] = observations["processes"][:3]
            queue = entry.get("native_entry", entry["id"]) == "queue" and raft
            if queue and scenario in {"retry", "clock"}:
                observations["groups"] = [
                    {"history": f"{name}/group-{index}/initial", "voters": process_ids[:3],
                     "cells": config["occupancy"]}
                    for index, name in enumerate(("probe", "queue", "dlq"))
                ]
            event_retry = entry["id"] in coverage.EVENT_REPLAYS and scenario == "retry" and raft
            if event_retry:
                observations["groups"] = [
                    {"history": f"{name}/group-{index}/initial", "voters": process_ids[:3],
                     "cells": config["occupancy"]}
                    for index, name in enumerate(("probe", "events", "catalog"))
                ]
            if "voter-replaced" in faults:
                for group in observations["groups"]:
                    group["voters"] = process_ids[:3]
                    group["replacement"] = replacement_cuts(group, process_ids[0], process_ids[3])
            records = []
            for number, symbol in enumerate(entry["symbols"]):
                error = entry["refusals"].get(symbol)
                durable = entry["state"] == "replicated" and number == 0 and error is None
                recorded = {"outcome": "refused" if error else "committed" if durable else "observed",
                            "result_sha256": "b" * 64, "state_sha256": "c" * 64, "error_code": error}
                records.append({"symbol": symbol, "identity": f"original-{index}-{number}",
                                "expected": recorded, "observed": recorded,
                                "proof": config["minimum"] if durable else "none", "duplicate_commits": 0})
            sql_child = guest_sql_child_witness(process_ids) if guest_sql else None
            if sql_child is not None and config["minimum"] == "s3":
                sql_child["s3"] = guest_s3_child_witness(sql_child, process_ids, config, named=False)
            replay = ((coverage.GUEST_SQL_SYMBOLS[entry["id"]], "committed") if guest_sql
                      else (coverage.EVENT_REPLAYS[entry["id"]], "committed") if event_retry
                      else coverage.sql_kv_reply_record(entry["id"], config["path"]))
            if replay and scenario in ("retry", "leader"):
                symbol, kind = replay
                if sql_child:
                    command = f"named-child/{sql_child['client']}/{sql_child['sequence']}"
                elif event_retry and entry["id"] in coverage.ACTIVITY_ENTRIES | {"cell-queue"}:
                    command = f"{index + 1:032x}:1"
                else:
                    command = "cells/one/original" if guest_archive else f"lost-write-{index}"
                recorded = {"outcome": kind, "result_sha256": guest_result(2, 1) if guest_archive else "a" * 64,
                            "state_sha256": "b" * 64, "error_code": None}
                records.append({"symbol": symbol, "identity": f"{command}/{symbol}",
                                "expected": recorded, "observed": recorded,
                                "proof": config["minimum"] if kind == "committed" else "none",
                                "duplicate_commits": 0})
                if (entry["id"], scenario) == (coverage.NODE_STORAGE_ENTRY, "retry"):
                    sync = "@cellule/sdk::Context.storage.sync"
                    records.append({**records[-1], "symbol": sync, "identity": f"{command}/{sync}"})
                    if guest_archive:
                        later = {**recorded, "result_sha256": guest_result(6, 2)}
                        for write_symbol in (symbol, sync):
                            records.append({**records[-1], "symbol": write_symbol,
                                            "identity": f"cells/one/next/{write_symbol}",
                                            "expected": later, "observed": later})
                if (entry["id"], scenario) == (coverage.PYTHON_STORAGE_ENTRY, "retry"):
                    later = "cells/one/next" if guest_archive else f"next-{index}"
                    for op, name in ((command, "sync"), (command, "put_json"), (later, "delete")):
                        extra = f"cellule.Storage.{name}"
                        row = {**records[-1], "symbol": extra, "identity": f"{op}/{extra}"}
                        if guest_archive and name == "delete":
                            outcome = {**row["observed"], "result_sha256": guest_result(6, 2)}
                            row.update(expected=outcome, observed=outcome)
                        records.append(row)
                ordered = [event for event in observations["events"]
                           if event["kind"] not in ("commit-reply-lost", "same-id-reconciled")]
                ordered.insert(0, {"kind": "commit-reply-lost", "subjects": [command]})
                ordered.append({"kind": "same-id-reconciled", "subjects": [command]})
                if guest_archive:
                    ordered[0]["guest_archive"] = guest_archive_cut("original", process_ids, 2, 2, 1, config)
                    ordered[-1]["guest_archive"] = guest_archive_cut("later", process_ids, 1, 6, 2, config)
                if sql_child:
                    ordered[0]["guest_sql_child"] = sql_child
                    ordered[-1]["guest_sql_child"] = sql_child
                    records = records[-1:]
                for sequence, event in enumerate(ordered, 1):
                    event["sequence"] = sequence
                observations["events"] = ordered
            if event_retry and entry["id"] in coverage.ACTIVITY_ENTRIES:
                records = activity_records(entry["symbols"], command, config)
            if event_retry and entry["id"] == "cell-queue":
                records = cell_queue_records(entry["symbols"], command, config)
            if event_retry and entry["id"] == "event-stream":
                events = observations["events"]
                events.append({"sequence": len(events) + 1, "kind": "successor-selected",
                               "subjects": process_ids[:3], "redeploy": successor_cut(process_ids[:3])})
                records.append(successor_record())
            if event_retry and entry["id"] == "outbox-inbox" and config["path"] == "sdk":
                append = f"52434231{'d' * 24}:4"
                ordered = observations["events"]
                ordered.insert(0, {"kind": "stream-append-reply-lost", "subjects": [append]})
                ordered.append({"kind": "stream-append-receipt-replayed", "subjects": [append]})
                for sequence, event in enumerate(ordered, 1):
                    event["sequence"] = sequence
                symbol = "cellule::sdk::Storage::emit"
                recorded = {"outcome": "committed", "result_sha256": "a" * 64, "state_sha256": "a" * 64,
                            "error_code": None}
                records.append({"symbol": symbol, "identity": f"{append}/{symbol}", "expected": recorded,
                                "observed": recorded, "proof": config["minimum"], "duplicate_commits": 0})
            if guest_named:
                observations["events"], records = guest_named_child_rows(entry["id"], process_ids[:3], config)
            if guest_queue:
                observations["events"], records = guest_queue_rows(entry["language"], process_ids[:3], config)
            if queue and scenario == "clock":
                delayed, lease = f"delayed-{index}", f"lease-{index}"
                clock_rows = [("clock-delay", delayed, "cellule::sdk::queue::Producer::send", b"1")]
                ordered = observations["events"]
                transfer = next(n for n, event in enumerate(ordered) if event["kind"] == "clock-leader-changed")
                complete = next(n for n, event in enumerate(ordered) if event["kind"] == "timer-recovered")
                ordered[transfer]["subjects"] = process_ids[:2]
                ordered[complete]["subjects"] = process_ids[1:2]
                ordered.insert(complete, {"kind": "queue-delayed-delivered", "subjects": [delayed]})
                if config["path"] == "sdk":
                    ordered.insert(complete + 1, {"kind": "queue-lease-recovered", "subjects": [lease]})
                    ordered.insert(transfer, {"kind": "queue-lease-observed", "subjects": [lease]})
                    clock_rows.append(("clock-lease", lease, "cellule::sdk::queue::Event::ack_all",
                                       b'{"attempts":2,"generation":2,"stale_refused":true}'))
                for sequence, event in enumerate(ordered, 1):
                    event["sequence"] = sequence
                for prefix, identity, symbol, state in clock_rows:
                    outcome = {"outcome": "observed", "result_sha256": coverage.sha(state),
                               "state_sha256": coverage.sha(state), "error_code": None}
                    records.append({"symbol": symbol, "identity": f"{prefix}/{identity}/{symbol}",
                                    "expected": outcome, "observed": outcome,
                                    "proof": "none", "duplicate_commits": 0})
            if (entry["id"], scenario, config["backend"]) == ("queue", "retry", "cell-group-raft"):
                ordered = observations["events"]
                members = ("ack-member", "retry-member")
                if config["path"] == "sdk":
                    for message in members:
                        ordered.append({"kind": "queue-crash-lease", "subjects": [message]})
                ordered.append({"kind": "leader-killed", "subjects": process_ids[:1]})
                if config["path"] == "sdk":
                    for member, action, result in zip(members, ("ack", "retry"), ("acknowledged", "dead-lettered")):
                        ordered.append({"kind": "queue-crash-recovered", "subjects": [member]})
                        symbol = f"cellule::sdk::queue::Message::{action}"
                        state = f'{{"attempts":2,"generation":2,"settlement":"{result}","stale_refused":true}}'.encode()
                        outcome = {"outcome": "observed", "result_sha256": coverage.sha(state),
                                   "state_sha256": coverage.sha(state), "error_code": None}
                        records.append({"symbol": symbol, "identity": f"crash-batch/{member}/{symbol}",
                                        "expected": outcome, "observed": outcome,
                                        "proof": "none", "duplicate_commits": 0})
                ordered.extend(({"kind": "queue-crash-successor", "subjects": process_ids[1:2]},
                                {"kind": "retained-restart", "subjects": process_ids[:1]}))
                for sequence, event in enumerate(ordered, 1):
                    event["sequence"] = sequence
            if (entry["id"], scenario, config["path"]) == ("sql-binding", "leader", "sdk"):
                parent = f"held-sql-parent-{index}"
                interrupted = {"outcome": "interrupted", "error_code": "Interrupted", "checkpoints": 2,
                               "result_sha256": coverage.sha(b""), "state_sha256": coverage.sha(b"1")}
                records.append({"symbol": "cellule::sdk::sql::PreparedStatement::run", "identity": parent,
                                "expected": interrupted, "observed": interrupted,
                                "proof": config["minimum"], "duplicate_commits": 0})
                ordered = observations["events"]
                kill = next(n for n, event in enumerate(ordered) if event["kind"] == "leader-killed")
                ordered.insert(kill, {"kind": "dependent-commit-observed", "subjects": [parent]})
                ordered.insert(kill + 2, {"kind": "parent-interrupted", "subjects": [parent]})
                for sequence, event in enumerate(ordered, 1):
                    event["sequence"] = sequence
            if (entry["id"], config["path"]) == ("kv-operator-revisions", "admin") and scenario in ("retry", "leader"):
                revision = f"cg1:{'a' * 64}:2"
                size = coverage.KV_OPERATOR_VALUE_BYTES
                cut = f"{revision}/{size}/{coverage.sha(b'v' * size)}"
                identity = f"kv-edit/{'a' * 64}/{'b' * 24}/1/{revision}"
                outcome = {"outcome": "committed", "result_sha256": "a" * 64,
                           "state_sha256": "b" * 64, "error_code": None}
                records = [row for row in records if row["symbol"] != "cellule::sdk::kv::EditIdentity"]
                records.append({"symbol": "cellule::sdk::kv::EditIdentity", "identity": identity,
                                "expected": outcome, "observed": outcome,
                                "proof": config["minimum"], "duplicate_commits": 0})
                ordered = observations["events"]
                if scenario == "retry":
                    ordered[:] = [
                        {"kind": "commit-reply-lost", "subjects": [identity]},
                        {"kind": "kv-edit-reply-lost", "subjects": [cut]},
                        {"kind": "kv-edit-receipt-replayed", "subjects": [cut]},
                        {"kind": "kv-edit-conflict-refused", "subjects": [identity]},
                        {"kind": "kv-revision-recovered", "subjects": [cut]},
                        {"kind": "same-id-reconciled", "subjects": [identity]},
                    ]
                else:
                    kill = next(n for n, event in enumerate(ordered) if event["kind"] == "leader-killed")
                    ordered.insert(kill, {"kind": "kv-edit-reply-lost", "subjects": [cut]})
                    ordered.append({"kind": "kv-edit-receipt-replayed", "subjects": [cut]})
                    ordered.append({"kind": "kv-revision-recovered", "subjects": [cut]})
                for sequence, event in enumerate(ordered, 1):
                    event["sequence"] = sequence
            if (entry["id"], scenario) == ("kv-binding", "leader"):
                records.extend(kv_readback_rows())
                events = observations["events"]
                events.append({"sequence": len(events) + 1, "kind": "kv-retained-readback",
                               "subjects": [process_ids[3]]})
            if (entry["id"], scenario, config["backend"]) == ("kv-binding", "clock", "cell-group-raft"):
                observations["groups"][1]["history"] = "kv/range-b/initial"
                observations["groups"][1]["voters"] = process_ids[:3]
                clock_events, clock_rows = kv_clock_fixture(
                    config["path"], process_ids[:3], observations["groups"][1]["history"])
                observations["events"] = clock_events
                records.extend(clock_rows)
            ledger = {**header, "records": records,
                      "payloads": [{"expected_sha256": cls.payload["sha256"], "restored": cls.payload}]
                      if entry["family"] in ("payload", "filesystem", "container") and scenario in ("archive", "disaster", "closure")
                      else []}
            if scenario in coverage.SCOPED_SCENARIOS:
                # Use operation IDs for business cuts, keeping container IDs for physical cuts.
                original = records[0]["identity"]
                rejected = {**records[0]["observed"], "outcome": "refused", "error_code": "Denied"}
                for event in observations["events"]:
                    kind = event["kind"]
                    if kind in ("leader-killed", "old-writers-fenced", "voter-disk-erased"):
                        continue
                    if kind.endswith("-refused"):
                        identity = f"{kind}-{index}"
                        records.append({**records[0], "identity": identity, "observed": rejected, "expected": rejected,
                                        "proof": "none"})
                    else:
                        identity = original
                    event["subjects"] = [identity]
                cuts = {event["kind"]: event for event in observations["events"]}
                for a, b in (("fallback-absent", "bounds-refused"), ("payload-missing", "admission-refused"),
                             ("transaction-held", "stale-settlement-refused"),
                             ("continuation-released", "stale-settlement-refused"),
                             ("intent-committed", "stale-result-refused")):
                    if a in cuts:
                        cuts[a]["subjects"] = cuts[b]["subjects"]
                if scenario == "closure":
                    ledger["payloads"][0].update(identity=original, payload_proof="s3",
                                                expected_metadata_sha256=cls.metadata["sha256"], metadata=cls.metadata)
            queue_restart = entry["id"] == "cell-queue" and scenario in ("redeploy", "due-work")
            if queue_restart:
                observations["processes"] = observations["processes"][:3]
                for group in observations["groups"]:
                    group["voters"] = process_ids[:3]
                for cut in observations["events"]:
                    if cut["kind"] in ("undeployed", "redeployed", "leader-killed"):
                        cut["subjects"] = process_ids[:1] if cut["kind"] == "leader-killed" else process_ids[:3]
            test = binaries["test"]["artifact"]["path"]
            events = [docker_event("container", "create", process_ids[0],
                                   **{coverage.ROLE_LABEL: "voter", coverage.EXECUTION_LABEL: "synthetic"})]
            clock_confirmation = None
            for event in observations["events"]:
                kind = event["kind"]
                if (entry["id"], scenario) == ("kv-binding", "clock"):
                    if kind in {"timer-recovered", "kv-ttl-rearmed"}:
                        clock_confirmation = event["sequence"]
                    elif kind in coverage.KV_TTL_READBACKS:
                        clock_confirmation = None
                if kind in coverage.CLOCK_DIRECTIONS:
                    events.append(clock_journal_event(event, clock_confirmation or event["sequence"]))
                elif kind in coverage.RUSTFS_RULES:
                    events.append(docker_event("container", coverage.RUSTFS_RULES[kind], "9" * 64,
                                               **{coverage.ROLE_LABEL: "rustfs"}))
                elif kind == "voter-replaced":
                    events.append(docker_event("container", "start", event["subjects"][1],
                                               **{coverage.SLOT_ROLE_LABEL: "standby"}))
                elif queue_restart and kind in ("undeployed", "redeployed"):
                    for subject in event["subjects"]:
                        events.append(docker_event("container", "die", subject, exitCode="0")
                                      if kind == "undeployed" else docker_event("container", "start", subject))
                elif kind in coverage.JOURNAL_RULES:
                    for subject in event["subjects"]:
                        for event_type, action, attribute, values in coverage.JOURNAL_RULES[kind][0]:
                            extras = {attribute: sorted(values)[0]} if values else {}
                            events.append(docker_event(event_type, action, subject, **extras))
            run = {"cell": cell, "case": case, "configuration": config,
                   "binaries": {role: binary["id"] for role, binary in binaries.items()},
                   "command": {"argv": [test, case, "--exact", "--test-threads=1", "--nocapture"], "exit_code": 0},
                   "observations": cls.put(f"observations/{index}.json", cls.encode(observations)),
                   "journal": cls.put(f"journals/{index}.jsonl", ("\n".join(events) + "\n").encode()),
                   "ledger": cls.put(f"ledgers/{index}.json", cls.encode(ledger))}
            run["command"]["output"] = cls.put(f"logs/{index}.log", cls.pass_log(run))
            cls.runs.append(run)

    @staticmethod
    def encode(value):
        return json.dumps(value, separators=(",", ":")).encode()

    @classmethod
    def pass_log(cls, run):
        marker = cls.encode({"cell": run["cell"], "source_revision": cls.revision,
                             "configuration": run["configuration"], "observations_sha256": run["observations"]["sha256"],
                             "ledger_sha256": run["ledger"]["sha256"]})
        return (f"\nrunning 1 test\ntest {run['case']} ... cellule_primitive_evidence ".encode() + marker
                + b"\nok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 31 filtered out; finished in 1.00s\n")

    @classmethod
    def put(cls, name, data):
        path = cls.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return {"path": name, "sha256": coverage.sha(data)}

    def report(self):
        return {"format": 1, "status": "acceptance", "source_revision": self.revision,
                "source_inputs_sha256": coverage.source_digest(self.inputs),
                "contracts": {name: coverage.sha(data) for name, data in self.contracts.items()},
                "binaries": [copy.deepcopy(binary) for roles in self.binaries.values() for binary in roles.values()],
                "runs": copy.deepcopy(self.runs)}

    def verify(self, report, contracts=None):
        return coverage.verify_report(self.root, self.put("report.json", self.encode(report)),
                                      contracts or self.contracts, self.cases, self.revision,
                                      self.inputs, self.test_sha)

    def edit_run(self, report, predicate):
        index = next(i for i, run in enumerate(report["runs"]) if predicate(run))
        # Put the changed case first so later valid artifact reads are unnecessary.
        run = report["runs"].pop(index)
        report["runs"].insert(0, run)
        return run

    def mutate_artifact(self, run, role, change):
        value = json.loads((self.root / run[role]["path"]).read_bytes())
        change(value)
        run[role] = self.put(f"changed-{role}.json", self.encode(value))
        run["command"]["output"] = self.put("changed-artifact.log", self.pass_log(run))

    def test_complete_reviewed_fixture(self):
        result = self.verify(self.report())
        self.assertEqual(result["covered_cells"], len(self.expected))

    def test_final_report_rejects_a_journal_that_omits_the_recorded_kill(self):
        report = self.report()
        run = self.edit_run(report, lambda row: "/leader/" in row["cell"])
        journal = (self.root / run["journal"]["path"]).read_bytes().splitlines(keepends=True)
        run["journal"] = self.put("changed-journal.jsonl", b"".join(
            line for line in journal if json.loads(line)["Action"] != "kill"))
        with self.assertRaisesRegex(coverage.CoverageError, "Docker journal lacks leader-killed"):
            self.verify(report)

    def test_partial_inventory_cannot_qualify(self):
        contracts = dict(self.contracts)
        contracts["primitive-inventory.json"] = self.encode(dict(self.inventory, status="partial"))
        with self.assertRaisesRegex(coverage.CoverageError, "inventory is incomplete"):
            self.verify(self.report(), contracts)

    def test_final_report_requires_a_hashed_journal_for_every_run(self):
        report = self.report()
        del report["runs"][0]["journal"]
        with self.assertRaisesRegex(coverage.CoverageError, "primitive run"):
            self.verify(report)
        report = self.report()
        report["runs"][0]["journal"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(coverage.CoverageError, "different hash"):
            self.verify(report)

    def test_final_report_replays_physical_faults_in_order(self):
        for scenario, action in (("leader", "kill"), ("shutdown", "die")):
            with self.subTest(scenario=scenario):
                report = self.report()
                run = self.edit_run(report, lambda run: f"/{scenario}/" in run["cell"])
                entries = (self.root / run["journal"]["path"]).read_bytes().splitlines()
                without_fault = [entry for entry in entries if json.loads(entry)["Action"] != action]
                run["journal"] = self.put("missing-fault.jsonl", b"\n".join(without_fault))
                with self.assertRaisesRegex(coverage.CoverageError, "Docker journal lacks"):
                    self.verify(report)
        report = self.report()
        run = self.edit_run(report, lambda run: "/leader/" in run["cell"])
        entries = (self.root / run["journal"]["path"]).read_bytes().splitlines()
        run["journal"] = self.put("reordered-faults.jsonl", b"\n".join(reversed(entries)))
        with self.assertRaisesRegex(coverage.CoverageError, "Docker journal lacks"):
            self.verify(report)

    def test_removing_a_required_cell_never_redefines_applicability(self):
        for fragment in ("queue/leader", "/extents/", "/unmanaged/", "/s3/", "/python/", "/javascript/",
                         "/native-no-default/", "/mixed/", "/2/axum/", "/cli/", "/admin/", "/rustfs", "/container"):
            with self.subTest(fragment=fragment):
                report = self.report()
                run = self.edit_run(report, lambda row: fragment in row["cell"])
                report["runs"].remove(run)
                with self.assertRaisesRegex(coverage.CoverageError, "Missing 1 mandatory"):
                    self.verify(report)

    def test_duplicate_cell_and_backend_substitution_refuse(self):
        report = self.report()
        report["runs"][-1] = report["runs"][0]
        with self.assertRaisesRegex(coverage.CoverageError, "duplicate primitive coverage"):
            self.verify(report)
        report = self.report()
        report["runs"][0]["configuration"]["backend"] = "bucket"
        with self.assertRaisesRegex(coverage.CoverageError, "Mislabeled"):
            self.verify(report)

    def test_retry_reconciliation_must_match_the_lost_reply(self):
        report = self.report()
        run = self.edit_run(report, lambda row: "/retry/" in row["cell"] and row["cell"].startswith("queue/"))
        def change(value):
            next(event for event in value["events"] if event["kind"] == "same-id-reconciled")["subjects"] = ["another-command"]
        self.mutate_artifact(run, "observations", change)
        with self.assertRaisesRegex(coverage.CoverageError, "preceding lost reply for the same identity"):
            self.verify(report)

    def test_sql_kv_fault_events_cannot_borrow_an_unrelated_operation(self):
        for entry, path in (("sql-binding", "sdk"), ("sql-binding", "native"), ("sql-binding", "axum"),
                            ("kv-binding", "sdk"), ("kv-binding", "native"), ("kv-binding", "axum"),
                            ("kv-stateless-identity", "native"), ("kv-stateless-identity", "axum")):
            with self.subTest(entry=entry, path=path):
                report = self.report()
                run = self.edit_run(report, lambda row: row["cell"].startswith(f"{entry}/retry/")
                                    and row["configuration"]["path"] == path)

                def borrow_identity(value):
                    for event in value["events"]:
                        if event["kind"] in ("commit-reply-lost", "same-id-reconciled"):
                            event["subjects"] = ["another-command"]

                self.mutate_artifact(run, "observations", borrow_identity)
                with self.assertRaisesRegex(coverage.CoverageError, "replay identity lacks"):
                    self.verify(report)

    def test_sql_kv_leader_reply_must_reconcile_after_the_retained_restart(self):
        for entry in ("sql-binding", "kv-binding"):
            with self.subTest(entry=entry):
                report = self.report()
                run = self.edit_run(report, lambda row: row["cell"].startswith(f"{entry}/leader/")
                                    and row["configuration"]["path"] == "axum")

                def recover_too_early(value):
                    events = value["events"]
                    early = next(event for event in events if event["kind"] == "same-id-reconciled")
                    events.remove(early)
                    events.insert(1, early)
                    for sequence, event in enumerate(events, 1):
                        event["sequence"] = sequence

                self.mutate_artifact(run, "observations", recover_too_early)
                with self.assertRaisesRegex(coverage.CoverageError, "scheduled faults"):
                    self.verify(report)

    def test_report_and_binary_provenance_are_checked(self):
        report = self.report()
        report["source_inputs_sha256"] = "0" * 64
        with self.assertRaisesRegex(coverage.CoverageError, "contract digests differ"):
            self.verify(report)
        report = self.report()
        report["binaries"][0]["source_revision"] = "d" * 40
        with self.assertRaisesRegex(coverage.CoverageError, "mixed-source"):
            self.verify(report)
        report = self.report()
        report["binaries"][0]["artifact"]["sha256"] = "0" * 64
        with self.assertRaisesRegex(coverage.CoverageError, "artifact hash mismatch"):
            self.verify(report)

    def test_node_storage_report_checks_package_bytes_against_source(self):
        report = self.report()
        self.edit_run(report, lambda run: run["cell"].startswith(coverage.NODE_STORAGE_ENTRY + "/"))
        application = next(binary for binary in report["binaries"] if binary["id"] == "javascript-application")
        altered = coverage.pack_node_storage({**self.guest_files, "app.mjs": b"different program"})
        application["artifact"] = self.put("bin/altered-application.tar", altered)
        with self.assertRaisesRegex(coverage.CoverageError, "package differs from committed source"):
            self.verify(report)

        application["artifact"] = self.binaries["javascript"]["voter"]["artifact"]
        with self.assertRaisesRegex(coverage.CoverageError, "must be a separate voter package"):
            self.verify(report)

        canonical = coverage.pack_node_storage(self.guest_files)
        application["artifact"] = self.put("bin/noncanonical-application.tar", canonical + b"extra")
        with self.assertRaisesRegex(coverage.CoverageError, "Noncanonical Node storage package archive"):
            self.verify(report)

    def test_python_storage_report_checks_package_bytes_against_source(self):
        report = self.report()
        self.edit_run(report, lambda run: run["cell"].startswith(coverage.PYTHON_STORAGE_ENTRY + "/"))
        application = next(binary for binary in report["binaries"] if binary["id"] == "python-application")
        altered = coverage.pack_storage({**self.python_files, "app.py": b"different program"},
                                        coverage.PYTHON_STORAGE_FILES, "CPython")
        application["artifact"] = self.put("bin/altered-python-application.tar", altered)
        with self.assertRaisesRegex(coverage.CoverageError, "CPython storage package differs from committed source"):
            self.verify(report)

    def test_skipped_failed_and_zero_selected_tests_refuse(self):
        for outcome in (b"running 0 tests\n", b"running 1 test\ntest x ... ignored\n", b"running 1 test\ntest x ... FAILED\n"):
            with self.subTest(outcome=outcome):
                report = self.report()
                report["runs"][0]["command"]["output"] = self.put("wrong-test.log", outcome)
                with self.assertRaisesRegex(coverage.CoverageError, "exactly one|exact required"):
                    self.verify(report)

    def test_passed_log_cannot_be_reused_for_a_different_configuration(self):
        report = self.report()
        first = report["runs"][0]
        other = next(run for run in report["runs"] if run["case"] == first["case"]
                     and run["configuration"]["image"] == "extents")
        first["command"]["output"] = other["command"]["output"]
        with self.assertRaisesRegex(coverage.CoverageError, "artifact provenance"):
            self.verify(report)

    def test_missing_fault_and_partial_erasure_refuse(self):
        report = self.report()
        run = self.edit_run(report, lambda row: "/leader/" in row["cell"])
        self.mutate_artifact(run, "observations", lambda value: value["events"].pop())
        with self.assertRaisesRegex(coverage.CoverageError, "Missing physical fault"):
            self.verify(report)
        report = self.report()
        run = self.edit_run(report, lambda row: "/disaster/" in row["cell"])
        self.mutate_artifact(run, "observations", lambda value: next(event for event in value["events"]
                             if event["kind"] == "voter-disk-erased")["subjects"].pop())
        with self.assertRaisesRegex(coverage.CoverageError, "omits source voter"):
            self.verify(report)

    def test_cross_family_event_identity(self):
        for scenario, (_, order, _) in coverage.SCOPED_SCENARIOS.items():
            events = [{"kind": kind, "subjects": ["original"], "sequence": i}
                      for i, kind in enumerate(order, 1)]
            with self.subTest(scenario), self.assertRaisesRegex(coverage.CoverageError, "must name"):
                events[0]["subjects"] = ["substitute"]
                coverage.check_case_subjects(events, order)

    def test_closure_needs_independent_restored_bytes(self):
        report = self.report()
        run = self.edit_run(report, lambda row: row["cell"].startswith("python-filesystem/closure/"))
        self.mutate_artifact(run, "ledger", lambda value: value.update(payloads=[]))
        with self.assertRaisesRegex(coverage.CoverageError, "restored bytes"):
            self.verify(report)

    def test_closure_refuses_weaker_proof_or_substituted_metadata_or_identity(self):
        for change, error in (({"payload_proof": "quorum"}, "S3 or provider"),
                              ({"metadata": self.payload}, "metadata differs"),
                              ({"identity": "other"}, "acknowledged identities")):
            report = self.report()
            run = self.edit_run(report, lambda row: row["cell"].startswith("blob/closure/"))
            self.mutate_artifact(run, "ledger", lambda value: value["payloads"][0].update(change))
            with self.subTest(change), self.assertRaisesRegex(coverage.CoverageError, error):
                self.verify(report)

    def test_refusal_and_reconciliation_must_match_ledger_identities(self):
        for kind in ("provenance-refused", "same-id-reconciled"):
            scenario = "bounds" if kind == "provenance-refused" else "nested"
            report = self.report()
            run = self.edit_run(report, lambda row: f"/{scenario}/" in row["cell"])

            def substitute(value):
                for event in value["events"]:
                    if event["kind"] in (kind, "submitted-ambiguous", "commit-reply-lost"):
                        event["subjects"] = ["substituted"]

            self.mutate_artifact(run, "observations", substitute)
            with self.subTest(kind), self.assertRaisesRegex(coverage.CoverageError, "same identity"):
                self.verify(report)

    def test_development_observations_cannot_qualify(self):
        report = self.report()
        run = self.edit_run(report, lambda row: "/leader/" in row["cell"])
        self.mutate_artifact(run, "observations", lambda value: value.update(platform="development"))
        with self.assertRaisesRegex(coverage.CoverageError, "Only constrained Docker observations"):
            self.verify(report)

    def test_missing_api_wrong_result_and_weaker_proof_refuse(self):
        for change, expected in (
                (lambda value: value["records"].pop(), "omits or substitutes public"),
                (lambda value: value["records"][0]["observed"].update(result_sha256="0" * 64), "outcome mismatch"),
                (lambda value: next(row for row in value["records"] if row["observed"]["outcome"] == "committed")
                 .update(proof="quorum"), "required durability proof")):
            report = self.report()
            run = self.edit_run(report, lambda row: row["cell"].startswith("cell-storage/retry/")
                                and row["configuration"]["minimum"] == "s3")
            self.mutate_artifact(run, "ledger", change)
            with self.assertRaisesRegex(coverage.CoverageError, expected):
                self.verify(report)

    def test_documented_refusal_is_a_typed_result_not_omitted_coverage(self):
        report = self.report()
        run = self.edit_run(report, lambda row: row["cell"].startswith("sql-binding/retry/"))

        def wrong_refusal(ledger):
            row = next(row for row in ledger["records"] if row["symbol"].endswith("Database::dump"))
            row["expected"]["error_code"] = row["observed"]["error_code"] = "UnsupportedCapability"

        self.mutate_artifact(run, "ledger", wrong_refusal)
        with self.assertRaisesRegex(coverage.CoverageError, "Documented primitive refusal changed"):
            self.verify(report)

    def test_payload_metadata_cannot_substitute_for_bytes(self):
        report = self.report()
        run = self.edit_run(report, lambda row: row["cell"].startswith("blob/disaster/"))
        self.mutate_artifact(run, "ledger", lambda value: value.update(payloads=[]))
        with self.assertRaisesRegex(coverage.CoverageError, "requires restored bytes"):
            self.verify(report)
        report = self.report()
        run = self.edit_run(report, lambda row: row["cell"].startswith("blob/disaster/"))
        wrong = self.put("different-payload.bin", b"wrong restored bytes")
        self.mutate_artifact(run, "ledger", lambda value: value["payloads"][0].update(restored=wrong))
        with self.assertRaisesRegex(coverage.CoverageError, "payload bytes differ"):
            self.verify(report)

    def test_catalog_cannot_drop_family_axis_or_provider(self):
        for name, change, expected in (
                ("primitive-inventory.json", lambda obj: obj.update(entries=[entry for entry in obj["entries"]
                                                                           if entry["family"] != "queue"]), "family"),
                ("primitive-coverage-requirements.json", lambda obj: obj["axes"]["image"].remove("extents"), "axes"),
                ("primitive-inventory.json", lambda obj: next(entry for entry in obj["entries"]
                                                              if entry["id"] == "container").update(provider="none"), "provider")):
            contracts = dict(self.contracts)
            value = json.loads(contracts[name])
            change(value)
            contracts[name] = self.encode(value)
            with self.assertRaisesRegex(coverage.CoverageError, expected):
                coverage.load_contracts(contracts, self.cases)

    def test_adapter_symbols_require_their_exact_owner_and_family(self):
        for change, expected in (
                (lambda entry: entry["symbols"].append("unrelated::ControllerProvider"), "qualified public API"),
                (lambda entry: entry["owners"].remove("crates/cellule-container/lib.rs"), "owning family/module"),
                (lambda entry: entry.update(family="other"), "owning family/module")):
            contracts = dict(self.contracts)
            value = json.loads(contracts["primitive-inventory.json"])
            change(next(entry for entry in value["entries"] if entry["id"] == "container"))
            contracts["primitive-inventory.json"] = self.encode(value)
            with self.assertRaisesRegex(coverage.CoverageError, expected):
                coverage.load_contracts(contracts, self.cases)

    def test_unkernel_requires_its_own_provider_and_mixed_binaries(self):
        adapter = next(entry for entry in self.inventory["entries"] if entry["id"] == "unkernel")
        runs = [row for _, row in coverage.cells(self.inventory) if row[0] is adapter]
        self.assertEqual({config["feature"] for _, _, _, config, _ in runs}, {"mixed"})
        self.assertEqual({config["backend"] for _, _, _, config, _ in runs}, {"fleet", "bucket", "cell-group-raft"})
        self.assertIn("fence", {scenario for _, scenario, *_ in runs})
        for key, value, error in (("provider", "none", "provider"), ("state", "ephemeral", "replicated"),
                                  ("symbols", [coverage.UNKERNEL_ROOT, "cellule_container::extra"], "Misclassified")):
            with self.subTest(key=key):
                inventory = copy.deepcopy(self.inventory)
                next(entry for entry in inventory["entries"] if entry["id"] == "unkernel")[key] = value
                contracts = dict(self.contracts)
                contracts["primitive-inventory.json"] = self.encode(inventory)
                with self.assertRaisesRegex(coverage.CoverageError, error):
                    coverage.load_contracts(contracts, self.cases)

    def test_language_entries_cannot_shrink_scope_or_substitute_native_symbols(self):
        for name, change, expected in (
                ("primitive-inventory.json", lambda obj: obj["entries"].pop(), "hybrid language inventory"),
                ("primitive-coverage-requirements.json",
                 lambda obj: obj["language_scenarios"]["filesystem"].remove("archive"), "hybrid language fault schedule"),
                ("primitive-inventory.json",
                 lambda obj: obj["entries"][-1]["symbols"].append("cellule::sdk::Storage::sql_cursor"),
                 "qualified public API"),
                ("primitive-inventory.json",
                 lambda obj: obj["entries"][-1]["paths"].append("axum"), "language primitive applicability")):
            with self.subTest(expected=expected):
                contracts = dict(self.contracts)
                value = json.loads(contracts[name])
                change(value)
                contracts[name] = self.encode(value)
                with self.assertRaisesRegex(coverage.CoverageError, expected):
                    coverage.load_contracts(contracts, self.cases)

    def test_unclassified_exports_keep_the_inventory_partial(self):
        source = json.loads((coverage.ROOT / coverage.PACKAGE / "primitive-inventory.json").read_bytes())
        symbol = next(entry["symbols"][0] for entry in self.inventory["entries"])
        for change, expected in (
                (lambda value: value.update(status="reviewed", unclassified=["cellule::sdk::Unreviewed"]),
                 "Reviewed inventory retains unclassified"),
                (lambda value: value.update(unclassified=[symbol]), "also classified"),
                (lambda value: value.update(unclassified=["cellule::sdk::b", "cellule::sdk::a"]), "unclassified export"),
                (lambda value: value.update(unclassified=["cellule::sdk::a", "cellule::sdk::a"]), "unclassified export"),
                (lambda value: value.update(unclassified=["unrelated::Api"]), "unclassified export"),
                (lambda value: value.pop("unclassified"), "inventory fields")):
            contracts = dict(self.contracts)
            value = copy.deepcopy(source)
            change(value)
            contracts["primitive-inventory.json"] = self.encode(value)
            with self.assertRaisesRegex(coverage.CoverageError, expected):
                coverage.load_contracts(contracts, self.cases)

    def test_scoped_obligations_cannot_be_removed_or_reassigned(self):
        for key in coverage.SCOPED_SCENARIOS:
            for field in ("entries", "faults", "case"):
                contracts = dict(self.contracts)
                requirements = json.loads(contracts["primitive-coverage-requirements.json"])
                requirement = requirements["scoped_scenarios"][key]
                if field == "case":
                    requirement[field] = "primitives_storage_sql_kv_atomicity"
                else:
                    requirement[field].pop()
                contracts["primitive-coverage-requirements.json"] = self.encode(requirements)
                with self.subTest(key=key, field=field), self.assertRaisesRegex(
                        coverage.CoverageError, "scoped primitive fault schedule"):
                    coverage.load_contracts(contracts, self.cases)

    def test_scoped_cases_require_every_declared_entry_path_and_axis(self):
        for scenario, (case, faults, entries) in coverage.SCOPED_SCENARIOS.items():
            rows = [row for row in self.expected.values() if row[1] == scenario]
            entries = {entry["id"] for entry in self.inventory["entries"]
                       if entry.get("native_entry", entry["id"]) in entries}
            self.assertEqual({entry["id"] for entry, *_ in rows}, entries)
            self.assertEqual({name for _, _, name, _, _ in rows}, {case})
            for entry in entries:
                selected = [(config, required) for item, _, _, config, required in rows if item["id"] == entry]
                paths = next(item["paths"] for item in self.inventory["entries"] if item["id"] == entry)
                self.assertEqual(len(selected), len(paths) * 16)
                self.assertEqual({config["path"] for config, _ in selected}, set(paths))
                self.assertTrue(all(required == set(faults) for _, required in selected))

    def test_idle_recovery_requires_ordered_faults_without_request_traffic(self):
        case, order, _ = coverage.SCOPED_SCENARIOS["due-work"]
        run = next(run for run in self.runs if run["case"] == case)
        observation = json.loads((self.root / run["observations"]["path"]).read_bytes())
        config = run["configuration"]
        binaries = self.binaries[config["feature"]]
        for kinds, reason in (
                ((order[1], order[0], *order[2:]), "scoped fault order"),
                ((order[0], *order), "repeated observation"),
                ((order[0], "client-request", *order[1:]), "Client traffic")):
            events = [dict(next(event for event in observation["events"] if event["kind"] == "leader-killed"),
                           kind=kind, sequence=i)
                      for i, kind in enumerate(kinds, 1)]
            with self.subTest(kinds=kinds), self.assertRaisesRegex(coverage.CoverageError, reason):
                coverage.check_observations(dict(observation, events=events), config, binaries,
                                            self.revision, case, set(order))

    def test_reviewed_catalog_needs_cells_for_every_case_but_the_verifiers(self):
        moved = json.loads(self.contracts["primitive-inventory.json"])
        for entry in moved["entries"]:
            if entry["case"] == "primitives_workflow_steps_waits_retries_and_cancel":
                entry["case"] = "primitives_event_stream_outbox_inbox_replay"
        planned = self.cases | {"primitives_fixture_case_without_cells"}
        for name, inventory, cases in (("all workflows moved off their case", moved, self.cases),
                                       ("planned case without cells", self.inventory, planned)):
            contracts = dict(self.contracts)
            contracts["primitive-inventory.json"] = self.encode(inventory)
            with self.subTest(name), self.assertRaisesRegex(coverage.CoverageError, "without required cells"):
                coverage.load_contracts(contracts, cases)
        # The fixture plans the verifier's own cases without cells, and a
        # partial catalog may still lack the rest.
        self.assertLessEqual(coverage.VALIDATOR_CASES, self.cases)
        contracts = dict(self.contracts)
        contracts["primitive-inventory.json"] = self.encode(dict(self.inventory, status="partial"))
        coverage.load_contracts(contracts, planned)

    def test_component_owner_catalog_remains_bounded(self):
        for count in (64, 65):
            contracts = dict(self.contracts)
            inventory = json.loads(contracts["primitive-inventory.json"])
            entry = next(entry for entry in inventory["entries"] if entry["id"] == "container")
            entry["owners"].extend(f"crates/owner_{index}.rs"
                                   for index in range(count - len(entry["owners"])))
            contracts["primitive-inventory.json"] = self.encode(inventory)
            if count == 64:
                coverage.load_contracts(contracts, self.cases)
            else:
                with self.assertRaisesRegex(coverage.CoverageError, "Invalid primitive owners length"):
                    coverage.load_contracts(contracts, self.cases)

    def test_sdk_root_change_requires_catalog_review(self):
        root = self.root / "source"
        package = root / coverage.PACKAGE
        package.mkdir(parents=True)
        (package / "tasks.json").write_bytes(self.tasks)
        inventory = copy.deepcopy(self.inventory)
        for path in inventory["sdk_roots"]:
            self.put(f"source/{path}", b"pub use existing::Api;\n")
            inventory["sdk_roots"][path] = coverage.sha(b"pub use existing::Api;\n")
        for entry in inventory["entries"]:
            for owner in entry["owners"]:
                if not (root / owner).exists():
                    self.put(f"source/{owner}", b"synthetic owner\n")
        for name, data in self.contracts.items():
            (package / name).write_bytes(self.encode(inventory) if name == "primitive-inventory.json" else data)
        coverage.check_catalog(root)
        self.put("source/crates/cellule/sdk.rs", b"pub use existing::Api;\npub use new::Api;\n")
        with self.assertRaisesRegex(coverage.CoverageError, "SDK root changed"):
            coverage.check_catalog(root)


class Rustdoc:
    """A small crate in the pinned rustdoc JSON format; fields the audit ignores are omitted."""

    def __init__(self, crate, triple="x86_64-unknown-linux-gnu"):
        self.crate, self.triple = crate, triple
        self.index, self.paths, self.external = {}, {}, {}
        self.ids = itertools.count(1)
        self.root = self.add(None, crate, {"module": {"is_crate": True, "items": [], "is_stripped": False}}, [crate])

    def add(self, parent, name, inner, path=None, visibility="public", hidden=False):
        ident = next(self.ids)
        self.index[str(ident)] = {"id": ident, "crate_id": 0, "name": name, "visibility": visibility,
                                  "attrs": [{"other": "#[doc(hidden)]"}] if hidden else [], "inner": inner}
        if parent is not None:
            self.index[str(parent)]["inner"]["module"]["items"].append(ident)
        if path is not None:
            self.paths[str(ident)] = {"crate_id": 0, "path": path, "kind": next(iter(inner))}
        return ident

    def path(self, ident):
        return self.paths[str(ident)]["path"]

    def module(self, parent, name, **options):
        inner = {"module": {"is_crate": False, "items": [], "is_stripped": False}}
        return self.add(parent, name, inner, self.path(parent) + [name], **options)

    def function(self, parent, name, **options):
        return self.add(parent, name, {"function": {}}, self.path(parent) + [name], **options)

    def implementation(self, owner, methods, trait=None):
        items = [self.add(None, method, {"function": {}}) for method in methods]
        block = self.add(None, None, {"impl": {"trait": trait, "blanket_impl": None, "is_synthetic": False,
                                                "is_negative": False, "items": items}}, visibility="default")
        self.index[str(owner)]["inner"][next(iter(self.index[str(owner)]["inner"]))]["impls"].append(block)
        return items

    def struct(self, parent, name, methods=(), fields=(), **options):
        fields = [self.add(None, field, {"struct_field": {}}) for field in fields]
        inner = {"struct": {"kind": {"plain": {"fields": fields, "has_stripped_fields": False}}, "impls": []}}
        ident = self.add(parent, name, inner, self.path(parent) + [name], **options)
        self.implementation(ident, methods)
        return ident

    def enum(self, parent, name, variants):
        variants = [self.add(None, variant, {"variant": {"kind": "plain", "discriminant": None}})
                    for variant in variants]
        return self.add(parent, name, {"enum": {"variants": variants, "impls": []}}, self.path(parent) + [name])

    def trait(self, parent, name, methods):
        items = [self.add(None, method, {"function": {}}, visibility="default") for method in methods]
        return self.add(parent, name, {"trait": {"items": items, "implementations": []}}, self.path(parent) + [name])

    def use(self, parent, source, name, target, glob=False, **options):
        inner = {"use": {"source": source, "name": name, "id": target, "is_glob": glob}}
        return self.add(parent, None, inner, **options)

    def foreign(self, other, ident):
        """Reference another crate's item as rustdoc does: a `paths` summary only."""
        crate_id = next((key for key, value in self.external.items() if value["name"] == other.crate),
                        str(len(self.external) + 1))
        self.external[crate_id] = {"name": other.crate, "html_root_url": None}
        local = next(self.ids)
        self.paths[str(local)] = {"crate_id": int(crate_id), "path": other.path(ident),
                                  "kind": other.paths[str(ident)]["kind"]}
        return local

    def json(self):
        return {"format_version": coverage.RUSTDOC_FORMAT, "root": self.root, "crate_version": "0.1.0",
                "includes_private": False, "index": copy.deepcopy(self.index), "paths": copy.deepcopy(self.paths),
                "external_crates": copy.deepcopy(self.external),
                "target": {"triple": self.triple, "target_features": []}}


class ExportAuditTests(unittest.TestCase):
    """Synthetic rustdoc fixtures exercise the export walker; CI audits the real build."""

    SYMBOLS = {
        "storage": ["cellule::sdk::Storage", "cellule::sdk::Storage::get", "cellule::sdk::Storage::put",
                    "cellule::sdk::Cell", "cellule::sdk::Cell::invoke", "cellule::sdk::Invocation",
                    "cellule::sdk::queue", "cellule::sdk::queue::Producer", "cellule::sdk::queue::Producer::send",
                    "cellule::sdk::install_hook"],
        "codecs": ["cellule::sdk::primitives", "cellule::sdk::primitives::web", "cellule::sdk::web",
                   "cellule::sdk::web::Request", "cellule::sdk::web::Request::new", "cellule::sdk::web::Request::url"],
        "container": ["cellule_container::ControllerProvider", "cellule_container::ControllerProvider::new",
                      "cellule_container::controller", "cellule_container::controller::Reply",
                      "cellule_container::Rules", "cellule_container::Rules::new"],
    }

    def setUp(self):
        self.native = Rustdoc("cellule_native")
        web = self.native.module(self.native.root, "web")
        self.request = self.native.struct(web, "Request", methods=("new", "url"))
        self.cellule = Rustdoc("cellule")
        application = self.cellule.module(self.cellule.root, "application")
        self.storage = self.cellule.struct(application, "Storage", methods=("get", "put"), fields=("limit",))
        self.cellule.implementation(self.storage, ("fmt",), trait={"path": "Debug", "id": 0, "args": None})
        self.invocation = self.cellule.enum(application, "Invocation", ("Fetch", "Queue"))
        self.cellule.trait(application, "Cell", ("invoke",))
        self.cellule.function(application, "install_hook", hidden=True)
        self.cellule.function(application, "private_helper", visibility="crate")
        self.queue = self.cellule.module(application, "queue")
        self.cellule.struct(self.queue, "Producer", methods=("send",))
        self.sdk = self.cellule.module(self.cellule.root, "sdk")
        self.application = application
        self.cellule.use(self.sdk, "crate::application", "application", application, glob=True)
        self.cellule.use(self.sdk, "cellule_native", "primitives", self.cellule.foreign(self.native, self.native.root))
        self.cellule.use(self.sdk, "cellule_native::web", "web", self.cellule.foreign(self.native, web))
        self.container = Rustdoc("cellule_container")
        provider = self.container.struct(self.container.root, "ControllerProvider", methods=("new",))
        controller = self.container.module(self.container.root, "controller")
        reply = self.container.struct(controller, "Reply")
        self.container.use(self.container.root, "controller::Reply", "Reply", reply, visibility="crate")
        self.provider = provider
        self.logic, self.ltx = Rustdoc("cellule_logic"), Rustdoc("cellule_ltx")
        self.egress = Rustdoc("cellule_egress")
        rules = self.egress.struct(self.egress.root, "Rules", methods=("new",))
        self.container.use(self.container.root, "cellule_egress::Rules", "Rules",
                           self.container.foreign(self.egress, rules))
        self.inventory = {"entries": [{"id": key, "symbols": list(symbols)} for key, symbols in self.SYMBOLS.items()],
                          "unclassified": []}

    def docs(self):
        return {doc.crate: doc.json()
                for doc in (self.cellule, self.container, self.native, self.logic, self.ltx, self.egress)}

    def audit(self, inventory=None, modes=None):
        docs = self.docs()
        modes = modes or {}
        return coverage.audit_exports(inventory or self.inventory, lambda mode: modes.get(mode, docs))

    def classify(self, *symbols):
        inventory = copy.deepcopy(self.inventory)
        inventory["entries"][0]["symbols"].extend(symbols)
        return inventory

    def test_compiled_exports_match_the_classified_inventory(self):
        result = self.audit()
        self.assertEqual(result["unclassified_exports"], 0)
        self.assertEqual(result["classified_required_symbols"], sum(map(len, self.SYMBOLS.values())))
        self.assertEqual(set(result["modes"]), set(coverage.EXPORT_MODES))
        exports = coverage.ExportGraph(self.docs()).exports()
        # Private items and trait impls add no names; fields and variants are optional.
        self.assertNotIn("cellule::sdk::private_helper", exports)
        self.assertNotIn("cellule::sdk::Storage::fmt", exports)
        self.assertFalse(exports["cellule::sdk::Storage::limit"]["required"])
        self.assertFalse(exports["cellule::sdk::Invocation::Fetch"]["required"])
        self.assertTrue(exports["cellule::sdk::install_hook"]["hidden"])

    def test_added_export_refuses(self):
        for add in (lambda: self.cellule.implementation(self.storage, ("delete",)),
                    lambda: self.cellule.struct(self.application, "Alarm"),
                    lambda: self.native.function(self.native.root, "digest")):
            with self.subTest(add=add):
                self.setUp()
                add()
                with self.assertRaisesRegex(coverage.CoverageError, r"Unclassified compiled exports \(1\)"):
                    self.audit()

    def test_removed_export_refuses(self):
        block = self.cellule.index[str(self.storage)]["inner"]["struct"]["impls"][0]
        self.cellule.index[str(block)]["inner"]["impl"]["items"].pop()
        with self.assertRaisesRegex(coverage.CoverageError,
                                    r"absent from the compiled exports \(1\):\n  cellule::sdk::Storage::put"):
            self.audit()

    def test_renamed_export_refuses_both_names(self):
        method = self.cellule.index[str(self.storage)]["inner"]["struct"]["impls"][0]
        put = self.cellule.index[str(method)]["inner"]["impl"]["items"][1]
        self.cellule.index[str(put)]["name"] = "insert"
        with self.assertRaises(coverage.CoverageError) as refused:
            self.audit()
        self.assertIn("absent from the compiled exports (1):\n  cellule::sdk::Storage::put", str(refused.exception))
        self.assertIn("Unclassified compiled exports (1):\n  cellule::sdk::Storage::insert", str(refused.exception))

    def test_aliased_export_refuses_until_classified(self):
        self.cellule.use(self.sdk, "crate::application::Storage", "Store", self.storage)
        with self.assertRaisesRegex(coverage.CoverageError, r"exports \(1\):\n  cellule::sdk::Store$"):
            self.audit()
        # Members stay under the type's own name, so the alias adds one symbol.
        self.assertEqual(self.audit(self.classify("cellule::sdk::Store"))["unclassified_exports"], 0)
        self.setUp()
        self.cellule.use(self.sdk, "crate::application::queue", "jobs", self.queue)
        with self.assertRaisesRegex(coverage.CoverageError, r"Unclassified compiled exports \(1\):\n  cellule::sdk::jobs$"):
            self.audit()
        self.setUp()
        self.container.use(self.container.root, "cellule_native::web::Request", "Request",
                           self.container.foreign(self.native, self.request))
        with self.assertRaisesRegex(coverage.CoverageError, r"\(1\):\n  cellule_container::Request$"):
            self.audit()

    def test_explicit_names_shadow_glob_imports(self):
        producer = self.cellule.index[str(self.queue)]["inner"]["module"]["items"][0]
        self.cellule.use(self.sdk, "crate::application::queue::Producer", "Storage", producer)
        with self.assertRaises(coverage.CoverageError) as refused:
            self.audit()
        self.assertIn("cellule::sdk::Storage::get\n  cellule::sdk::Storage::put", str(refused.exception))

    def test_hidden_glob_and_module_exports_are_compiled_names(self):
        for add, symbol in ((lambda: self.cellule.function(self.application, "reset_for_tests", hidden=True),
                             "cellule::sdk::reset_for_tests"),
                            (lambda: self.cellule.module(self.queue, "internal", hidden=True), "cellule::sdk::queue::internal"),
                            (lambda: self.cellule.function(self.cellule.root, "unrelated"), None)):
            with self.subTest(symbol=symbol):
                self.setUp()
                add()
                if symbol is None:
                    self.audit()
                    continue
                with self.assertRaisesRegex(coverage.CoverageError, f"exports \\(1\\):\n  {symbol}$"):
                    self.audit()

    def test_members_use_the_canonical_public_path(self):
        inventory = copy.deepcopy(self.inventory)
        codecs = inventory["entries"][1]["symbols"]
        codecs[codecs.index("cellule::sdk::web::Request::new")] = "cellule::sdk::primitives::web::Request::new"
        with self.assertRaises(coverage.CoverageError) as refused:
            self.audit(inventory)
        self.assertIn("absent from the compiled exports (1):\n  cellule::sdk::primitives::web::Request::new",
                      str(refused.exception))
        self.assertIn("Unclassified compiled exports (1):\n  cellule::sdk::web::Request::new", str(refused.exception))

    def test_naming_one_variant_requires_the_whole_enum(self):
        with self.assertRaisesRegex(coverage.CoverageError, r"\(1\):\n  cellule::sdk::Invocation::Queue$"):
            self.audit(self.classify("cellule::sdk::Invocation::Fetch"))
        self.audit(self.classify("cellule::sdk::Invocation::Fetch", "cellule::sdk::Invocation::Queue",
                                 "cellule::sdk::Storage::limit"))

    def test_feature_modes_must_compile_the_same_exports(self):
        docs = self.docs()
        self.cellule.implementation(self.storage, ("debug_dump",))
        mixed = self.docs()
        with self.assertRaisesRegex(coverage.CoverageError, r"differ in mixed.*\n  cellule::sdk::Storage::debug_dump"):
            coverage.audit_exports(self.inventory, lambda mode: mixed if mode == "mixed" else docs)

    def test_mixed_adapter_exports_must_match_exactly(self):
        base = self.docs()
        module = self.container.module(self.container.root, "unkernel")
        self.container.struct(module, "Job", fields=("status",))
        mixed = self.docs()
        inventory = copy.deepcopy(self.inventory)
        inventory["entries"].append({"id": "unkernel", "symbols": [
            "cellule_container::unkernel", "cellule_container::unkernel::Job", "cellule_container::unkernel::Job::status"]})

        def audit(default, full):
            return coverage.audit_exports(inventory, lambda mode: full if mode == "mixed" else default)

        self.assertEqual(audit(base, mixed)["unclassified_exports"], 0)
        with self.assertRaisesRegex(coverage.CoverageError, "Mixed-only exports present"):
            audit(mixed, mixed)
        with self.assertRaisesRegex(coverage.CoverageError, "differ in native-no-default"):
            coverage.audit_exports(inventory, lambda mode: base if mode == "native" else mixed)
        with self.assertRaisesRegex(coverage.CoverageError, "differ in mixed"):
            audit(base, base)
        inventory["entries"][-1]["symbols"].pop()
        with self.assertRaisesRegex(coverage.CoverageError, "Job::status"):
            audit(base, mixed)
        inventory["entries"][-1]["symbols"].append("cellule_container::unkernel::Job::status")
        self.container.function(module, "unexpected")
        with self.assertRaisesRegex(coverage.CoverageError, "unkernel::unexpected"):
            audit(base, self.docs())

    def test_unclassified_list_must_equal_the_audit(self):
        self.cellule.implementation(self.storage, ("delete",))
        inventory = copy.deepcopy(self.inventory)
        inventory["unclassified"] = ["cellule::sdk::Storage::delete"]
        self.assertEqual(self.audit(inventory)["unclassified_exports"], 1)
        for pending, expected in ((["cellule::sdk::Storage::delete", "cellule::sdk::Storage::gone"], "absent exports \\(1\\)"),
                                  (["cellule::sdk::Storage::delete", "cellule::sdk::Storage::limit"], "optional"),
                                  ([], r"Unclassified compiled exports \(1\)")):
            with self.subTest(pending=pending):
                inventory["unclassified"] = pending
                with self.assertRaisesRegex(coverage.CoverageError, expected):
                    self.audit(inventory)
        inventory = self.classify("cellule::sdk::Storage::delete")
        inventory["unclassified"] = ["cellule::sdk::Storage::delete"]
        with self.assertRaisesRegex(coverage.CoverageError, "names classified"):
            self.audit(inventory)

    def test_rustdoc_inputs_are_compiler_output_for_every_crate_and_mode(self):
        data = self.docs()
        encoded = json.dumps(data["cellule"]).encode()
        self.assertEqual(coverage.read_rustdoc(encoded, "cellule")["root"], self.cellule.root)
        for change, expected in ((lambda doc: doc.update(format_version=coverage.RUSTDOC_FORMAT - 1), "Unreviewed"),
                                 (lambda doc: doc.update(includes_private=True), "private items"),
                                 (lambda doc: doc.pop("target"), "tables"),
                                 (lambda doc: doc.update(root=self.sdk), "does not document crate")):
            with self.subTest(expected=expected):
                doc = copy.deepcopy(data["cellule"])
                change(doc)
                with self.assertRaisesRegex(coverage.CoverageError, expected):
                    coverage.read_rustdoc(json.dumps(doc).encode(), "cellule")
        with self.assertRaisesRegex(coverage.CoverageError, "Incomplete native rustdoc crates"):
            coverage.audit_exports(self.inventory, lambda mode: {k: v for k, v in data.items() if k != "cellule_ltx"})
        macos = Rustdoc("cellule_ltx", "aarch64-apple-darwin").json()
        with self.assertRaisesRegex(coverage.CoverageError, "Mixed rustdoc targets"):
            coverage.audit_exports(self.inventory, lambda mode: {**data, "cellule_ltx": macos})
        other = Rustdoc("cellule_other")
        self.cellule.use(self.sdk, "cellule_other::Helper", "Helper",
                        self.cellule.foreign(other, other.function(other.root, "Helper")))
        with self.assertRaisesRegex(coverage.CoverageError, "Cellule crate lacks rustdoc JSON: cellule_other"):
            self.audit()

    def test_generation_exposes_unstable_options_only_to_rustdoc(self):
        with tempfile.TemporaryDirectory(prefix="cellule-export-generation-") as scratch:
            scratch = Path(scratch)
            sysroot, tools, target = scratch / "sysroot", scratch / "bin", scratch / "target"
            (sysroot / "bin").mkdir(parents=True)
            tools.mkdir()
            log = scratch / "calls.jsonl"
            docs = self.docs()
            (scratch / "docs.json").write_text(json.dumps(docs))
            stub = f"#!{sys.executable}\nimport json, os, sys\n"
            (sysroot / "bin" / "rustdoc").write_text(
                stub + f"open({str(log)!r}, 'a').write(json.dumps({{'tool': 'rustdoc', 'bootstrap': "
                       f"os.environ.get('RUSTC_BOOTSTRAP'), 'args': sys.argv[1:]}}) + '\\n')\n")
            (tools / "rustc").write_text(stub + f"print({str(sysroot)!r})\n")
            (tools / "cargo").write_text(stub + f"""
from pathlib import Path
import subprocess
if sys.argv[1] == "metadata":
    print(json.dumps({{"target_directory": {str(target)!r}}}))
    sys.exit(0)
open({str(log)!r}, "a").write(json.dumps({{"tool": "cargo", "args": sys.argv[1:],
    "bootstrap": os.environ.get("RUSTC_BOOTSTRAP"), "flags": os.environ.get("RUSTDOCFLAGS"),
    "encoded": os.environ.get("CARGO_ENCODED_RUSTDOCFLAGS")}}) + "\\n")
subprocess.run([os.environ["RUSTDOC"], "-vV"], check=True)
docs = json.loads(Path({str(scratch / "docs.json")!r}).read_text())
(Path({str(target)!r}) / "doc").mkdir(parents=True, exist_ok=True)
for crate, doc in docs.items():
    (Path({str(target)!r}) / "doc" / (crate + ".json")).write_text(json.dumps(doc))
""")
            for tool in (sysroot / "bin" / "rustdoc", tools / "rustc", tools / "cargo"):
                tool.chmod(0o755)
            environment = {"PATH": f"{tools}{os.pathsep}{os.environ['PATH']}", "RUSTC_BOOTSTRAP": "1",
                           "CARGO_ENCODED_RUSTDOCFLAGS": "-Dwarnings"}
            with unittest.mock.patch.dict(os.environ, environment):
                coverage.generate_rustdoc(scratch, scratch / "out")
            calls = [json.loads(line) for line in log.read_text().splitlines()]
            cargo = [call for call in calls if call["tool"] == "cargo"]
            self.assertEqual([call["args"] for call in cargo],
                             [coverage.rustdoc_command(flags)[1:] for flags in coverage.EXPORT_MODES.values()])
            self.assertEqual({(call["bootstrap"], call["flags"], call["encoded"]) for call in cargo},
                             {(None, " ".join(coverage.RUSTDOC_FLAGS), None)})
            self.assertEqual({call["bootstrap"] for call in calls if call["tool"] == "rustdoc"}, {"1"})
            for mode in coverage.EXPORT_MODES:
                self.assertEqual(coverage.rustdoc_loader(scratch / "out")(mode)["cellule"]["root"], self.cellule.root)


class RunCheckTests(unittest.TestCase):
    """One synthetic run's artifacts; this checks the format, never a runtime."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="cellule-primitive-run-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        package = coverage.ROOT / coverage.PACKAGE
        tasks = json.loads((package / "tasks.json").read_bytes())["tasks"]
        cases = {case["name"] for task in tasks if task["id"] == "CG-17" for case in task["test_cases"]}
        contracts = {name: (package / name).read_bytes() for name in coverage.CONTRACTS}
        expected = coverage.cells(coverage.load_contracts(contracts, cases))
        self.cell, (self.entry, self.scenario, case, self.config, faults) = next(
            (cell, value) for cell, value in expected
            if value[0]["state"] == "replicated" and value[1] == "leader"
            and value[3]["backend"] == "cell-group-raft" and value[0]["family"] not in ("payload", "filesystem", "container"))
        self.revision = "d" * 40
        voter = "e" * 64
        processes = [{"id": f"{n:064x}", "disk": f"disk-{n}", "cgroup": f"cgroup-{n}", "cpu_millis": 1000,
                      "memory_bytes": 1024**3, "voter_sha256": voter} for n in range(1, 5)]
        ids = [process["id"] for process in processes]
        self.context = {"format": 1, "platform": "docker", "cell": self.cell, "entry": self.entry["id"],
                        "scenario": self.scenario, "case": case, "source_revision": self.revision,
                        "configuration": self.config, "faults": sorted(faults), "processes": processes,
                        "artifact_prefix": "runs/0",
                        "binaries": {"application": "a" * 64, "cli": "b" * 64, "test": "c" * 64, "voter": voter}}
        header = {"format": 1, "source_revision": self.revision, "case": case, "configuration": self.config}
        self.observations = {**header, "platform": "docker", "binaries": self.context["binaries"],
                             "processes": processes,
                             "groups": [{"history": "range-a", "voters": ids[:3], "cells": self.config["occupancy"]},
                                        {"history": "range-b", "voters": ids[:3], "cells": self.config["occupancy"]}],
                             "events": [{"sequence": n, "kind": kind, "subjects": {
                                 "voter-replaced": [ids[0], ids[3]],
                                 "retained-restart": [ids[3]],
                             }.get(kind, ids[:1])} for n, kind in enumerate(fault_kinds(faults), 1)]}
        for group in self.observations["groups"]:
            group["replacement"] = replacement_cuts(group, ids[0], ids[3])
        # Docker's own record of each physical fault, in the observed order.
        self.journal = [self.event("container", "create", ids[0], **{
            coverage.ROLE_LABEL: "voter", coverage.EXECUTION_LABEL: "synthetic"})]
        self.journal += [line for event in self.observations["events"]
                        for subject in (event["subjects"][1:] if event["kind"] == "voter-replaced" else event["subjects"])
                        for line in self.actions(event["kind"], subject)]
        records = []
        for number, symbol in enumerate(self.entry["symbols"]):
            error = self.entry["refusals"].get(symbol)
            durable = number == 0 and error is None
            outcome = {"outcome": "refused" if error else "committed" if durable else "observed",
                       "result_sha256": "1" * 64, "state_sha256": "2" * 64, "error_code": error}
            records.append({"symbol": symbol, "identity": f"op-{number}", "expected": outcome, "observed": outcome,
                            "proof": self.config["minimum"] if durable else "none", "duplicate_commits": 0})
        self.ledger = {**header, "records": records, "payloads": []}

    @staticmethod
    def event(kind, action, subject, **attributes):
        """One `docker events --format '{{json .}}'` line."""
        if kind == "network":
            actor = {"ID": "f" * 64, "Attributes": {"container": subject, "name": "cprim-synthetic", **attributes}}
        else:
            actor = {"ID": subject, "Attributes": {"image": "sha256:" + "9" * 64, **attributes}}
        return json.dumps({"Type": kind, "Action": action, "Actor": actor, "scope": "local",
                           "time": 1, "timeNano": 1})

    def actions(self, fault, subject):
        if fault == "voter-replaced":
            standby = self.observations["processes"][3]["id"]
            return [self.event("container", "start", subject, **{coverage.SLOT_ROLE_LABEL: "standby"})] if subject == standby else []
        canonical = {
            "follower-caught-up": [("container", "start", {})],
            "leader-killed": [("container", "kill", {"signal": "9"}), ("container", "die", {"exitCode": "137"})],
            "quorum-refused": [("network", "disconnect", {})],
            "retained-restart": [("container", "die", {"exitCode": "0"}), ("container", "start", {})],
            "voter-replaced": [("container", "start", {coverage.SLOT_ROLE_LABEL: "standby"})],
        }
        return [self.event(kind, action, subject, **attributes)
                for kind, action, attributes in canonical.get(fault, [])]

    def check(self, marker=None, journal=True, development=False):
        directory = self.root / self.context["artifact_prefix"]
        directory.mkdir(parents=True, exist_ok=True)
        observed = json.dumps(self.observations).encode()
        recorded = json.dumps(self.ledger).encode()
        (directory / "observations.json").write_bytes(observed)
        (directory / "ledger.json").write_bytes(recorded)
        marker = marker or {"cell": self.cell, "source_revision": self.revision, "configuration": self.config,
                            "observations_sha256": coverage.sha(observed), "ledger_sha256": coverage.sha(recorded)}
        (self.root / "context.json").write_text(json.dumps(self.context))
        (self.root / "output.log").write_text(f"running 1 test\ncellule_primitive_evidence {json.dumps(marker)}\n")
        (self.root / "journal.jsonl").write_text("".join(f"{line}\n" for line in self.journal))
        return coverage.check_run(self.root, self.root / "context.json", self.root / "output.log",
                                  journal_path=self.root / "journal.jsonl" if journal else None,
                                  development=development)

    def test_complete_run_passes(self):
        result = self.check()
        self.assertEqual((result["cell"], result["platform"], result["records"]),
                         (self.cell, "docker", len(self.entry["symbols"])))

    def test_leader_interruption_requires_matching_checkpoints_and_durable_state(self):
        committed = next(row for row in self.ledger["records"] if row["expected"]["outcome"] == "committed")
        interrupted = copy.deepcopy(committed)
        interrupted["identity"] = "interrupted-rpc"
        interrupted["expected"].update(outcome="interrupted", error_code="Interrupted",
                                       checkpoints=2, result_sha256=coverage.sha(b""))
        interrupted["observed"] = copy.deepcopy(interrupted["expected"])
        self.ledger["records"].append(interrupted)
        self.assertEqual(self.check()["records"], len(self.entry["symbols"]) + 1)
        interrupted["observed"]["checkpoints"] = 1
        with self.assertRaisesRegex(coverage.CoverageError, "State/result"):
            self.check()
        interrupted["observed"]["checkpoints"] = 2.0
        with self.assertRaisesRegex(coverage.CoverageError, "proven checkpoints"):
            self.check()
        interrupted["observed"]["checkpoints"] = 2
        interrupted["proof"] = "none"
        with self.assertRaisesRegex(coverage.CoverageError, "required durability proof"):
            self.check()
        interrupted["proof"] = self.config["minimum"]
        with self.assertRaisesRegex(coverage.CoverageError, "only in a replicated Raft leader scenario"):
            coverage.check_ledger(self.ledger, self.entry, "retry", self.config, self.revision,
                                  self.context["case"], coverage.Artifacts(self.root))
        for side in ("expected", "observed"):
            interrupted[side].update(outcome="unresolved", error_code=None)
            del interrupted[side]["checkpoints"]
        with self.assertRaisesRegex(coverage.CoverageError, "must settle the operation under its original identity"):
            coverage.check_ledger(self.ledger, self.entry, "retry", self.config, self.revision,
                                  self.context["case"], coverage.Artifacts(self.root))

    def test_docker_run_needs_its_docker_journal(self):
        with self.assertRaisesRegex(coverage.CoverageError, "needs its Docker event journal"):
            self.check(journal=False)

    def test_queue_retry_cannot_reuse_the_source_as_the_dead_letter_history(self):
        observations = {"groups": [{"history": name} for name in
                                   ("probe/a/1", "queue/b/1", "dlq/c/1")]}
        entry, config = {"id": "queue"}, {"backend": "cell-group-raft"}
        coverage.check_queue_groups(observations, entry, "retry", config)
        coverage.check_queue_groups(observations, entry, "clock", config)
        observations["groups"][2]["history"] = "dlq/b/2"
        with self.assertRaisesRegex(coverage.CoverageError, "separate probe, source and dead-letter"):
            coverage.check_queue_groups(observations, entry, "clock", config)
        observations["groups"].pop()
        with self.assertRaisesRegex(coverage.CoverageError, "separate probe, source and dead-letter"):
            coverage.check_queue_groups(observations, entry, "retry", config)

    def test_cell_queue_requires_receipt_delivery_history_and_sibling(self):
        symbols = [coverage.EVENT_REPLAYS["cell-queue"], "cellule::sdk::cell_queue::CellQueue::stats"]
        entry = {"id": "cell-queue", "symbols": symbols}
        config = {"path": "native", "minimum": "s3", "occupancy": 2}
        command = "c" * 32 + ":1"
        rows = cell_queue_records(symbols, command, config)
        coverage.check_cell_queue_replay(rows, entry, command, config)
        for change in ({"path": "axum"}, {"minimum": "quorum"}, {"occupancy": 1}):
            with self.assertRaisesRegex(ValueError, "Wrong cell queue"):
                coverage.check_cell_queue_replay(rows, entry, command, {**config, **change})
        with self.assertRaisesRegex(ValueError, "Incomplete cell queue"):
            coverage.check_cell_queue_replay(rows[:1], entry, command, config)
        rows[0]["observed"]["state_sha256"] = "1" * 64
        with self.assertRaisesRegex(ValueError, "Wrong cell queue"):
            coverage.check_cell_queue_replay(rows, entry, command, config)

    def test_event_retry_needs_its_own_stream_groups_and_one_replayed_command(self):
        for entry_id, symbol in coverage.EVENT_REPLAYS.items():
            records = [{"symbol": symbol, "identity": f"c:1/{symbol}", "observed": {"outcome": "committed"}}]
            observation = {"groups": [{"history": name} for name in ("probe/a/1", "events/b/1", "catalog/c/1")],
                           "events": [{"kind": kind, "subjects": ["c:1"]}
                                      for kind in ("commit-reply-lost", "same-id-reconciled")]}
            entry, config = {"id": entry_id}, {"backend": "cell-group-raft"}
            if entry_id in coverage.ACTIVITY_ENTRIES | {"cell-queue"}:
                config.update(path="sdk", minimum="quorum", occupancy=1)
                entry["symbols"] = [symbol]
                command = "c" * 32 + ":1"
                make_records = cell_queue_records if entry_id == "cell-queue" else activity_records
                records = make_records(entry["symbols"], command, config)
                for event in observation["events"]:
                    event["subjects"] = [command]

            def check():
                coverage.check_event_retry({"records": records}, observation, entry, "retry", config)

            check()
            for change, expected in (
                    (lambda: observation["groups"][2].update(history="catalog/b/2"), "stream and catalog histories"),
                    (lambda: observation["events"].reverse(), "precede the replay"),
                    (lambda: observation["events"][1].update(subjects=["d:1"]), "one original command"),
                    (lambda: records[0].update(identity=f"d:1/{symbol}"), "original committed command")):
                saved = copy.deepcopy((observation, records))
                change()
                with self.subTest(entry_id, expected=expected), \
                        self.assertRaisesRegex(coverage.CoverageError, expected):
                    check()
                observation, records = saved

    def test_log_replay_checks_every_path_against_its_receipt_and_exact_trimmed_state(self):
        entry = {"id": "cell-event-log", "symbols": [coverage.EVENT_REPLAYS["cell-event-log"],
                 "cellule::sdk::event_log::Error", "cellule::sdk::event_log::EventLog::read"]}
        command = "a" * 32 + ":1"
        for path in ("sdk", "native", "axum"):
            config = {"path": path, "minimum": "s3", "occupancy": 2}
            rows = activity_records(entry["symbols"], command, config)
            coverage.check_log_window(rows, entry, command, config)
            for mutation in (lambda r: r.pop(), lambda r: r[0].update(proof="quorum"),
                             lambda r: r[1]["observed"].update(error_code="InvalidCursor"),
                             lambda r: r[0]["observed"].update(result_sha256=coverage.sha(b"duplicate")),
                             lambda r: r[2]["observed"].update(state_sha256=coverage.sha(b"stale")),
                             lambda r: r[2].update(identity="different")):
                bad = copy.deepcopy(rows)
                mutation(bad)
                with self.assertRaises(coverage.CoverageError):
                    coverage.check_log_window(bad, entry, command, config)

    def test_kv_sql_replay_binds_both_writes_and_sibling_history(self):
        entry = {"id": "cell-kv-sql", "symbols": [coverage.EVENT_REPLAYS["cell-kv-sql"],
                 "cellule::sdk::cell_storage::Sql::execute", "cellule::sdk::cell_storage::Error",
                 "cellule::sdk::TransactionStorage::fs"]}
        command = "b" * 32 + ":1"
        for path in ("sdk", "native", "axum"):
            config = {"path": path, "minimum": "quorum", "occupancy": 2}
            rows = activity_records(entry["symbols"], command, config)
            coverage.check_log_window(rows, entry, command, config)
            with self.assertRaises(coverage.CoverageError):
                coverage.check_log_window(rows, entry, command, dict(config, occupancy=1))
            for i, mutation in enumerate(({"outcome": "observed"}, {"state_sha256": "f" * 64},
                                          {"error_code": None}, {"error_code": "ReadOnly"})):
                bad = copy.deepcopy(rows)
                bad[i]["observed"].update(mutation)
                with self.assertRaises(coverage.CoverageError):
                    coverage.check_log_window(bad, entry, command, config)

    def test_storage_replay_requires_raw_copies_and_typed_cursor_limit(self):
        symbols = ["cellule::sdk::Storage::put_many_json", "cellule::sdk::Storage::sql",
                   "cellule::sdk::storage::SqlCursorRefusal"]
        entry = {"id": "cell-storage", "symbols": symbols}
        command = "d" * 32 + ":1"
        for path in ("sdk", "native", "axum"):
            config = {"path": path, "minimum": "s3", "occupancy": 2}
            rows = activity_records(symbols, command, config)
            coverage.check_log_window(rows, entry, command, config)
            scoped = activity_records(["cellule::sdk::cell_storage::Kv::put_json"], command, config)
            for index, change in ((0, {"state_sha256": scoped[0]["observed"]["state_sha256"]}),
                                  (1, {"outcome": "observed"}), (2, {"error_code": "StatementByteLimit"})):
                bad = copy.deepcopy(rows)
                bad[index]["observed"].update(change)
                with self.assertRaises(coverage.CoverageError):
                    coverage.check_log_window(bad, entry, command, config)

    def test_stream_successor_needs_every_voter_on_the_successor_under_its_admitted_schemas(self):
        voters = ["p1", "p2", "p3"]
        observation = {"groups": [{"history": "events/b/1", "voters": list(voters)}],
                       "events": [{"kind": kind, "subjects": ["c:1"]}
                                  for kind in ("commit-reply-lost", "same-id-reconciled")]
                       + [{"kind": "successor-selected", "subjects": list(voters), "redeploy": successor_cut(voters)}]}
        records = [successor_record()]
        entry, config = {"id": "event-stream"}, {"backend": "cell-group-raft"}

        def check():
            coverage.check_stream_successor({"records": records}, observation, entry, "retry", config)

        def cut():
            return observation["events"][2]["redeploy"]

        check()
        coverage.check_stream_successor({"records": []}, observation, {"id": "outbox-inbox"}, "retry", config)
        for change, expected in (
                (lambda: observation["events"].pop(), "one successor redeploy after the replay"),
                (lambda: observation["events"].insert(1, observation["events"].pop()),
                 "one successor redeploy after the replay"),
                (lambda: cut().update(selection="initial"), "Invalid successor redeploy cut"),
                (lambda: cut().update(started_ns=1), "Invalid successor redeploy cut"),
                (lambda: cut().update(selected=cut()["retired"]), "Invalid successor redeploy cut"),
                (lambda: cut().update(extra=1), "Invalid successor redeploy fields"),
                (lambda: cut()["admitted"].pop("catalog"), "class schemas admitted before it"),
                (lambda: cut()["voters"][1]["schemas"].update(events="0" * 64), "under its admitted schemas"),
                (lambda: cut()["voters"][2].update(state="updating"), "under its admitted schemas"),
                (lambda: cut()["voters"][0].update(resource=cut()["retired"]), "under its admitted schemas"),
                (lambda: cut()["voters"].pop(), "restart every stream voter"),
                (lambda: observation["events"][2].update(subjects=["p1", "p2", "p4"]), "restart every stream voter"),
                (lambda: observation["groups"][0].update(voters=["p1", "p2", "p4"]), "restart every stream voter"),
                (lambda: records[0].update(identity="admin/" + coverage.STREAM_SUCCESSOR),
                 "lacks the successor's observation")):
            saved = copy.deepcopy((observation, records))
            change()
            with self.subTest(expected), self.assertRaisesRegex(coverage.CoverageError, expected):
                check()
            observation, records = saved

    def test_stream_append_reply_loss_replays_one_original_receipt_on_the_sdk_cell(self):
        symbol = "cellule::sdk::Storage::emit"
        append = f"52434231{'d' * 24}:4"
        records = [{"symbol": symbol, "identity": f"{append}/{symbol}", "observed": {"outcome": "committed"}}]
        observation = {"events": [{"kind": kind, "subjects": [append]}
                                  for kind in ("stream-append-reply-lost", "stream-append-receipt-replayed")]}
        entry, config = {"id": "outbox-inbox"}, {"backend": "cell-group-raft", "path": "sdk"}

        def check():
            coverage.check_stream_append_reply_loss({"records": records}, observation, entry, "retry", config)

        check()
        for change, expected in (
                (lambda: observation["events"].reverse(), "precede the replay"),
                (lambda: observation["events"].pop(), "precede the replay"),
                (lambda: observation["events"][1].update(subjects=[f"52434231{'e' * 24}:4"]), "precede the replay"),
                (lambda: [event.update(subjects=["c:4"]) for event in observation["events"]], "binding command"),
                (lambda: records[0]["observed"].update(outcome="observed"), "committed note"),
                (lambda: config.update(path="native"), "Only the sdk outbox cell")):
            saved = copy.deepcopy((observation, records, config))
            change()
            with self.subTest(expected), self.assertRaisesRegex(coverage.CoverageError, expected):
                check()
            observation, records, config = saved
        observation["events"].clear()
        config["path"] = "axum"
        check()

    def test_queue_owner_loss_requires_both_original_members_and_the_original_restart(self):
        events = [{"kind": kind, "subjects": [subject]} for kind, subject in (
            ("queue-crash-lease", "m1"), ("queue-crash-lease", "m2"),
            ("leader-killed", "old"),
            ("queue-crash-recovered", "m1"), ("queue-crash-recovered", "m2"),
            ("queue-crash-successor", "successor"), ("retained-restart", "old"),
        )]
        records = []
        for member, action, result in (("m1", "ack", "acknowledged"), ("m2", "retry", "dead-lettered")):
            symbol = f"cellule::sdk::queue::Message::{action}"
            state = f'{{"attempts":2,"generation":2,"settlement":"{result}","stale_refused":true}}'.encode()
            records.append({"identity": f"crash-batch/{member}/{symbol}", "symbol": symbol,
                            "observed": {"outcome": "observed", "state_sha256": coverage.sha(state)}})
        observation = {"groups": [{"history": "queue/b/1", "voters": ["old", "successor", "third"]}],
                       "events": events}
        config = {"backend": "cell-group-raft", "path": "sdk"}

        def check():
            coverage.check_queue_owner_loss({"records": records}, observation, {"id": "queue"}, "retry", config)

        check()
        events[4]["subjects"] = ["m1"]
        with self.assertRaisesRegex(coverage.CoverageError, "lost, duplicated or substituted"):
            check()
        events[4]["subjects"] = ["m2"]
        events[-1]["subjects"] = ["third"]
        with self.assertRaisesRegex(coverage.CoverageError, "restart the original owner"):
            check()
        events[-1]["subjects"] = ["old"]
        records.pop()
        with self.assertRaisesRegex(coverage.CoverageError, "lacks its successor settlement"):
            check()

    def test_queue_clock_binds_original_lease_and_delayed_delivery(self):
        def event(kind, *subjects):
            return {"kind": kind, "subjects": list(subjects)}

        def row(identity, symbol, state):
            return {"identity": f"{identity}/{symbol}", "symbol": symbol,
                    "expected": {"outcome": "observed", "state_sha256": coverage.sha(state)}}

        submit = row("clock-delay/delayed-one", "cellule::sdk::queue::Producer::send", b"1")
        lease = row("clock-lease/original", "cellule::sdk::queue::Event::ack_all",
                    b'{"attempts":2,"generation":2,"stale_refused":true}')
        seen = event("queue-lease-observed", "original")
        elected = event("clock-leader-changed", "old", "new")
        delayed = event("queue-delayed-delivered", "delayed-one")
        recovered = event("queue-lease-recovered", "original")
        complete = event("timer-recovered", "new")
        entry = {"id": "queue"}
        config = {"backend": "cell-group-raft", "path": "sdk"}

        def check(records, events, path="sdk"):
            groups = [{"history": "queue/b/1", "voters": ["old", "new", "third"]}]
            coverage.check_queue_clock({"records": records}, {"events": events, "groups": groups}, entry, "clock",
                                       {**config, "path": path})

        check([submit, lease], [seen, elected, delayed, recovered, complete])
        check([submit], [elected, delayed, complete], path="axum")
        with self.assertRaisesRegex(coverage.CoverageError, "original lease message ID"):
            check([submit, lease], [seen, elected, delayed, event("queue-lease-recovered", "new"), complete])
        with self.assertRaisesRegex(coverage.CoverageError, "unordered Queue timer evidence"):
            check([submit, lease], [elected, seen, delayed, recovered, complete])
        with self.assertRaisesRegex(coverage.CoverageError, "matching message outcome"):
            check([lease], [seen, elected, delayed, recovered, complete])
        with self.assertRaisesRegex(coverage.CoverageError, "successor of the original source group"):
            check([submit, lease], [seen, elected, delayed, recovered, event("timer-recovered", "old")])

    def test_kv_operator_replacement_requires_its_original_revision(self):
        revision = f"cg1:{'a' * 64}:2"
        size = coverage.KV_OPERATOR_VALUE_BYTES
        payload = f"{size}/{coverage.sha(b'v' * size)}"
        cut = f"{revision}/{payload}"
        record = {"symbol": "cellule::sdk::kv::EditIdentity",
                  "identity": f"kv-edit/{'a' * 64}/{'b' * 24}/1/{revision}",
                  "expected": {"outcome": "committed"}}
        events = [{"kind": kind, "subjects": subjects} for kind, subjects in (
            ("kv-edit-reply-lost", [cut]), ("leader-killed", ["old"]),
            ("retained-restart", ["joined"]), ("kv-edit-receipt-replayed", [cut]),
            ("kv-revision-recovered", [cut]))]

        def check():
            coverage.check_kv_operator_recovery({"records": [record]}, {"events": events},
                                                {"id": "kv-operator-revisions"}, "leader", {"path": "admin"})

        check()
        events[-1]["subjects"] = [f"cg1:{'a' * 64}:3/{payload}"]
        with self.assertRaisesRegex(coverage.CoverageError, "original qualified revision"):
            check()
        events[-1]["subjects"] = [f"{revision}/{size}/{'0' * 64}"]
        with self.assertRaisesRegex(coverage.CoverageError, "expected external value bytes"):
            check()
        events[0]["subjects"] = events[-1]["subjects"]
        with self.assertRaisesRegex(coverage.CoverageError, "expected external value bytes"):
            check()
        events[0]["subjects"] = [cut]
        events[-1]["subjects"] = [cut]
        events[-2]["subjects"] = [f"cg1:{'a' * 64}:3/{payload}"]
        with self.assertRaisesRegex(coverage.CoverageError, "original receipt"):
            check()
        events[-2]["subjects"] = [cut]
        signed = record["identity"]
        record["identity"] = f"kv-edit/{'c' * 64}/{'b' * 24}/1/{revision}"
        with self.assertRaisesRegex(coverage.CoverageError, "bind the signed request"):
            check()
        record["identity"] = signed
        record["symbol"] = "cellule::sdk::kv::RevisionCondition"
        with self.assertRaisesRegex(coverage.CoverageError, "committed edit"):
            check()

    def test_kv_operator_retry_requires_same_signed_edit_and_conflict(self):
        history = "a" * 64
        revision = f"cg1:{history}:2"
        identity = f"kv-edit/{history}/{'b' * 24}/1/{revision}"
        size = coverage.KV_OPERATOR_VALUE_BYTES
        cut = f"{revision}/{size}/{coverage.sha(b'v' * size)}"
        record = {"symbol": "cellule::sdk::kv::EditIdentity", "identity": identity,
                  "expected": {"outcome": "committed"}}
        events = [{"kind": kind, "subjects": [subject]} for kind, subject in (
            ("commit-reply-lost", identity), ("kv-edit-reply-lost", cut),
            ("kv-edit-receipt-replayed", cut), ("kv-edit-conflict-refused", identity),
            ("kv-revision-recovered", cut), ("same-id-reconciled", identity))]

        def check():
            coverage.check_kv_operator_recovery({"records": [record]}, {"events": events},
                                                {"id": "kv-operator-revisions"}, "retry", {"path": "admin"})

        check()
        events[3]["subjects"] = [f"kv-edit/{history}/{'c' * 24}/1/{revision}"]
        with self.assertRaisesRegex(coverage.CoverageError, "refuse changed input"):
            check()
        events[3]["subjects"] = [identity]
        swapped = f"kv-edit/{'c' * 64}/{'b' * 24}/1/{revision}"
        for index in (0, 3, 5):
            events[index]["subjects"] = [swapped]
        record["identity"] = swapped
        with self.assertRaisesRegex(coverage.CoverageError, "bind the signed request"):
            check()
        for index in (0, 3, 5):
            events[index]["subjects"] = [identity]
        record["identity"] = revision
        with self.assertRaisesRegex(coverage.CoverageError, "bind the signed request"):
            check()

    def test_kv_readback_requires_original_reads_and_the_restarted_voter(self):
        records = kv_readback_rows()
        events = [{"kind": "retained-restart", "subjects": ["joined"]},
                  {"kind": "kv-retained-readback", "subjects": ["joined"]}]

        def check():
            coverage.check_kv_retained_readback({"records": records}, {"events": events},
                                               {"id": "kv-binding"}, "leader")

        check()
        events[1]["subjects"] = ["survivor"]
        with self.assertRaisesRegex(coverage.CoverageError, "retained replacement process"):
            check()
        events[1]["subjects"] = ["joined"]
        stream = records[1]["observed"]
        stream.update(result_sha256="b" * 64, state_sha256="b" * 64)
        with self.assertRaisesRegex(coverage.CoverageError, "original values"):
            check()
        records[0]["observed"].update(stream)
        with self.assertRaisesRegex(coverage.CoverageError, "external stream bytes"):
            check()

    def test_kv_clock_recovery_requires_both_clock_cuts_and_the_newer_value(self):
        voters = ["original", "successor", "follower"]
        events, records = kv_clock_fixture("native", voters)
        groups = [{"history": "kv/group/initial", "voters": voters}]

        def check():
            coverage.check_kv_clock_recovery(
                {"records": records}, {"events": events, "groups": groups},
                {"id": "kv-binding"}, "clock", {"backend": "cell-group-raft", "path": "native"})

        check()
        removed = events.pop(-2)
        with self.assertRaisesRegex(coverage.CoverageError, "measured clock changes on all voters"):
            check()
        events.insert(-1, removed)
        events[-1]["subjects"] = ["substituted"]
        with self.assertRaisesRegex(coverage.CoverageError, "changed the original key"):
            check()
        events[-1]["subjects"] = ["case30/clock/native"]
        absent = next(event["kv_ttl"] for event in events if event["kind"] == "kv-ttl-absent")
        survived = events[-1]["kv_ttl"]
        for sample, changes, message in (
            (survived, {"voter": "follower"}, "sample the successor"),
            (survived, {"wall_after_ms": 54_000}, "measured clock change"),
            (absent, {"wall_after_ms": 24_000, "mono_after_ms": 2000}, "precede the original expiry"),
            (survived, {"old_expiry_floor_ms": 25_000}, "retain its deadline"),
            (survived, {"new_expiry_floor_ms": 30_000}, "before the new expiry"),
        ):
            with self.subTest(changes=changes):
                original = sample.copy()
                sample.update(changes)
                with self.assertRaisesRegex(coverage.CoverageError, message):
                    check()
                sample.update(original)
        # An otherwise valid time window cannot substitute an expiry that
        # differs from the one on the ordinary public list read.
        survived["new_expiry_floor_ms"] += 1000
        with self.assertRaisesRegex(coverage.CoverageError, "rearmed value, metadata or reported expiry"):
            check()
        survived["new_expiry_floor_ms"] -= 1000
        records[-1]["observed"]["result_sha256"] = coverage.sha(b"null")
        with self.assertRaisesRegex(coverage.CoverageError, "rearmed value"):
            check()

    def test_kv_ttl_requires_the_same_joint_offset_and_a_continuous_voter_clock(self):
        voters = ["original", "successor", "follower"]
        events, records = kv_clock_fixture("native", voters)
        observation = {"events": events, "groups": [{"history": "kv/group/initial", "voters": voters}]}

        def check():
            coverage.check_kv_clock_recovery(
                {"records": records}, observation, {"id": "kv-binding"}, "clock",
                {"backend": "cell-group-raft", "path": "native"})

        check()
        follower = events[-2]["clock"]
        follower["offset_after_ms"] += 1
        follower["wall_after_ms"] += 1
        with self.assertRaisesRegex(coverage.CoverageError, "one common offset"):
            check()
        follower["offset_after_ms"] -= 1
        follower["wall_after_ms"] -= 1
        follower["offset_before_ms"] -= 1
        follower["wall_before_ms"] -= 1
        with self.assertRaisesRegex(coverage.CoverageError, "prior offset"):
            check()

    def test_kv_clock_witness_must_cover_every_key_before_the_rewind(self):
        voters = ["original", "successor", "follower"]
        events, records = kv_clock_fixture("native", voters)
        groups = [{"history": "kv/group/initial", "voters": voters}]
        readback = next(event["kv_ttl"] for event in events if event["kind"] == "kv-ttl-absent")
        original = copy.deepcopy(readback["committed_expiry"])

        def check():
            coverage.check_kv_clock_recovery(
                {"records": records}, {"events": events, "groups": groups},
                {"id": "kv-binding"}, "clock", {"backend": "cell-group-raft", "path": "native"})

        check()
        for field, value, message in (
            ("index", 87, "advance the group"),
            ("cutoff_ms", None, "survived its committed cutoff"),
            ("rows", ["absent", "absent", "permanent"], "survived its committed cutoff"),
            ("rows", ["absent", {"expires_at": 23_900}, "absent"], "original key deadline"),
            ("rows", ["absent", "absent"], "cover every public path"),
        ):
            with self.subTest(field=field, value=value):
                readback["committed_expiry"] = copy.deepcopy(original)
                readback["committed_expiry"]["witness"][field] = value
                with self.assertRaisesRegex(coverage.CoverageError, message):
                    check()
        readback["committed_expiry"] = {**original, "observed_mono_ms": 1200}
        with self.assertRaisesRegex(coverage.CoverageError, "precede the bounded rewind"):
            check()
        readback["committed_expiry"] = {**original, "history": "kv/group/other"}
        with self.assertRaisesRegex(coverage.CoverageError, "original group history"):
            check()

    def test_kv_ttl_journal_requires_one_confirmation_per_coordinated_cut(self):
        voters = ["original", "successor", "follower"]
        events, _ = kv_clock_fixture("native", voters)
        observation = {"events": events, "processes": [{"id": voter} for voter in voters]}
        journal = []
        batch = None
        for event in events:
            kind = event["kind"]
            if kind in {"timer-recovered", "kv-ttl-rearmed"}:
                batch = event["sequence"]
            elif kind in coverage.KV_TTL_READBACKS:
                batch = None
            if kind in coverage.CLOCK_DIRECTIONS:
                journal.append(clock_journal_event(event, batch or event["sequence"]))
            elif kind in {"process-suspended", "process-resumed"}:
                action = "pause" if kind == "process-suspended" else "unpause"
                journal.append(docker_event("container", action, event["subjects"][0]))

        def check():
            coverage.check_journal(coverage.read_journal("\n".join(journal).encode()), observation)

        check()
        saved = journal[-1]
        call = json.loads(saved)
        call["timeNano"] += 1
        journal[-1] = json.dumps(call)
        with self.assertRaisesRegex(coverage.CoverageError, "one coordinated confirmation"):
            check()
        journal[-1] = saved
        original = journal[-3:]
        first_confirmation = json.loads(journal[-4])["timeNano"]
        journal[-3:] = [json.dumps({**json.loads(line), "timeNano": first_confirmation}) for line in original]
        with self.assertRaisesRegex(coverage.CoverageError, "after its preceding cut"):
            check()
        journal[-3:] = original
        journal.append(clock_journal_event(events[-2], 99))
        with self.assertRaisesRegex(coverage.CoverageError, "unobserved clock offset"):
            check()

    def test_sql_interruption_requires_the_same_parent_around_the_kill(self):
        outcome = {"outcome": "interrupted", "checkpoints": 2, "state_sha256": coverage.sha(b"1")}
        records = [{"identity": "original-parent", "expected": outcome,
                    "symbol": "cellule::sdk::sql::PreparedStatement::run"}]
        events = [{"kind": "dependent-commit-observed", "subjects": ["original-parent"]},
                  {"kind": "leader-killed", "subjects": ["owner"]},
                  {"kind": "parent-interrupted", "subjects": ["original-parent"]}]

        def check():
            coverage.check_held_sql_child({"records": records}, {"events": events},
                                          {"id": "sql-binding"}, "leader", {"path": "sdk"})

        check()
        events[2]["subjects"] = ["new-parent"]
        with self.assertRaisesRegex(coverage.CoverageError, "same parent interruption"):
            check()
        events[2]["subjects"] = ["original-parent"]
        events[0], events[1] = events[1], events[0]
        with self.assertRaisesRegex(coverage.CoverageError, "same parent interruption"):
            check()
        events[0], events[1] = events[1], events[0]
        outcome["checkpoints"] = 3
        with self.assertRaisesRegex(coverage.CoverageError, "combined prepare/open and arm checkpoints"):
            check()
        outcome["checkpoints"] = 2
        outcome["state_sha256"] = coverage.sha(b"2")
        with self.assertRaisesRegex(coverage.CoverageError, "one dependent SQL commit"):
            check()
        records.clear()
        with self.assertRaisesRegex(coverage.CoverageError, "one interrupted parent"):
            check()

    def test_journal_must_record_each_physical_fault(self):
        self.journal = [line for line in self.journal if json.loads(line)["Action"] != "kill"]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks leader-killed"):
            self.check()

    def test_journal_must_record_the_joining_process_start(self):
        replacement = next(event for event in self.observations["events"] if event["kind"] == "voter-replaced")
        removed, joining = replacement["subjects"]
        self.journal = [line.replace(joining, removed) for line in self.journal]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks voter-replaced standby start"):
            self.check()
        replacement["subjects"] = [removed, self.observations["groups"][0]["voters"][1]]
        with self.assertRaisesRegex(coverage.CoverageError, "add a new member"):
            self.check()

    def test_both_group_histories_need_their_own_replacement_cuts(self):
        first, second = self.observations["groups"]
        second["replacement"] = first["replacement"]
        with self.assertRaisesRegex(coverage.CoverageError, "Invalid quorum membership cut"):
            self.check()
        del second["replacement"]
        with self.assertRaisesRegex(coverage.CoverageError, "replicated group fields"):
            self.check()

    def test_retained_voter_must_keep_the_joined_membership(self):
        proof = self.observations["groups"][1]["replacement"]
        proof["retained"]["index"] = proof["joined"]["index"] - 1
        with self.assertRaisesRegex(coverage.CoverageError, "Retained voter lacks"):
            self.check()

    def test_retained_restart_requires_the_joined_process_to_stop(self):
        joining = self.observations["groups"][0]["replacement"]["joined"]["responder"]
        self.journal = [line for line in self.journal if not (
            json.loads(line)["Action"] == "die" and json.loads(line)["Actor"]["ID"] == joining)]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks retained-restart"):
            self.check()

    def test_retained_restart_can_follow_the_same_voters_verified_kill(self):
        old, other = [process["id"] for process in self.observations["processes"][:2]]
        killed = {"kind": "leader-killed", "subjects": [old]}
        restarted = {"kind": "retained-restart", "subjects": [old]}
        suspended = {"kind": "process-suspended", "subjects": [other]}
        journal = [
            self.event("container", "start", old),
            self.event("container", "kill", old, signal="9"),
            self.event("container", "die", old, exitCode="137"),
        ]
        start = self.event("container", "start", old)
        pause = self.event("container", "pause", other)

        def check(events, tail):
            observation = {**self.observations, "events": events}
            coverage.check_journal(coverage.read_journal("\n".join(journal + tail).encode()), observation)

        check([killed, restarted], [start])
        check([killed, suspended, restarted], [pause, start])
        refused = (
            ("no later start", [killed, restarted], []),
            ("another voter started", [killed, restarted], [self.event("container", "start", other)]),
            ("start reused", [killed, restarted, restarted], [start]),
            ("start out of order", [killed, suspended, restarted], [start, pause]),
            ("container destroyed", [killed, restarted], [self.event("container", "destroy", old), start]),
        )
        for description, events, tail in refused:
            with self.subTest(description), self.assertRaisesRegex(coverage.CoverageError, "lacks retained-restart"):
                check(events, tail)

    def test_suspension_needs_the_same_voter_in_both_observations_and_docker_events(self):
        first, second = [process["id"] for process in self.observations["processes"][:2]]
        events = self.observations["events"]
        sequence = events[-1]["sequence"]
        events += [{"sequence": sequence + 1, "kind": "process-suspended", "subjects": [first]},
                   {"sequence": sequence + 2, "kind": "process-resumed", "subjects": [first]}]
        pause = self.event("container", "pause", first)
        unpause = self.event("container", "unpause", first)
        self.journal += [pause, unpause]
        self.check()

        self.journal[-1] = self.event("container", "unpause", second)
        with self.assertRaisesRegex(coverage.CoverageError, "lacks process-resumed"):
            self.check()
        self.journal[-2:] = [unpause, pause]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks process-resumed"):
            self.check()
        self.journal[-2:] = [pause, unpause]
        events[-1]["subjects"] = [second]
        with self.assertRaisesRegex(coverage.CoverageError, "preceding suspension of the same voter"):
            self.check()
        events.pop()
        with self.assertRaisesRegex(coverage.CoverageError, "suspension has no matching resume"):
            self.check()

    def test_voter_clock_jump_requires_matching_samples_and_runner_readback(self):
        first, second = [p["id"] for p in self.observations["processes"][:2]]
        event = {"sequence": self.observations["events"][-1]["sequence"] + 1,
                 "kind": "clock-forward", "subjects": [first], "clock": clock_cut(-200, 150)}
        self.observations["events"].append(event)
        self.journal.append(self.event("runner-clock", "offset", first, before="-200", after="150"))
        self.check()
        event["clock"]["wall_after_ms"] -= 350
        with self.assertRaisesRegex(coverage.CoverageError, "prove the requested jump"):
            self.check()
        event["clock"] = clock_cut(-200, 150)
        for subject, after in ((second, "150"), (first, "151")):
            self.journal[-1] = self.event("runner-clock", "offset", subject, before="-200", after=after)
            with self.assertRaisesRegex(coverage.CoverageError, "lacks clock-forward offset readback"):
                self.check()

    def test_storage_bridge_detach_cannot_prove_a_raft_partition(self):
        self.journal = [line.replace('"cprim-synthetic"', '"cprim-synthetic-objects"')
                        if json.loads(line)["Type"] == "network" else line for line in self.journal]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks quorum-refused"):
            self.check()

    def test_journal_must_keep_the_observed_fault_order(self):
        # Docker started the voter before it was killed, so the observed
        # restart after the kill never happened.
        restart = self.journal.pop(next(index for index, line in enumerate(self.journal) if index > 0
                                        and json.loads(line)["Action"] == "start"))
        self.journal.insert(1, restart)
        with self.assertRaisesRegex(coverage.CoverageError, "Docker journal lacks"):
            self.check()

    def test_a_retained_voter_restart_cannot_substitute_for_standby_start(self):
        standby = self.observations["processes"][3]["id"]
        leader = self.observations["processes"][0]["id"]
        index = next(i for i, line in enumerate(self.journal) if json.loads(line)["Actor"]["ID"] == standby)
        self.journal[index] = self.event("container", "start", leader, **{coverage.SLOT_ROLE_LABEL: "standby"})
        with self.assertRaisesRegex(coverage.CoverageError, "voter-replaced standby start"):
            self.check()
        self.journal[index] = self.event("container", "start", standby, **{coverage.SLOT_ROLE_LABEL: "voter"})
        with self.assertRaisesRegex(coverage.CoverageError, "voter-replaced standby start"):
            self.check()

    def test_replacement_cannot_claim_two_initial_voters(self):
        replacement = next(event for event in self.observations["events"] if event["kind"] == "voter-replaced")
        replacement["subjects"] = [process["id"] for process in self.observations["processes"][:2]]
        with self.assertRaisesRegex(coverage.CoverageError, "remove an initial voter and add a new member"):
            self.check()

    def test_development_run_is_never_evidence(self):
        self.context["platform"] = self.observations["platform"] = "development"
        with self.assertRaisesRegex(coverage.CoverageError, "not primitive evidence"):
            self.check(journal=False)
        self.assertEqual(self.check(journal=False, development=True)["platform"], "development")
        with self.assertRaisesRegex(coverage.CoverageError, "only a Docker run has one"):
            self.check(development=True)

    def test_observed_platform_must_be_the_runners(self):
        self.context["platform"] = "development"
        with self.assertRaisesRegex(coverage.CoverageError, "another platform"):
            self.check(journal=False, development=True)
        self.context["platform"], self.observations["platform"] = "docker", "development"
        with self.assertRaisesRegex(coverage.CoverageError, "Only constrained Docker observations"):
            self.check()

    def test_rustfs_outage_needs_the_rustfs_containers_events(self):
        rustfs = "7" * 64
        observation = {"processes": self.observations["processes"],
                       "events": [{"sequence": 1, "kind": "rustfs-unavailable", "subjects": ["rustfs"]},
                                  {"sequence": 2, "kind": "rustfs-returned", "subjects": ["rustfs"]}]}
        role = {coverage.ROLE_LABEL: "rustfs"}
        outage = [self.event("container", "die", rustfs, exitCode="0", **role),
                  self.event("container", "start", rustfs, **role)]
        coverage.check_journal(coverage.read_journal("\n".join(outage).encode()), observation)
        voter = self.observations["processes"][0]["id"]
        wrong = [self.event("container", "die", voter, exitCode="0"), self.event("container", "start", voter)]
        with self.assertRaisesRegex(coverage.CoverageError, "lacks rustfs-unavailable"):
            coverage.check_journal(coverage.read_journal("\n".join(wrong).encode()), observation)

    def test_omitted_operation_refuses(self):
        self.ledger["records"].pop()
        with self.assertRaisesRegex(coverage.CoverageError, "omits or substitutes"):
            self.check()

    def test_marker_must_bind_the_written_artifacts(self):
        marker = {"cell": self.cell, "source_revision": self.revision, "configuration": self.config,
                  "observations_sha256": "0" * 64, "ledger_sha256": "0" * 64}
        with self.assertRaisesRegex(coverage.CoverageError, "lacks matching"):
            self.check(marker)

    def test_mislabeled_context_refuses(self):
        self.context["scenario"] = "retry"
        with self.assertRaisesRegex(coverage.CoverageError, "mislabels"):
            self.check()

    def test_observed_processes_must_be_the_runners(self):
        self.observations["processes"] = copy.deepcopy(self.observations["processes"])
        self.observations["processes"][0]["cgroup"] = "elsewhere"
        with self.assertRaisesRegex(coverage.CoverageError, "differ from the runner"):
            self.check()


if __name__ == "__main__":
    unittest.main()
