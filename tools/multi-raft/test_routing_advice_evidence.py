# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Synthetic refusal tests; these fixtures establish no runtime qualification."""

import copy
import hashlib
import json
import unittest

from routing_advice_evidence import BOOT, FAULTS, REMOVED, TLS, WIRE, advice_observations


def peer(node, disk, process):
    return {"node": bytes([node] * 16).hex(), "disk": bytes([disk] * 16).hex(),
            "process": bytes([process] * 16).hex(), "label": f"node-{node}",
            "query_address": "127.0.0.1:1234", "server_name": "localhost"}


def endpoint(value, member):
    return {**{field: list(bytes.fromhex(value[field])) for field in ("node", "disk", "process")},
            "label": value["label"], "member": member}


def rows(tls=False):
    result = []
    for mode in (False, True):
        for caller_index, caller in enumerate(("Sdk", "Native", "Axum")):
            for fault_index, fault in enumerate((None,) if tls else FAULTS):
                ordinal = caller_index * (1 if tls else len(FAULTS)) + fault_index
                before = ordinal + 1
                row = {"schema": 1, "case": (TLS if tls else WIRE).removeprefix("rustfs_"),
                       "extents": mode, "ingress": caller, "callbacks_before": before,
                       "callbacks_after_refusal": before, "callbacks_after_replay": before + 1,
                       "sql_stages_before": 10, "sql_stages_after_refusal": 10,
                       "required_durability": "S3", "achieved_durability": "S3",
                       "result_be": (before + 1).to_bytes(8, "big").hex(),
                       "request_timeout_ms": 5000, "retry_until_ms": 100000,
                       "command": {"client": "fa" * 16, "sequence": ordinal + 2},
                       "issuer": peer(4, 14, 24), "origin": peer(7, 17, 27),
                       "membership_revision": 1, "configuration_digest": "09" * 32,
                       "failure": {"ambiguous": True, "failure": "original identity; unavailable"},
                       "proven_rejections_before": 2, "proven_rejections_after_refusal": 2,
                       "routing_before": [10, 5, 1, 1, 10, 5],
                       "routing_after_refusal": [11, 6, 1, 2, 11, 5]}
                if tls:
                    row.update(untrusted_certificate_sha256="aa" * 32, tls_attempts_before=ordinal,
                               tls_attempts_after=ordinal + 1,
                               certificate_rejections=["AlertReceived(UnknownCA)"],
                               rpc_requests_before=ordinal, rpc_requests_after_refusal=ordinal,
                               term=3, version="exact version", witness="exact witness",
                               version_token="authenticated token")
                else:
                    row.update(fault=fault, seed_term=1000, seed_member=1, term_unchanged=True,
                               receipt={"version": "exact version", "witness": "exact witness", "token": "token"})
                    if fault in ("NonMember", "Configuration", "LowerTerm", "ConflictingTerm"):
                        row["proven_rejections_after_refusal"] = 3
                    request = (b"CLGCCQ01" + bytes.fromhex(row["command"]["client"])
                               + row["command"]["sequence"].to_bytes(8, "big")
                               + (1).to_bytes(8, "big") + b"\x07" * 32
                               + (9).to_bytes(2, "big") + b"Increment" + b"\x08" * 32 + b"\x02"
                               + row["retry_until_ms"].to_bytes(8, "big")
                               + (1234).to_bytes(8, "big") + b"\x06" * 32
                               + (4999).to_bytes(8, "big") + (8).to_bytes(4, "big") + (1).to_bytes(8, "big"))
                    group = [[value] * 16 for value in (1, 2, 3, 4)]
                    history = copy.deepcopy(group)
                    if fault.startswith("Foreign"):
                        history[FAULTS.index(fault)] = [251] * 16
                    term = 999 if fault == "LowerTerm" else 1000 if fault == "ConflictingTerm" else 1001
                    response = (b"CLGCCS01\x01\x01" + bytes(n for part in history for n in part)
                                + (1).to_bytes(8, "big")
                                + (b"\xfb" * 32 if fault == "Configuration" else b"\x09" * 32)
                                + term.to_bytes(8, "big") + (99 if fault == "NonMember" else 2).to_bytes(8, "big")
                                + b"\x0c" + (2).to_bytes(8, "big"))
                    route = {"purpose": "Command", "scope": {"kind": "Shared", "identity": {
                        "group": group, "cell": "Counter:one", "incarnation": [5] * 16}},
                        "schema": [9] * 32, "source": endpoint(row["origin"], None),
                        "target": endpoint(row["issuer"], "1")}
                    reverse = copy.deepcopy(route)
                    reverse["source"], reverse["target"] = reverse["target"], reverse["source"]
                    if fault == "WrongProcess":
                        reverse["source"]["process"] = [251] * 16
                    row["wire_requests"] = [{
                        "fault": fault, "client": row["command"]["client"], "sequence": row["command"]["sequence"],
                        "request": request.hex(), "input_sha256": hashlib.sha256(request).hexdigest(),
                        "route": route, "request_header": {"route": route, "sequence": "1",
                                                         "digest": list(hashlib.sha256(request).digest())},
                        "request_authenticator": "cc" * 32, "response": response.hex(),
                        "response_header": {"route": reverse, "sequence": "1", "request": [204] * 32,
                                            "digest": list(hashlib.sha256(response).digest())},
                        "response_authenticator": ("bb" if fault == "WrongExporter" else "aa") * 32,
                        "expected_authenticator": "aa" * 32,
                    }]
                result.append(row)
    return result


def output(values, tls=False):
    prefix = "WIRE_TLS_AUTHORITY_EVIDENCE " if tls else "WIRE_ADVICE_EVIDENCE "
    return "\n".join(prefix + json.dumps(row) for row in values)


def boot_rows():
    result = []
    for mode in (False, True):
        for caller in ("Sdk", "Native", "Axum"):
            row = copy.deepcopy(rows()[0])
            row.update(case=BOOT.removeprefix("rustfs_"), ingress=caller, extents=mode,
                       fault="Control", term=900, elapsed_ms=250, trust_revision=10,
                       old_issuer=copy.deepcopy(row["issuer"]), current_issuer=peer(4,14,25),
                       routing_before_recovery=[20,6,1,2,15,8], routing_after_recovery=[21,6,1,2,16,8],
                       routing_before_replay=[21,6,1,2,16,8], routing_after_replay=[22,6,1,2,17,8],
                       version="exact", witness="exact", token="exact", old_tail_result="tail_written")
            row["current_issuer"]["query_address"] = "127.0.0.1:1235"
            boot = {"catalog":"ab"*32, "fleet":"cd"*16, "node":row["issuer"]["node"],
                    "disk":row["issuer"]["disk"], "engine":"ef"*16, "boot":"22"*16,
                    "process":"33"*16, "epoch":1, "join_key_sha256":"44"*32}
            row["old_boot"] = boot
            row["current_boot"] = {**boot,"boot":"55"*16,"process":"66"*16,"epoch":2,
                                   "join_key_sha256":"77"*32}
            frame = row["wire_requests"][0]
            frame["fault"] = "Control"
            group = frame["route"]["scope"]["identity"]["group"]
            body = (b"CLGCCS01\x01\x01" + bytes(n for part in group for n in part)
                    + (1).to_bytes(8,"big") + bytes.fromhex(row["configuration_digest"])
                    + (1001).to_bytes(8,"big") + (1).to_bytes(8,"big") + b"\x0c" + (1).to_bytes(8,"big"))
            frame["response"] = body.hex()
            frame["response_header"]["digest"] = list(hashlib.sha256(body).digest())
            row["held_prefix_bytes"] = 20 + len(json.dumps(frame["response_header"],ensure_ascii=False,
                                                          separators=(",",":")).encode()) + 32 + len(body)-1
            result.append(row)
    return result


def boot_output(values):
    return "\n".join("WIRE_BOOT_AUTHORITY_EVIDENCE " + json.dumps(row) for row in values)


def removed_rows():
    result = []
    for mode in (False,True):
        for caller in ("Sdk","Native","Axum"):
            row = copy.deepcopy(rows()[0])
            row.update(case=REMOVED.removeprefix("rustfs_"),extents=mode,ingress=caller,
                       fault="RemovedMember",removed_member=2,removed_peer=peer(2,12,22),
                       previous_voters=[1,2,3],current_voters=[1,3,5],
                       current_voters_outgoing=[],current_learners=[],current_learners_next=[],current_auto_leave=False,
                       previous_membership_revision=1,membership_revision=2,membership_revision_after=2,
                       removed_replica_in_configuration=False,removed_replica_member=2,
                       removed_name_resolved=True,
                       removed_name_without_grant_refused=True,
                       term=896,term_after=896,version="exact",witness="exact",token="exact",
                       replay_token="refreshed",token_observation_version="exact",token_observation_witness="exact",
                       replay_token_observation_version="exact",replay_token_observation_witness="exact",
                       replacement_leader=5,replacement_served_by=5,replacement_result_be=(1).to_bytes(8,"big").hex(),
                       replacement_version="original",original_version="original",replacement_token="original-proof",
                       directory_before="ab"*32,directory_after="ab"*32,
                       failure={"ambiguous":False,"failure":"NotLeader"},proven_rejections_after_refusal=3)
            frame=row["wire_requests"][0]
            frame["fault"]="RemovedMember"
            group=frame["route"]["scope"]["identity"]["group"]
            body=(b"CLGCCS01\x01\x01" + bytes(n for part in group for n in part)
                  + (2).to_bytes(8,"big") + bytes.fromhex(row["configuration_digest"])
                  + (1001).to_bytes(8,"big") + (2).to_bytes(8,"big") + b"\x0c" + (2).to_bytes(8,"big"))
            frame["response"]=body.hex()
            frame["response_header"]["digest"]=list(hashlib.sha256(body).digest())
            result.append(row)
    return result


def removed_output(values):
    return "\n".join("WIRE_REMOVED_AUTHORITY_EVIDENCE " + json.dumps(row) for row in values)


class AdviceEvidenceTests(unittest.TestCase):
    def test_fixed_backend_suite_uses_strict_advice_verifier(self):
        import cell_groups
        self.assertEqual(cell_groups.SUITES["routing-advice"][0],
                         "native_cell_groups_routing_optimization")
        self.assertEqual(cell_groups.SUITES["routing-advice"][1], (WIRE, TLS))
        for tls in (False, True):
            values = rows(tls)
            self.assertEqual(cell_groups.routing_observations(output(values, tls), TLS if tls else WIRE),
                             (values, 6))

    def test_complete_wire_and_tls_contracts(self):
        for tls in (False, True):
            values = rows(tls)
            self.assertEqual(advice_observations(output(values, tls), TLS if tls else WIRE), (values, 6))

    def test_missing_duplicate_or_replaced_configuration_refuses(self):
        for tls in (False, True):
            values = rows(tls)
            for corrupt in (values[:-1], values + [values[0]], values[:-1] + [values[0]]):
                with self.subTest(tls=tls), self.assertRaises(ValueError):
                    advice_observations(output(corrupt, tls), TLS if tls else WIRE)

    def test_schema_identity_admission_and_proof_corruption_refuse(self):
        changes = [("schema", True), ("extents", 0), ("callbacks_after_refusal", 2),
                   ("callbacks_after_replay", 3), ("sql_stages_after_refusal", 11),
                   ("achieved_durability", "Quorum"), ("request_timeout_ms", 6000),
                   ("result_be", "0000000000000003"), ("configuration_digest", "00" * 32),
                   ("command", {"client": "fa" * 16, "sequence": 3}),
                   ("failure", {"ambiguous": False, "failure": "unavailable"})]
        for tls in (False, True):
            for field, value in changes:
                values = rows(tls); values[0][field] = value
                with self.subTest(tls=tls, field=field), self.assertRaises(ValueError):
                    advice_observations(output(values, tls), TLS if tls else WIRE)

    def test_wire_bytes_header_mac_and_capture_corruption_refuse(self):
        for field, value in [("request", "00"), ("response", "00"), ("input_sha256", "00" * 32),
                             ("request_authenticator", "bad"), ("response_header", {}),
                             ("response_authenticator", "bb" * 32), ("request_header", {})]:
            values = rows(); values[0]["wire_requests"][0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                advice_observations(output(values), WIRE)

    def test_missing_discovery_and_false_exporter_fault_refuse(self):
        values = rows(); target = next(row for row in values if row["fault"] == "WrongExporter")
        target["wire_requests"][0]["response_authenticator"] = "aa" * 32
        with self.assertRaises(ValueError):
            advice_observations(output(values), WIRE)
        for fault, index in (("NonMember", 3), ("LowerTerm", 1)):
            values = rows(); target = next(row for row in values if row["fault"] == fault)
            target["routing_after_refusal"][index] = target["routing_before"][index]
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                advice_observations(output(values), WIRE)

    def test_same_length_advice_corruption_cannot_use_a_fault_label(self):
        for fault, offset in (("ForeignGroup", 42), ("ConflictingTerm", 121), ("NonMember", 129)):
            values = rows()
            target = next(row for row in values if row["fault"] == fault)
            frame = target["wire_requests"][0]
            body = bytearray.fromhex(frame["response"]); body[offset] ^= 1
            frame["response"] = body.hex()
            frame["response_header"]["digest"] = list(hashlib.sha256(body).digest())
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                advice_observations(output(values), WIRE)

    def test_forwarding_preserves_captured_inputs_beside_remaining_timeout(self):
        values = rows()
        first = values[0]["wire_requests"][0]
        second = copy.deepcopy(first)
        body = bytearray.fromhex(second["request"])
        # This byte is in captured randomness, outside the business input and
        # per-attempt timeout. Header/payload digests are independently updated.
        body[-21] ^= 1
        second["request"] = body.hex()
        second["input_sha256"] = hashlib.sha256(body).hexdigest()
        second["request_header"]["digest"] = list(hashlib.sha256(body).digest())
        values[0]["wire_requests"].append(second)
        with self.assertRaises(ValueError):
            advice_observations(output(values), WIRE)

    def test_tls_requires_certificate_alert_without_rpc_entry(self):
        for field, value in [("certificate_rejections", []), ("certificate_rejections", ["UnexpectedEof"]),
                             ("tls_attempts_after", 0), ("rpc_requests_after_refusal", 1),
                             ("proven_rejections_after_refusal", 3), ("version_token", "")]:
            values = rows(True); values[0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                advice_observations(output(values, True), TLS)

    def test_forwarding_cannot_renew_the_remaining_window(self):
        values = rows()
        second = copy.deepcopy(values[0]["wire_requests"][0])
        body = bytearray.fromhex(second["request"])
        body[-20:-12] = (5000).to_bytes(8, "big")
        second["request"] = body.hex()
        second["input_sha256"] = hashlib.sha256(body).hexdigest()
        second["request_header"]["digest"] = list(hashlib.sha256(body).digest())
        values[0]["wire_requests"].append(second)
        with self.assertRaises(ValueError):
            advice_observations(output(values), WIRE)

    def test_unknown_case_or_empty_output_refuses(self):
        for case in (WIRE, TLS, "rustfs_unknown"):
            with self.subTest(case=case), self.assertRaises(ValueError):
                advice_observations("", case)


class BootEvidenceTests(unittest.TestCase):
    def test_complete_boot_cut_and_observed_socket_outcomes(self):
        values = boot_rows()
        self.assertEqual(advice_observations(boot_output(values), BOOT), (values, 6))
        values[0]["old_tail_result"] = "tail_refused: ConnectionReset"
        self.assertEqual(advice_observations(boot_output(values), BOOT), (values, 6))
        import cell_groups
        self.assertEqual(cell_groups.SUITES["routing-boot"][1], (BOOT,))
        self.assertEqual(cell_groups.routing_observations(boot_output(values), BOOT), (values, 6))

    def test_missing_or_duplicate_boot_profile_refuses(self):
        values = boot_rows()
        for candidate in (values[:-1], values[:-1] + [values[0]]):
            with self.assertRaises(ValueError):
                advice_observations(boot_output(candidate), BOOT)

    def test_unchanged_boot_or_wrong_owner_refuses(self):
        for field, value in (("epoch",1),("process","33"*16),("boot","22"*16),
                             ("join_key_sha256","44"*32),("engine","aa"*16),("epoch",True)):
            values=boot_rows(); values[0]["current_boot"][field]=value
            with self.subTest(field=field), self.assertRaises(ValueError):
                advice_observations(boot_output(values), BOOT)

    def test_missing_wire_cut_deadline_or_refusal_evidence_refuses(self):
        for field,value in (("old_tail_result",None),("held_prefix_bytes",0),("elapsed_ms",5000),
                            ("trust_revision",0),("wire_requests",[]),("proven_rejections_after_refusal",3),
                            ("failure",{"ambiguous":False,"failure":"unavailable"})):
            values=boot_rows(); values[0][field]=value
            with self.subTest(field=field), self.assertRaises(ValueError):
                advice_observations(boot_output(values), BOOT)

    def test_recovery_and_replay_each_use_current_cache(self):
        for phase in ("recovery","replay"):
            for index in (0,1,2,3,4):
                values=boot_rows(); values[0]["routing_after_"+phase][index]+=1
                with self.subTest(phase=phase,index=index), self.assertRaises(ValueError):
                    advice_observations(boot_output(values),BOOT)

    def test_new_process_cannot_masquerade_as_held_old_reply(self):
        values=boot_rows()
        values[0]["wire_requests"][0]["response_header"]["route"]["source"]["process"]=[25]*16
        with self.assertRaises(ValueError):
            advice_observations(boot_output(values),BOOT)

    def test_old_reply_has_no_unrelated_status_fault(self):
        values = boot_rows()
        frame = values[0]["wire_requests"][0]
        body = bytearray.fromhex(frame["response"])
        body[-1] ^= 1
        frame["response"] = body.hex()
        frame["response_header"]["digest"] = list(hashlib.sha256(body).digest())
        with self.assertRaises(ValueError):
            advice_observations(boot_output(values), BOOT)


class RemovedEvidenceTests(unittest.TestCase):
    def test_complete_actual_removal_contract_and_fixed_suite(self):
        import cell_groups
        values=removed_rows()
        self.assertEqual(advice_observations(removed_output(values),REMOVED),(values,6))
        self.assertEqual(cell_groups.SUITES["routing-removed"][1],(REMOVED,))
        self.assertEqual(cell_groups.routing_observations(removed_output(values),REMOVED),(values,6))

    def test_missing_or_duplicate_removed_profile_refuses(self):
        values=removed_rows()
        for candidate in (values[:-1],values[:-1]+[values[0]]):
            with self.assertRaises(ValueError):
                advice_observations(removed_output(candidate),REMOVED)

    def test_a_removed_label_cannot_replace_membership_and_physical_proof(self):
        for field,value in (("current_voters",[1,2,3]),("previous_voters",[1,3,5]),
                            ("removed_replica_in_configuration",True),("removed_replica_member",3),
                            ("removed_name_resolved",False),
                            ("removed_name_without_grant_refused",False),
                            ("previous_membership_revision",2),("current_voters_outgoing",[2]),
                            ("current_learners_next",[2]),("current_auto_leave",True),
                            ("removed_member",99),("seed_member",2)):
            values=removed_rows();values[0][field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):
                advice_observations(removed_output(values),REMOVED)

    def test_authenticated_single_attempt_preserves_non_commit_proof(self):
        for field,value in (("failure",{"ambiguous":True,"failure":"Unavailable"}),
                            ("proven_rejections_after_refusal",2),("callbacks_after_refusal",2),
                            ("sql_stages_after_refusal",11)):
            values=removed_rows();values[0][field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):
                advice_observations(removed_output(values),REMOVED)

    def test_one_targeted_membership_repair_preserves_range(self):
        for index in (0,2,3,4):
            values=removed_rows();values[0]["routing_after_refusal"][index]+=1
            with self.subTest(index=index),self.assertRaises(ValueError):
                advice_observations(removed_output(values),REMOVED)
        values=removed_rows();values[0]["directory_after"]="cd"*32
        with self.assertRaises(ValueError):
            advice_observations(removed_output(values),REMOVED)

    def test_reply_must_name_the_actual_removed_member(self):
        values=removed_rows();frame=values[0]["wire_requests"][0]
        body=bytearray.fromhex(frame["response"]);body[122:130]=(99).to_bytes(8,"big")
        frame["response"]=body.hex();frame["response_header"]["digest"]=list(hashlib.sha256(body).digest())
        with self.assertRaises(ValueError):
            advice_observations(removed_output(values),REMOVED)

    def test_changed_term_configuration_or_s3_result_refuses(self):
        for field,value in (("term_after",897),("membership_revision_after",3),
                            ("achieved_durability","Quorum"),("token",""),("result_be","00"*8)):
            values=removed_rows();values[0][field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):
                advice_observations(removed_output(values),REMOVED)


    def test_current_client_membership_is_proven_by_the_new_voter(self):
        for field,value in (("replacement_leader",1),("replacement_served_by",1),
                            ("replacement_result_be","00"*8),("replacement_version","different"),
                            ("original_version","different"),("replacement_token","")):
            values=removed_rows();values[0][field]=value
            with self.subTest(field=field),self.assertRaises(ValueError):
                advice_observations(removed_output(values),REMOVED)


    def test_refreshed_tokens_keep_exact_authenticated_progress(self):
        values=removed_rows()
        self.assertNotEqual(values[0]["token"],values[0]["replay_token"])
        self.assertEqual(advice_observations(removed_output(values),REMOVED),(values,6))
        for field in ("token_observation_version","token_observation_witness",
                      "replay_token_observation_version","replay_token_observation_witness","replay_token"):
            values=removed_rows();values[0][field]=""
            with self.subTest(field=field),self.assertRaises(ValueError):
                advice_observations(removed_output(values),REMOVED)
