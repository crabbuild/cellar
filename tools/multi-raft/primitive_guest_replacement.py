# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Operator and quorum observations for a measured guest voter replacement."""

import json
import re
import secrets
import shlex
import time

from primitive_lab import FLEET, INITIAL_VOTERS, RunnerError, require


ORIGINAL = tuple(range(INITIAL_VOTERS))
STANDBY = INITIAL_VOTERS
HISTORY = re.compile(r"(probe|sql)/([0-9a-f]{32})/([0-9a-f]{32})")
TOKEN = re.compile(r"[0-9a-f]{64}")
GET = object()
MOVEMENT_SECONDS = 160
POLL_SECONDS = 0.4


def _request(platform, slot, path, *, payload=GET, admin=False, deadline):
    timeout = min(45 if admin else 5, int((deadline - time.monotonic()) * 1000) / 1000)
    require(timeout > 0, "Guest replacement request budget expired")
    token = platform.secrets["token"]
    require(isinstance(token, str) and TOKEN.fullmatch(token) is not None,
            "Invalid packaged guest operator token")
    address = platform.address(slot, "admin" if admin else "ingress")
    url = shlex.quote(f"http://{address}{path}")
    command = (
        f"curl --noproxy '*' --silent --show-error --max-time {timeout:.3f} "
        f"--max-filesize 65536 --write-out '\n%{{http_code}}' {url}"
    )
    if payload is not GET:
        command += (
            " --header 'content-type: application/json' --data-binary "
            + shlex.quote(json.dumps(payload))
        )
    command += f''' --config - <<'END_CONFIG'
header = "Authorization: Bearer {token}"
END_CONFIG
'''
    code, output, _ = platform.lab.guest(command, timeout=timeout + 2)
    require(time.monotonic() < deadline, "Guest replacement request exceeded its deadline")
    if code:
        return None, None
    body, separator, result = output.rpartition(b"\n")
    require(separator and len(result) == 3 and result.isdigit(), "Invalid guest operator HTTP response")
    status = int(result)
    return status, json.loads(body) if status == 200 else None


def _available(platform, slot, path, *, payload=GET, admin=False, deadline):
    while time.monotonic() < deadline:
        status, body = _request(platform, slot, path, payload=payload, admin=admin, deadline=deadline)
        if status == 200:
            require(isinstance(body, dict), f"Invalid guest operator result for {path}")
            return body
        require(status in (None, 503), f"Guest operator {path} refused: HTTP {status}")
        time.sleep(min(POLL_SECONDS, max(0, deadline - time.monotonic())))
    raise RunnerError(f"Guest operator {path} did not respond before its deadline")


def _process(platform, slot):
    voter = platform.voters[slot]
    process = voter["plan"]["id"]
    require(voter["slot"] == slot and voter["container"] == process,
            f"Guest slot {slot} has no matching planned process")
    return process


def matches_voters(voters, expected):
    """Raft's voter set has no wire order. Compare every exact member once."""
    return (isinstance(voters, list) and all(type(voter) is int for voter in voters)
            and sorted(voters) == sorted(expected))


def membership(platform, slot, history, slots, *, deadline):
    """Read an authenticated quorum cut from the physical responder in slots."""
    identity = HISTORY.fullmatch(history) if isinstance(history, str) else None
    require(identity is not None, "Invalid packaged guest group history")
    require(len(slots) == INITIAL_VOTERS and len(set(slots)) == INITIAL_VOTERS
            and all(type(index) is int and 0 <= index <= STANDBY for index in slots)
            and slot in slots, "Guest membership requires three planned voters and its exact responder")
    namespace, group, incarnation = identity.groups()
    proof = _available(platform, slot, f"/membership/{namespace}", deadline=deadline)
    members = proof.get("voters")
    require(proof.get("namespace") == namespace and proof.get("group") == group
            and proof.get("incarnation") == incarnation
            and proof.get("node") == platform.voters[slot]["identity"]["node"]
            and type(proof.get("member")) is int and proof["member"] == slot + 1
            and matches_voters(members, [index + 1 for index in slots])
            and all(proof.get(field) == [] for field in ("outgoing", "learners", "learners_next")),
            f"Guest membership on slot {slot} does not prove the exact settled RF3 group {history}")
    require(all(type(proof.get(field)) is int and proof[field] > 0
                for field in ("term", "index", "revision"))
            and proof["index"] >= proof["revision"], "Invalid guest membership quorum position")
    return {"history": history, "responder": _process(platform, slot),
            "voters": [_process(platform, index) for index in sorted(slots)],
            **{field: proof[field] for field in ("term", "index", "revision")}}


def _boot_hex(boot, field, size):
    value = boot.get(field)
    require(isinstance(value, list) and len(value) == size
            and all(type(byte) is int and 0 <= byte < 256 for byte in value) and any(value),
            f"Invalid standby attestation {field}")
    return bytes(value).hex()


def _standby_attestation(platform, admitted, history, slots, *, deadline):
    standby = platform.voters[STANDBY]
    process = _process(platform, STANDBY)
    require(standby.get("admitted") is True and admitted.get("process") == process,
            "Replacement requires the admitted measured standby")
    capacity = admitted["capacity"]
    boot = capacity["boot"]
    view = _available(platform, STANDBY, "/observe", deadline=deadline)
    require(view.get("slot") == STANDBY and view.get("standby") is True
            and view.get("mode") == "managed" and view.get("node") == standby["identity"]["node"]
            and _boot_hex(boot, "node", 16) == view["node"]
            and _boot_hex(boot, "disk", 16) == standby["identity"]["disk"]
            and _boot_hex(boot, "process", 16) == view.get("process")
            and capacity.get("evidence_reference") == f"docker:{process}",
            "Replacement attestation does not bind the measured live standby boot and disk")
    groups = view.get("groups")
    require(isinstance(groups, list) and len(groups) < 2,
            "Replacement standby already has the full guest group set")
    for group in groups:
        scoped = group.get("history") if isinstance(group, dict) else None
        other = HISTORY.fullmatch(scoped) if isinstance(scoped, str) else None
        require(other is not None and other.group(1) != history.split("/", 1)[0]
                and matches_voters(group.get("voters"), [index + 1 for index in slots]),
                "Standby occupancy does not match the prior guest replacement")
    require(type(capacity.get("profile_revision")) is int and capacity["profile_revision"] > 0
            and all(type(capacity.get(field)) is int and capacity[field] > 0
                    for field in ("used_memory_bytes", "used_durable_bytes"))
            and capacity["used_durable_bytes"] == standby.get("used_durable_bytes")
            and capacity["used_memory_bytes"] == int(standby["limits"]["memory.current"]),
            "Replacement attestation does not preserve measured usage")
    _boot_hex(capacity, "evidence_digest", 32)
    return {**{field: capacity[field] for field in (
                "boot", "profile_revision", "evidence_digest", "evidence_reference")},
            "used": {"engine_slots": len(groups), "durable_bytes": capacity["used_durable_bytes"],
                     "memory_bytes": capacity["used_memory_bytes"]}}


def replace(platform, history, *, source, removed, admitted, deadline=None):
    """Move one group and reconcile the exact rooted reservation on the standby."""
    require(type(source) is int and type(removed) is int and source in ORIGINAL and removed in ORIGINAL
            and source != removed, "Guest replacement requires a surviving original source")
    require(admitted.get("admin") == f"http://{platform.address(0, 'admin')}",
            "Guest replacement was offered a different operator address")
    if deadline is None:
        deadline = time.monotonic() + MOVEMENT_SECONDS
    original = membership(platform, source, history, ORIGINAL, deadline=deadline)
    recovered = tuple(sorted((set(ORIGINAL) - {removed}) | {STANDBY}))
    attestation = _standby_attestation(platform, admitted, history, recovered, deadline=deadline)
    fleet = _available(platform, 0, f"/api/v1/fleets/{FLEET}/raft/status", admin=True, deadline=deadline)
    revision = fleet.get("observed_revision")
    require(type(revision) is int and revision > 0
            and fleet.get("catalog_id") == _boot_hex(attestation["boot"], "catalog", 32),
            "Guest fleet status does not bind the admitted standby catalog and revision")

    reservation = secrets.token_hex(16)
    request = {"namespace": history.split("/", 1)[0], "source_slot": source, "removed_slot": removed,
               "reservation": reservation, "operation": secrets.token_hex(16), "fleet_revision": revision,
               "membership_revision": original["revision"], "attestation": attestation}
    endpoint = "/primitive/replacement/reserve"
    reserved = _available(platform, 0, endpoint, payload=request, admin=True, deadline=deadline)
    require(reserved == {"reservation": reservation, "applied_revision": revision + 1},
            "Guest replacement reserved a different movement identity or fleet revision")
    require(_available(platform, 0, endpoint, payload=request, admin=True, deadline=deadline) == reserved,
            "Guest replacement reservation replay changed")

    request = {"reservation": reservation, "attestation": attestation, "from_s3": False}
    revisions = revision + 1
    while time.monotonic() < deadline:
        progress = _available(platform, 0, "/primitive/replacement/advance",
                              payload=request, admin=True, deadline=deadline)
        position = progress.get("observed_revision")
        require(progress.get("reservation") == reservation
                and progress.get("phase") in ("Reserved", "Seeding", "Joint", "Complete")
                and type(progress.get("settled")) is bool
                and type(position) is int and position >= revisions,
                "Guest replacement reported an unrelated, regressed or unsuccessful movement")
        revisions = position
        if progress["settled"]:
            require(progress["phase"] == "Complete", "Guest replacement did not settle as Complete")
            break
        time.sleep(min(POLL_SECONDS, max(0, deadline - time.monotonic())))
    else:
        raise RunnerError(f"Guest replacement for {history} did not settle before its deadline")
    joined = membership(platform, STANDBY, history, recovered, deadline=deadline)
    require(joined["revision"] > original["revision"] and joined["index"] > original["index"]
            and joined["term"] >= original["term"],
            "Guest standby did not prove a newer membership and retained committed position")
    return original, joined


def retained_membership(platform, history, joined, slots, *, deadline):
    """Require the same RF3 membership after the measured standby restarts."""
    retained = membership(platform, STANDBY, history, slots, deadline=deadline)
    require(all(retained[field] == joined[field] for field in ("history", "responder", "voters", "revision"))
            and retained["index"] >= joined["index"] and retained["term"] >= joined["term"],
            "Restarted guest standby regressed or replaced its joined membership")
    return retained


def grant_standby_origins(platform, slots, *, deadline):
    """Grant the restarted standby's origin on the two surviving originals."""
    require(len(slots) == 2 and len(set(slots)) == 2
            and all(type(slot) is int and slot in ORIGINAL for slot in slots),
            "Standby origin grants require two surviving original voters")
    for slot in slots:
        reply = _available(platform, slot, "/fixture/standby-origin", payload=None, deadline=deadline)
        require(reply.get("granted") is True, f"Guest slot {slot} did not grant the standby origin")
