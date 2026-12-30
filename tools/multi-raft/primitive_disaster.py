# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Closed inventory for one primitive deployment's cold restore."""
import json
from pathlib import Path
import secrets
import shlex
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "perf"))
from group_fence import Launcher, PURPOSE, fence_and_delete
from managed_group_fence import ManagedLauncher
from primitive_lab import redact, require
from raft_disaster import LABEL, command


class Recovery:
    def __init__(self, owner):
        self.owner = owner
        self.managed = owner.mode == "managed"
        self.launcher = (ManagedLauncher if self.managed else Launcher)(owner.private, owner.ident)
        self.key = owner.private / "controller.pem"
        command(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(self.key)])
        self.key.chmod(0o600)
        public = owner.private / "public.der"
        command(["openssl", "pkey", "-in", str(self.key), "-pubout", "-outform", "DER", "-out", str(public)])
        data = public.read_bytes()
        require(len(data) == 44 and data[:12].hex() == "302a300506032b6570032100", "Unexpected public key")
        self.public = list(data[12:])

    def configure(self, config, slot, voters):
        require(len(voters) == 6 and slot in range(6)
                and all(len({v["identity"][key] for v in voters}) == 6 for key in ("node", "disk", "process")),
                "Recovery requires six distinct voter identities")
        start = 3 if slot >= 3 else 0
        roster = [v["identity"] for v in voters]
        config.update(slot=slot - start, voters=roster[start:start + 3], queue_disaster={
            "public": self.public, "replacement": bool(start), "targets": [v["node"] for v in roster[3:]]})

        if self.managed:
            remote = self.owner.replacement
            config["queue_disaster"]["hosts"] = remote.hosts
            if start:
                config["store"] = dict(config["store"], endpoint=f"http://{remote.store_host}:{self.owner.store_port}")
            if slot == 3:
                config["admin"] = {"listen": self.owner.address(3, "admin"), "state": voters[3]["disk"] + "/operator"}
            if slot < 3:
                config["queue_disaster"]["additional"] = roster[3:]

    def declare(self):
        path = self.owner.voters[0]["disk"] + "/inventory.json"
        inventory = json.loads(self.owner.lab.run("cat " + shlex.quote(path)))
        require(len(inventory["namespaces"]) == 3, "Incomplete history declarations")
        for generation, key in enumerate(("source", "target")):
            for i, row in enumerate(inventory["namespaces"]):
                args = generation, inventory["catalog"], row["namespace"], [row[key]]
                if i == 0:
                    self.launcher.declare(*args)
                else:
                    self.launcher.assign_histories(*args, lambda: None)

    def create(self, voter, arguments, environment):
        owner = self.owner
        slot = voter["slot"]
        name = f"cprim-{owner.ident}-slot-{slot}"
        identity = {key: voter["identity"][key] for key in ("node", "disk")}
        if self.managed:
            identity["physical_host"] = owner.replacement.hosts[int(slot >= 3)]
        if slot >= 3:
            require(self.managed, "Unplanned recovery launch")
            arguments[1:1] = owner.replacement.publish(slot)
            return self.launcher.launch(1, name, voter["disk"],
                lambda: owner.replacement.target.lab.docker(*arguments, environment=environment), identity=identity)
        # Report attempt ordinals can recur in another campaign. Never
        # reuse a retained disk or treat it as part of this fence set.
        volume = f"{name}-data-{secrets.token_hex(12)}"
        docker = owner.lab.docker
        label = f"{LABEL}={owner.ident}"
        require(volume not in docker("volume", "ls", "--format", "{{.Name}}").split(), "Existing volume")
        docker("volume", "create", "--label", label, volume)
        info = json.loads(docker("volume", "inspect", volume))[0]
        require(info["Labels"].get(LABEL) == owner.ident, "Volume ownership changed")
        docker("run", "--rm", "--network", "none", "--entrypoint", "chown", "--user", "0",
               "--mount", f"type=volume,src={volume},dst=/volume", owner.image, owner.user, "/volume")
        arguments[1:1] = ["--label", label, "--mount", f"type=volume,src={volume},dst={voter['disk']}/node"]
        return self.launcher.launch(0, name, volume, lambda: docker(*arguments, environment=environment),
                                    **({"identity": identity} if self.managed else {}))

    def certificate(self, digest):
        owner = self.owner
        payload = (self.launcher.certificate_payload(digest, owner.lab.docker) if self.managed else
                   self.launcher.certificate_payload(digest, {0: 3}, owner.lab.docker))
        message, signature = owner.private / "message", owner.private / "signature"
        message.write_bytes(PURPOSE + payload)
        command(["openssl", "pkeyutl", "-sign", "-inkey", str(self.key), "-rawin", "-in", str(message),
                 "-out", str(signature)])
        data = signature.read_bytes()
        require(len(data) == 64, "Unexpected signature size")
        return list(payload + data)

    def operator(self, voter, action):
        owner = self.owner
        disk = voter["disk"]
        config = shlex.quote(disk + "/config.json")
        code, out, err = owner.lab.guest(
            f"export CELLULE_PRIMITIVE_COVERAGE={config} AWS_ACCESS_KEY_ID={owner.secrets['access']} "
            f"AWS_SECRET_ACCESS_KEY={owner.secrets['secret']} AWS_REGION=us-east-1 "
            "AWS_EC2_METADATA_DISABLED=true RUST_LOG=warn\n"
            f"exec {shlex.quote(owner.binary_dir + '/voter')} {action} {shlex.quote(disk)}\n", timeout=120)
        log = owner.private / f"{action}-{voter['slot']}.log"
        log.write_text(redact((out + err).decode(errors="replace"), owner.secret_values()))
        require(code == 0, f"{action} failed on {voter['slot']}")

    def restore(self, process):
        owner = self.owner
        old, targets = owner.voters[:3], owner.voters[3:]
        require(len(targets) == 3 and process == old[0]["container"], "Invalid cold restore")
        if self.managed:
            return self.restore_managed(old, targets, process)
        plans = json.loads(owner.lab.run("cat " + shlex.quote(old[0]["disk"] + "/loss.json")))
        require(len(plans) == 3 and len({p["digest"] for p in plans}) == 3, "Missing recovery cuts")
        inventory = self.launcher.revoke(0)
        require(len(inventory) == 3 and {c for c, _ in inventory} == {v["container"] for v in old},
                "Fence set differs from the exact lost quorum")
        evidence = fence_and_delete(owner.lab.docker, owner.ident, inventory)
        (owner.private / "erasure.json").write_text(json.dumps(evidence))
        for voter in old:
            del owner.containers[f"slot-{voter['slot']}"]
            voter["container"] = None
        for plan in plans:
            plan["certificate"] = self.certificate(plan["digest"])
        for voter in targets:
            owner.lab.push(voter["disk"], {"restore.json": (json.dumps(plans).encode(), 0o600)})
            self.operator(voter, "queue-seed")
        self.operator(targets[0], "queue-publish")
        for voter in targets:
            owner.lab.docker("start", voter["container"])
        owner.wait_events(targets, time.monotonic() + 120)
        for voter in targets:
            record = owner.identity(voter, voter["voter_sha256"])
            require(record["id"] == voter["plan"]["id"], "Recovery changed target identity")
        return {"process": process}

    def stable(self, slot, action, body):
        owner = self.owner.replacement.target if slot >= 3 else self.owner
        address = owner.address(slot, "ingress")
        code, out, _ = owner.lab.guest(
            f'printf "authorization: Bearer %s\\n" {shlex.quote(owner.secrets["token"])} | '
            'curl --noproxy "*" -sS --max-time 70 -H @- -H "Content-Type: application/json" '
            f'--data-binary {shlex.quote(json.dumps(body))} http://{address}/queue-stable/{action}\n',
            timeout=90)
        require(code == 0, f"Recovery {action} transport failed")
        response = json.loads(out)
        require("failure" not in response, f"Recovery {action} on {slot} failed: {response.get('failure')}")
        return response

    def advance(self, slot, action, body):
        for _ in range(40):
            result = self.stable(slot, action, body)
            if result.get("ok") is True:
                return result
            time.sleep(.2)
        raise RuntimeError(f"Recovery {action} did not settle")

    def activate(self, body):
        # A leader can change between discovery and activation. Reuse the
        # fenced selection, plan and seed digests across all attempts.
        for _ in range(60):
            leader = self.stable(3, "leader", body)["leader"]
            if leader in (11, 12, 13):
                if self.stable(leader - 8, "activate", body)["ok"] is True:
                    return
            time.sleep(.25)
        raise RuntimeError("Fresh recovery activation did not settle")

    def boot_managed_targets(self, targets):
        # Each boot publishes a new fleet revision. Observe and verify that
        # boot before the next voter snapshots its startup authorization.
        owner = self.owner.replacement.target
        for voter in targets:
            owner.start_container(voter)
            # Exit 75 is the fixture's typed unconfirmed catalog result.
            # Never replace a disk, silently retry a fence, or continue to
            # another boot after an unknown exit. restart_voter enforces
            # the same per-slot budget as initial fleet startup.
            while True:
                status = owner.probe(voter, 80, ready=False)
                if status != "exited":
                    require(status != "timeout", f"Replacement slot {voter['slot']} did not open its ingress")
                    break
                code = owner.lab.docker("inspect", "--format", "{{.State.ExitCode}}", voter["container"])
                require(code == "75", f"Replacement slot {voter['slot']} failed startup ({code})")
                owner.restart_voter(voter)
            record = owner.identity(voter, voter["voter_sha256"])
            require(record["id"] == voter["plan"]["id"], "Changed managed target")

    def restore_managed(self, old, targets, process):
        owner = self.owner
        erased = {v["container"] for v in old}
        for index in range(3):
            controller = 3 if index else 0
            staged = self.stable(controller, "stage", {"index": index})
            proof = self.stable(controller, "challenge", {"index": index, "intent": staged["intent"]})
            challenge = json.dumps(proof["challenge"], separators=(",", ":")).encode()
            digest = proof["selection"]["fence_digest"]
            inventory = self.launcher.bind(digest, challenge)
            require(len(inventory) == 3 and {v for v, _ in inventory} == erased,
                    "Challenge does not cover every original writer")
            erasure = self.launcher.fence(digest, self.owner.lab.docker)
            (owner.private / f"erasure-{index}.json").write_text(json.dumps(erasure))
            if index == 0:
                for v in old:
                    del owner.containers[f"slot-{v['slot']}"]
                    v["container"] = None
                owner = self.owner.replacement.target
                self.boot_managed_targets(targets)
                operator = self.owner.replacement.operator()
                for v in targets:
                    operator.admit(v["slot"], v["identity"]["node"], self.owner.replacement.capacity)
            body = {"index": index, "selection": proof["selection"]}
            body.update(self.stable(3, "fence", {**body, "certificate": self.certificate(digest)}))
            commitments = {self.stable(slot, "seed", body)["commitment"] for slot in range(3, 6)}
            require(len(commitments) == 1, "Seeded cuts differ")
            body.update(self.stable(3, "publish", body))
            for slot in range(3, 6):
                require(self.stable(slot, "attach", body)["ok"] is True, "Failed attachment")
            self.activate(body)
            body.update(self.advance(3, "settle", body))
            self.advance(3, "retire", body)
        # Boot from the retained seeds after promotion. Serial startup also
        # prevents concurrent boot publications from racing the catalog.
        for v in targets:
            owner.lab.docker("stop", "--time", "15", v["container"])
        self.boot_managed_targets(targets)
        for v in targets:
            owner.lab.push(v["disk"], {"released": (b"1", 0o600)})
        owner.wait_events(targets, time.monotonic() + 120)
        return {"process": process}
