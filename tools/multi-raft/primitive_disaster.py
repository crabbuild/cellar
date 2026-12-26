# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Closed inventory for one primitive deployment's cold restore."""
import json
from pathlib import Path
import shlex
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "perf"))
from group_fence import Launcher, PURPOSE, fence_and_delete
from raft_disaster import LABEL, command
from primitive_lab import require, redact


class Recovery:
    def __init__(self, owner):
        self.owner = owner
        self.launcher = Launcher(owner.private, owner.ident)
        self.key = owner.private / "controller.pem"
        command(["openssl", "genpkey", "-algorithm", "ED25519", "-out", str(self.key)])
        self.key.chmod(0o600)
        public = owner.private / "public.der"
        command(["openssl", "pkey", "-in", str(self.key), "-pubout", "-outform", "DER", "-out", str(public)])
        data = public.read_bytes()
        require(len(data) == 44 and data[:12].hex() == "302a300506032b6570032100", "Unexpected public key")
        self.public = list(data[12:])

    def configure(self, config, slot, voters):
        start = 3 if slot >= 3 else 0
        roster = [v["identity"] for v in voters]
        config.update(slot=slot-start, voters=roster[start:start+3], queue_disaster={
            "public": self.public, "replacement": bool(start), "targets": [v["node"] for v in roster[3:]]})

    def create(self, voter, arguments, environment):
        owner = self.owner
        slot = voter["slot"]
        name = f"cprim-{owner.ident}-slot-{slot}"
        volume = name + "-data"
        docker = owner.lab.docker
        label = f"{LABEL}={owner.ident}"
        require(volume not in docker("volume", "ls", "--format", "{{.Name}}").split(), "Existing volume")
        docker("volume", "create", "--label", label, volume)
        info = json.loads(docker("volume", "inspect", volume))[0]
        require(info["Labels"].get(LABEL) == owner.ident, "Volume ownership changed")
        docker("run", "--rm", "--network", "none", "--entrypoint", "chown", "--user", "0",
               "--mount", f"type=volume,src={volume},dst=/volume", owner.image, owner.user, "/volume")
        arguments[1:1] = ["--label", label, "--mount", f"type=volume,src={volume},dst={voter['disk']}/node"]
        return self.launcher.launch(0, name, volume, lambda: docker(*arguments, environment=environment))

    def certificate(self, digest):
        owner = self.owner
        payload = self.launcher.certificate_payload(digest, {0: 3}, owner.lab.docker)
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
            f"export CELLAR_PRIMITIVE_COVERAGE={config} AWS_ACCESS_KEY_ID={owner.secrets['access']} "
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
        owner.wait_events(targets, time.monotonic()+120)
        for voter in targets:
            record = owner.identity(voter, voter["voter_sha256"])
            require(record["id"] == voter["plan"]["id"], "Recovery changed target identity")
        return {"process": process}
