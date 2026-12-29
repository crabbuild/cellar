# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""A second Colima engine for the replacement generation of managed recovery."""

import copy
import hashlib
import ipaddress
import json
import shlex
from primitive_lab import Operator, free_ports, require


def engine(lab):
    # Same identity as tools/perf/cell_group_disaster_managed_docker.py.
    ident = lab.docker("info", "--format", "{{.ID}}")
    require(ident and ident != "<no value>", "Docker daemon has no identity")
    return hashlib.sha256(("docker-daemon/" + ident).encode()).hexdigest()[:32]


def gateway(lab):
    ip = ipaddress.IPv4Address(lab.run("getent ahostsv4 host.lima.internal | head -1 | cut -d' ' -f1").strip())
    require(ip.is_private and not ip.is_loopback and not ip.is_unspecified, "Expected private Lima gateway")
    return str(ip)


class Replacement:
    def __init__(self, source, lab):
        require(lab and lab.context != source.lab.context, "Managed disaster needs --replacement-profile")
        self.source = source
        self.hosts = [engine(source.lab), engine(lab)]
        require(len(set(self.hosts)) == 2, "Managed recovery requires two distinct Docker engines")
        require(lab.docker("image", "inspect", source.image, "--format", "{{.Id}}") ==
                source.lab.docker("image", "inspect", source.image, "--format", "{{.Id}}"),
                "Replacement image must match source by immutable ID")
        self.gateway = gateway(source.lab)
        self.store_host = gateway(lab)
        self.ports = dict(zip(((slot, name) for slot in range(3, 6)
                               for name in ("ingress", "public", "admin")), free_ports(9)))
        # Share the exact deployment inputs, never process and resource owners.
        target = self.target = copy.copy(source)
        target.private = source.private / "replacement"
        target.private.mkdir(mode=0o700)
        target.lab = lab
        target.networks, target.containers, target.voters = [], {}, []
        target.restarts, target.clock_events, target.events = {}, [], None
        target.replacement = None
        (source.private / "engines.json").write_text(json.dumps(self.hosts))

    def stage(self, files, voters):
        target = self.target
        target.journal()
        target.network()
        require(target.prefix == self.source.prefix, "Dedicated recovery subnets differ")
        target.user, target.bucket = self.source.user, self.source.bucket
        target.remote_store = f"http://{self.store_host}:{self.source.store_port}"
        target.lab.run(f"curl -sS --noproxy '*' -m 10 {target.remote_store}/ >/dev/null")
        target.lab.push(target.root, {k: v for k, v in files.items() if k.startswith(("slot-3/", "slot-4/", "slot-5/"))})
        target.lab.run("mkdir -m 700 " + " ".join(shlex.quote(v["disk"] + "/node") for v in voters[3:])
                       + " " + shlex.quote(target.root + "/cli"))
        target.voters = voters

    def publish(self, slot):
        args = []
        for name in ("ingress", "public", "admin"):
            args += ["--publish", f"127.0.0.1:{self.ports[slot, name]}:{self.target.PORTS[name]}"]
        return args

    def endpoint(self, slot, name):
        return f"http://{self.gateway}:{self.ports[slot, name]}"

    def operator(self):
        return Operator(self.source.execute, self.source.put, self.endpoint(3, "admin"), self.source.secrets["token"])

    def capacity(self, index, revision):
        path = self.target.capacity(index, revision)
        data = self.target.lab.run("cat " + shlex.quote(path))
        return self.source.put(f"replacement-{index}.json", data.encode())

    def stop(self):
        self.target.voters = self.target.voters[3:]
        exits = self.target.stop()
        self.source.restarts.update(self.target.restarts)
        return exits

    def join_journals(self):
        if self.target.events is not None and self.source.events is not None:
            source = self.source.journal_path
            events = source.read_bytes().splitlines() + self.target.journal_path.read_bytes().splitlines()
            events.sort(key=lambda row: json.loads(row)["timeNano"])
            source.write_bytes(b"\n".join(events) + b"\n")
