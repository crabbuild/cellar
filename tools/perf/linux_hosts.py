# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Start exactly three supervised nodes on a private Linux test network."""

import base64
import ipaddress
import json
import os
from pathlib import Path
import re
import secrets
import select
import shlex
import subprocess
from urllib.parse import urlsplit

from fleet_witness import require, wait
from run import create_bucket, request


def private(address):
    ip = ipaddress.IPv4Address(address)
    return any(ip in ipaddress.ip_network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))


def validate(config):
    hosts = config["hosts"]
    endpoint = urlsplit(config["endpoint"])
    require(endpoint.scheme == "http" and private(endpoint.hostname) and endpoint.port
            and config["endpoint"] == f"http://{endpoint.hostname}:{endpoint.port}", "expected private S3 fixture")
    require(len(hosts) == len(set(hosts)) == 3 and endpoint.hostname not in hosts.values()
            and len(set(hosts.values())) == 3 and all(private(ip) for ip in hosts.values()),
            "three distinct private addresses and a separate object store are required")
    require(all(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]*", alias) for alias in hosts), "invalid SSH alias")
    require(re.fullmatch("[a-f0-9]{64}", config["sha256"]), "expected Linux release binary hash")


def verify_hosts(hosts, digest):
    for field in ("machine", "boot"):
        require(len({host[field] for host in hosts.values()}) == 3, "repeated Linux machine")
    require(all(host["binary"] == digest for host in hosts.values()), "binary mismatch")
    for field in ("kernel", "arch", "fs", "cpus"):
        require(len({host[field] for host in hosts.values()}) == 1, f"unmatched {field}")


def receive(proc):
    require(select.select([proc.stdout], [], [], 60)[0], "SSH agent timed out")
    line = proc.stdout.readline()
    require(line, "SSH agent exited")
    return json.loads(line)


class LinuxLab:
    def __init__(self, path):
        self.config = json.loads(path.read_text())
        validate(self.config)
        self.hosts, self.agents, self.ports = {}, {}, {}
        self.bucket = "cellar-lab-" + secrets.token_hex(12)
        self.peer = base64.b64encode(secrets.token_bytes(32)).decode()
        self.access = os.environ["AWS_ACCESS_KEY_ID"]
        self.secret = os.environ["AWS_SECRET_ACCESS_KEY"]

    def start(self):
        source = Path(__file__).with_name("linux_node.py").read_text()
        for i, (alias, ip) in enumerate(self.config["hosts"].items(), 1):
            node = f"node{i}"
            self.ports[node] = (ip + ":8787", ip + ":8788")
            proc = subprocess.Popen(["ssh", "-T", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
                                     "-oConnectTimeout=10", "-oServerAliveInterval=10", alias,
                                     "python3 -u -c " + shlex.quote(source)],
                                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
            self.agents[node] = proc
            self.hosts[node] = receive(proc)
        verify_hosts(self.hosts, self.config["sha256"])
        require(create_bucket(self.config["endpoint"], self.bucket, self.access, self.secret) == 200,
                "could not create fresh bucket")
        self.hosts["bucket"] = self.bucket

    def send(self, node, line):
        proc = self.agents[node]
        proc.stdin.write(line + "\n")
        proc.stdin.flush()

    def launch(self, node, ttl_ms):
        public, internal = self.ports[node]
        self.send(node, json.dumps(dict(node=node, bucket=self.bucket, peer=self.peer, ttl=ttl_ms,
                                        public=public, internal=internal, endpoint=self.config["endpoint"],
                                        access=self.access, secret=self.secret)))

    def ready(self, node):
        def check():
            self.send(node, "status")
            require(receive(self.agents[node]) is None, "Linux node exited")
            return request("http://" + self.ports[node][0] + "/.well-known/cellar/health", timeout=1) or True
        wait(node, check, 90)

    def probe(self):
        for node in self.agents:
            self.send(node, "probe")
        return {node: receive(proc) for node, proc in self.agents.items()}

    def kill(self, node):
        self.send(node, "kill")
        require(receive(self.agents[node]) == -9, "owner did not exit by SIGKILL")

    def close(self):
        for proc in self.agents.values():
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
        for proc in self.agents.values():
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
            proc.stdout.close()
