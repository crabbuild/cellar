# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Docker transport for the mixed-facet driver. The supervisor stays outside the VM."""
import json
import os
import subprocess

from primitive_lab import require


def output(*args, timeout=60, **options):
    return subprocess.check_output(["docker", *args], text=True, timeout=timeout, **options).strip()


def image_id(tag):
    return output("image", "inspect", "--format", "{{.Id}}", "--", tag)


def disks(cleanup):
    volumes = []
    for _ in range(3):
        volume = output("volume", "create")
        cleanup.callback(output, "volume", "rm", volume)
        volumes.append(volume)
    return volumes


# Use the same network namespace as the disposable RustFS container. The
# fixture's TLS peer listeners and native ingress remain loopback-only. This
# client enters the actual HTTP frontend, without exposing it on the host.
CLIENT = """
import http.client, json, sys
port, method, name = sys.argv[1:]
c = http.client.HTTPConnection('127.0.0.1', int(port), timeout=20)
c.request(method, '/' + name, body=b'')
r = c.getresponse()
print(json.dumps([r.status, r.read().decode('utf-8')]))
c.close()
"""


class Container:
    def __init__(self, cleanup, image, store, disk, env, config):
        # Only pass the private store settings. PATH, TMPDIR and interpreter
        # locations belong to the Linux image. Keep secrets out of argv.
        values = {k: v for k, v in env.items() if k.startswith(("AWS_", "CELLULE_CELL_GROUPS_", "CELLULE_FACET_"))}
        values["CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT"] = "http://127.0.0.1:9000"
        args = [flag for name in values for flag in ("--env", name)]
        self.id = output("create", "--interactive", "--network", f"container:{store}",
                         "--mount", f"type=volume,src={disk},dst=/data", *args, image,
                         "--facet-voter", json.dumps(dict(config, root="/data")),
                         env=dict(os.environ, **values))
        # The volume outlives both process generations. Remove containers before
        # removing volumes, including if starting or attaching a client fails.
        cleanup.callback(output, "rm", "--force", self.id)
        self.process = subprocess.Popen(["docker", "start", "--attach", "--interactive", self.id],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

    def call(self, port, method, name):
        status, body = json.loads(output("exec", self.id, "python3", "-c", CLIENT,
                                         str(port), method, name, timeout=25))
        return status, body.encode()

    def crash(self):
        output("kill", "--signal", "KILL", self.id)
        self.process.wait(timeout=15)
        status = json.loads(output("inspect", "--format", "{{json .State}}", self.id))
        require(not status["Running"] and status["ExitCode"] == 137 and not status["OOMKilled"],
                "expected an explicit voter SIGKILL")
