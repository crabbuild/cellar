# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Private fault requests from a primitive test to its owning runner."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import stat
import subprocess
import threading


CONTROL_ENV = "CELLULE_PRIMITIVE_CONTROL"
REQUEST_BYTES = 4096
CLOCK_OFFSET_LIMIT_MS = 86_400_000
# Deployments a redeploy may select. Each names definitions the voter
# declared before its first admission, so the class schema is unchanged.
SELECTIONS = ("successor", "queue-successor")


class LocalMailbox:
    """A single request and reply in the execution's private directory."""

    def __init__(self, directory):
        self.directory = Path(directory)
        self.directory.mkdir(mode=0o700)

    def take(self):
        request = self.directory / "request.json"
        try:
            fd = os.open(request, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ValueError("Control request must be a regular file")
            data = stream.read(REQUEST_BYTES + 1)
        request.unlink()
        return data

    def answer(self, data):
        temporary = self.directory / "response.tmp"
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
        temporary.replace(self.directory / "response.json")


def clock_offset(value):
    if type(value) is not int or abs(value) > CLOCK_OFFSET_LIMIT_MS:
        raise ValueError("Clock offset must be an integer within one day")
    return value


def deployment_selection(value):
    if value not in SELECTIONS:
        raise ValueError("Unknown deployment selection")
    return value


def request_fields(data, sequence):
    if len(data) > REQUEST_BYTES:
        raise ValueError("Primitive control request exceeds its size limit")
    value = json.loads(data)
    fields = {"sequence", "action", "slot", "process"}
    setting_clock = isinstance(value, dict) and value.get("action") in ("clock-offset", "clock-offset-voters")
    redeploying = isinstance(value, dict) and value.get("action") == "redeploy"
    if setting_clock:
        fields.add("offset_ms")
    if redeploying:
        fields.add("selection")
    if (not isinstance(value, dict) or set(value) != fields
            or type(value["sequence"]) is not int or value["sequence"] != sequence
            or type(value["slot"]) is not int or not isinstance(value["action"], str)
            or not isinstance(value["process"], str)):
        raise ValueError("Invalid or out-of-order primitive control request")
    args = value["action"], value["slot"], value["process"]
    if redeploying:
        return (*args, None, deployment_selection(value["selection"]))
    return (*args, clock_offset(value["offset_ms"])) if setting_clock else args

def planned_voter(voters, slot, process):
    if (not 0 <= slot < len(voters) or voters[slot]["slot"] != slot
            or voters[slot]["plan"]["id"] != process):
        raise ValueError("Physical action must name the runner's planned slot and process")
    return voters[slot]


@contextmanager
def serve_controls(platform, mailbox):
    """Run actions serially while the test is live, then join the controller.

    The test writes its request atomically and waits for its numbered reply.
    Action failures are returned to the caller without automatically repeating
    an operation that could already have taken effect.
    """
    stopping = threading.Event()
    failures = []

    def serve():
        sequence = 1
        try:
            while not stopping.is_set():
                data = mailbox.take()
                if data is None:
                    stopping.wait(0.2)
                    continue
                try:
                    result = platform.control_voter(*request_fields(data, sequence))
                    reply = {"sequence": sequence, "result": result}
                except (ValueError, RuntimeError, OSError, subprocess.SubprocessError) as error:
                    reply = {"sequence": sequence, "error": platform.control_error(error)}
                mailbox.answer(json.dumps(reply).encode())
                sequence += 1
        except Exception as error:
            failures.append(error)

    worker = threading.Thread(target=serve, name="primitive-fault-control")
    worker.start()
    try:
        yield
    finally:
        stopping.set()
        worker.join()
    if failures:
        raise RuntimeError(platform.control_error(failures[0])) from failures[0]
