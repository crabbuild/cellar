# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Turn a trusted, local Linux ARM64 Docker/OCI image into a pinned kwroot disk."""

import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tempfile


# Never mount the host tree or run the target's image during packaging.
# Docker applies the layers and whiteouts. Only the trusted builder runs.
STAGE = r"""
set -eu
cd /work
mkdir root
if [ "$4" != 0 ]; then
    dd bs="$4" count=1 iflag=fullblock of=bootstrap-sh status=none
    echo "$5  bootstrap-sh" | sha256sum -c - >&2
fi
tar -xf - -C root --numeric-owner
if [ "$4" != 0 ]; then
    test ! -L root/bin
    mkdir -p root/bin
    test ! -e root/bin/sh && test ! -L root/bin/sh || {
        echo 'refusing to replace an existing shell' >&2; exit 1;
    }
    install -m 755 bootstrap-sh root/bin/sh
    # The default container entrypoint keeps kwtty alive between commands.
    if [ ! -e root/bin/sleep ] && [ ! -L root/bin/sleep ]; then
        ln -s sh root/bin/sleep
    fi
fi
if [ "$3" = user ]; then
    test -f root/usr/bin/setpriv || { echo 'OCI USER requires /usr/bin/setpriv' >&2; exit 1; }
fi
for dir in usr usr/local usr/local/sbin dev proc sys tmp run data; do
    test ! -L "root/$dir"
    mkdir -p "root/$dir"
done
cd root/usr/local/sbin
for file in kw-init cellule-oci; do
    test ! -e "$file" && test ! -L "$file" || exit 1
done
cat > kw-init <<'INIT'
#!/bin/sh
set -e
/usr/lib/kw/rc
exec /usr/bin/kwbox tty serve
INIT
printf %s "$1" | base64 -d > cellule-oci
chmod 755 kw-init cellule-oci
cd /work
"""

BUILD = STAGE + r"""truncate -s "$2"M disk
mke2fs -q -F -t ext4 -O ^has_journal -L kwroot -d root disk >&2
cat disk
"""


def identity(config):
    user = config.get("User") or "0"
    if user in ("root", "0", "root:root", "0:0"):
        return None
    fields = user.split(":")
    if len(fields) > 2:
        raise ValueError("invalid OCI USER")
    for field in fields:
        if not re.fullmatch(r"(?:0|[1-9][0-9]{0,9}|[a-zA-Z_][a-zA-Z0-9_.-]{0,127})", field):
            raise ValueError("invalid OCI USER")
        if field.isdecimal() and int(field) >= 2**32 - 1:
            raise ValueError("invalid OCI user or group ID")
    return fields


def launcher(config):
    workdir = config.get("WorkingDir") or "/"
    if not workdir.startswith("/"):
        raise ValueError("OCI working directory must be absolute")
    entry = config.get("Entrypoint") or []
    cmd = config.get("Cmd") or []
    env = config.get("Env") or []
    if not all(isinstance(items, list) for items in (env, entry, cmd)):
        raise ValueError("OCI Env, Entrypoint and Cmd must be arrays")
    if any("=" not in item or item.startswith(("-", "=")) for item in env):
        raise ValueError("invalid OCI environment")
    if not entry and not cmd:
        raise ValueError("image has no default executable")
    # Apply image environment and working directory only after dropping privilege.
    command = [
        "cd " + shlex.quote(workdir),
        'if [ "$#" -eq 0 ]; then set -- ' + shlex.join(cmd) + "; fi",
        "exec /run/kw-lower/bin/busybox env -i " + shlex.join(env + entry) + ' "$@"',
    ]
    lines = ["#!/bin/sh", "set -eu"]
    fields = identity(config)
    if fields is None:
        return "\n".join(lines + command + [""])
    user = fields[0]
    lines.append("uid=" + (user if user.isdecimal() else f"$(id -u {user})"))
    if user not in ("root", "0"):
        lines.append('test "$uid" -gt 0')
    if len(fields) == 2:
        lines.append("gid=" + fields[1])
    elif user.isdecimal():
        lines.append(f"gid=$(id -g {user} 2>/dev/null || echo {user})")
    else:
        lines.append(f"gid=$(id -g {user})")
    # The host supplies only the paths it staged for this job. Never parse a
    # file list from image environment variables or shell source.
    paths = " ".join(f'"${{UNKERNEL_OCI_INPUT_{n}:-}}"' for n in range(32))
    lines.extend([
        f"for file in {paths}; do",
        '  if [ -n "$file" ]; then test -f "$file"; test ! -L "$file"; chown "$uid" "$file"; fi',
        "done",
        'if [ "${UNKERNEL_OCI_ROUTES:-}" = 1 ]; then',
        '  chown "$uid" /tmp/.cellule-http /tmp/.cellule-http/*',
        'fi',
        'exec /usr/bin/setpriv --reuid="$uid" --regid="$gid" --clear-groups '
        '--no-new-privs /bin/sh -ec ' + shlex.quote("\n".join(command)) + ' cellule-oci "$@"',
        "",
    ])
    return "\n".join(lines)


def bootstrap_shell(kernel):
    """Read one executable from the pinned newc initramfs without extracting paths."""
    with kernel.open("rb") as stream:
        data = stream.read(32 * 1024 * 1024)
        if stream.read(1) or hashlib.sha256(data).hexdigest() != (
                "462be42ae29e3b0797dbb49fd55bf1a092d8b7f31c4dcd781c42038edd52d61b"):
            raise ValueError("expected the pinned unkernel.wasm bootstrap kernel")
    tag = b"unkernel.initrd"
    archive = memoryview(data)[data.index(tag) + len(tag):]
    while archive[:6] == b"070701":
        size = int(bytes(archive[54:62]), 16)
        name_size = int(bytes(archive[94:102]), 16)
        name = bytes(archive[110:110 + name_size - 1])
        archive = archive[(110 + name_size + 3) & ~3:]
        if name == b"bin/busybox":
            return bytes(archive[:size])
        archive = archive[(size + 3) & ~3:]
    raise ValueError("missing bootstrap shell")


def pack(image, builder, output, size, bootstrap_kernel=None):
    if not 32 <= size <= 2048:
        raise ValueError("disk size must be 32 to 2048 MiB")
    if output.exists():
        raise FileExistsError(output)
    data, = json.loads(subprocess.check_output(["docker", "image", "inspect", "--", image]))
    if (data["Os"], data["Architecture"]) != ("linux", "arm64"):
        raise ValueError("expected a linux/arm64 image with a working /bin/sh")
    shell = bootstrap_shell(bootstrap_kernel) if bootstrap_kernel else b""
    script = base64.b64encode(launcher(data["Config"]).encode()).decode()
    cid = subprocess.check_output([
        "docker", "create", "--pull=never", "--network=none", "--platform=linux/arm64",
        "--entrypoint=/bin/sh", data["Id"],
    ], text=True).strip()
    try:
        with tempfile.NamedTemporaryFile(dir=output.parent) as disk:
            with subprocess.Popen(["docker", "export", cid], stdout=subprocess.PIPE) as source:
                try:
                    command = [
                        "docker", "run", "--rm", "--pull=never", "--network=none",
                        "--read-only", "--tmpfs", f"/work:rw,nosuid,nodev,noexec,size={size*2+64}m",
                        "--entrypoint=/bin/sh", "-i", "--", builder, "-ec", BUILD,
                        "pack", script, str(size), "user" if identity(data["Config"]) else "root",
                        str(len(shell)), hashlib.sha256(shell).hexdigest(),
                    ]
                    if shell:
                        # Prefix the export stream with the exact shell bytes.
                        # The isolated builder verifies them before reading tar.
                        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=disk) as build:
                            with build.stdin as pipe:
                                pipe.write(shell)
                                shutil.copyfileobj(source.stdout, pipe)
                        status = build.returncode
                    else:
                        status = subprocess.run(command, stdin=source.stdout, stdout=disk).returncode
                    if status:
                        # The arguments include the image environment.
                        raise RuntimeError("Docker root disk build failed")
                finally:
                    source.stdout.close()
                if source.wait():
                    raise RuntimeError("Docker export failed")
            if disk.tell() != size * 1024 * 1024:
                raise ValueError("incomplete root disk")
            disk.seek(0)
            digest = hashlib.sha256()
            for block in iter(lambda: disk.read(1024 * 1024), b""):
                digest.update(block)
            output.hardlink_to(disk.name)
            return digest.hexdigest()
    finally:
        subprocess.run(["docker", "rm", "-v", cid], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image", help="trusted local linux/arm64 image, preferably by digest")
    parser.add_argument("output", type=Path)
    parser.add_argument("--builder", default="debian:bookworm-slim", help="local builder with mke2fs")
    parser.add_argument("--bootstrap-kernel", type=Path)
    parser.add_argument("--size-mib", type=int, default=256)
    args = parser.parse_args()
    print(pack(args.image, args.builder, args.output, args.size_mib, args.bootstrap_kernel))
