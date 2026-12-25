# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Turn a trusted, local Linux ARM64 Docker/OCI image into a pinned kwroot disk."""

import argparse
import base64
import hashlib
import json
from pathlib import Path
import shlex
import subprocess
import tempfile


# Never mount the host tree or run the target's image during packaging.
# Docker applies the layers and whiteouts. Only the trusted builder runs.
BUILD = r"""
set -eu
cd /work
mkdir root
tar -xf - -C root --numeric-owner
for dir in usr usr/local usr/local/sbin dev proc sys tmp run data; do
    test ! -L "root/$dir"
    mkdir -p "root/$dir"
done
cd root/usr/local/sbin
for file in kw-init cellar-oci; do
    test ! -e "$file" && test ! -L "$file" || exit 1
done
cat > kw-init <<'INIT'
#!/bin/sh
set -e
/usr/lib/kw/rc
exec /usr/bin/kwbox tty serve
INIT
printf %s "$1" | base64 -d > cellar-oci
chmod 755 kw-init cellar-oci
cd /work
truncate -s "$2"M disk
mke2fs -q -F -t ext4 -O ^has_journal -L kwroot -d root disk >&2
cat disk
"""


def launcher(config):
    if config.get("User") not in (None, "", "0", "root", "0:0", "root:root"):
        raise ValueError("non-root OCI USER is unsupported")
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
    # Treat all image fields as data. Job arguments replace Cmd only.
    return "\n".join([
        "#!/bin/sh",
        "set -eu",
        "cd " + shlex.quote(workdir),
        'if [ "$#" -eq 0 ]; then set -- ' + shlex.join(cmd) + "; fi",
        "exec /run/kw-lower/bin/busybox env -i " + shlex.join(env + entry) + ' "$@"',
        "",
    ])


def pack(image, builder, output, size):
    if not 32 <= size <= 2048:
        raise ValueError("disk size must be 32 to 2048 MiB")
    if output.exists():
        raise FileExistsError(output)
    data, = json.loads(subprocess.check_output(["docker", "image", "inspect", "--", image]))
    if (data["Os"], data["Architecture"]) != ("linux", "arm64"):
        raise ValueError("expected a linux/arm64 image with a working /bin/sh")
    script = base64.b64encode(launcher(data["Config"]).encode()).decode()
    cid = subprocess.check_output([
        "docker", "create", "--pull=never", "--network=none", "--platform=linux/arm64",
        "--entrypoint=/bin/sh", data["Id"],
    ], text=True).strip()
    try:
        with tempfile.NamedTemporaryFile(dir=output.parent) as disk:
            with subprocess.Popen(["docker", "export", cid], stdout=subprocess.PIPE) as source:
                try:
                    subprocess.run([
                        "docker", "run", "--rm", "--pull=never", "--network=none",
                        "--read-only", "--tmpfs", f"/work:rw,nosuid,nodev,noexec,size={size*2+64}m",
                        "--entrypoint=/bin/sh", "-i", "--", builder, "-ec", BUILD,
                        "pack", script, str(size),
                    ], stdin=source.stdout, stdout=disk, check=True)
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
    parser.add_argument("--size-mib", type=int, default=256)
    args = parser.parse_args()
    print(pack(args.image, args.builder, args.output, args.size_mib))
