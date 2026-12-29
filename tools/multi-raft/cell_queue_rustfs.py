# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run the Fleet and Bucket owner-restart tests against separate loopback RustFS stores."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from primitive_lab import Development, ROOT, require


def main():
    rustfs = shutil.which("rustfs")
    require(rustfs is not None, "Install RustFS for the loopback qualification")
    command = [
        "cargo", "nextest", "run", "--locked", "-p", "cellule",
        "--all-features", "--test", "native_node", "--test-threads=1", "--run-ignored", "only",
    ]
    failed = []
    for mode in ("bucket", "fleet"):
        case = f"node_cell_queue::cell_queue_{mode}_rustfs"
        with tempfile.TemporaryDirectory(prefix=f"cell-queue-{mode}-") as root:
            lab = Development(Path(root) / "private", {}, rustfs, None, {})
            try:
                store = lab.start_rustfs()
                env = {
                    **os.environ,
                    "CELLULE_QUEUE_RUSTFS": store["endpoint"].removeprefix("http://"),
                    "CELLULE_QUEUE_BUCKET": store["bucket"],
                    "CELLULE_QUEUE_ACCESS": lab.secrets["access"],
                    "CELLULE_QUEUE_SECRET": lab.secrets["secret"],
                }
                result = subprocess.run([*command, "-E", f"test(={case})"], env=env, cwd=ROOT)
                if result.returncode:
                    failed.append(mode)
            finally:
                lab.stop()
    if failed:
        raise SystemExit("CellQueue RustFS failures in " + ", ".join(failed))


if __name__ == "__main__":
    main()
