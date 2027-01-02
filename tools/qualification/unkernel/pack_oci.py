# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Source-checkout entry point for the packager embedded in cellule image build."""

from pathlib import Path
import runpy

_SCRIPT = Path(__file__).resolve().parents[3] / "crates/cellule/cli/native_deploy/pack_oci.py"
_module = runpy.run_path(str(_SCRIPT), run_name=__name__)
pack = _module["pack"]
launcher = _module["launcher"]
STAGE = _module["STAGE"]
