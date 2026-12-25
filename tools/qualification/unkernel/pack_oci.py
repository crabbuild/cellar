# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Source-checkout entry point for the packager embedded in cellar image build."""

from pathlib import Path
import runpy

_SCRIPT = Path(__file__).resolve().parents[3] / "crates/cellar/cli/native_deploy/pack_oci.py"
pack = runpy.run_path(str(_SCRIPT), run_name=__name__)["pack"]
