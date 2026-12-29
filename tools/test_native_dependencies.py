# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Exercise the native graph guard against Cargo's actual feature resolution."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

GUARD = Path(__file__).with_name("check_native_dependencies.py").resolve()


class NativeDependencies(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="cellule-native-graph-")
        self.root = Path(self.directory.name)
        (self.root / "Cargo.toml").write_text(
            '[workspace]\nresolver="2"\nmembers=["crates/*", "tools/rpc/host"]\nexclude=["support/v8"]\n')
        self.package("support/v8", "v8")
        self.package("crates/cellule", "cellule")
        self.package("crates/cellule-python", "cellule-python")
        self.package("crates/native-app", "native-app")
        self.package("crates/cellule-javascript", "cellule-javascript", '''
[features]
default=[]
embed=["dep:v8"]
[dependencies]
v8={path="../../support/v8", optional=true}
''')
        self.package("tools/rpc/host", "cellule-rpc-qualification", '''
[features]
default=[]
full=["dep:cellule-javascript", "dep:cellule-python"]
[dependencies]
cellule-javascript={path="../../../crates/cellule-javascript", optional=true, features=["embed"]}
cellule-python={path="../../../crates/cellule-python", optional=true}
''')

    def tearDown(self):
        self.directory.cleanup()

    def package(self, location, name, extra=""):
        directory = self.root / location
        (directory / "src").mkdir(parents=True)
        (directory / "src/lib.rs").write_text("")
        (directory / "Cargo.toml").write_text(
            f'[package]\nname="{name}"\nversion="0.1.0"\nedition="2021"\n{extra}')

    def check(self):
        subprocess.run(["cargo", "generate-lockfile", "--offline"], cwd=self.root,
                       check=True, capture_output=True, text=True)
        return subprocess.run([sys.executable, str(GUARD)], cwd=self.root,
                              capture_output=True, text=True)

    def test_explicit_runtime_roots_do_not_change_the_native_graph(self):
        result = self.check()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("no JavaScript engine", result.stdout)

    def test_native_application_cannot_pull_engine_through_excluded_runtime_root(self):
        manifest = self.root / "crates/native-app/Cargo.toml"
        with manifest.open("a") as output:
            output.write('\n[dependencies]\ncellule-rpc-qualification={path="../../tools/rpc/host", features=["full"]}\n')
        result = self.check()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("JavaScript engine", result.stderr)
        self.assertIn("v8", result.stderr)

    def test_qualification_runtimes_must_be_explicitly_selected(self):
        manifest = self.root / "tools/rpc/host/Cargo.toml"
        manifest.write_text(manifest.read_text().replace("default=[]", 'default=["full"]'))
        result = self.check()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("must not enable runtimes by default", result.stderr)


if __name__ == "__main__":
    unittest.main()
