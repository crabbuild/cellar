#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Check project discovery and the shared Stop hook without running a coding agent."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest
from unittest import mock

import agent_stop

ROOT = Path(__file__).resolve().parents[1]


class ProjectWorkflows(unittest.TestCase):
    def test_shared_instructions_and_skills(self):
        self.assertTrue((ROOT / "CLAUDE.md").samefile(ROOT / "AGENTS.md"))
        skills = {path.parent.name: path for path in (ROOT / ".agents/skills").glob("cellar-*/SKILL.md")}
        aliases = {path.name: path for path in (ROOT / ".claude/skills").glob("cellar-*")}
        self.assertTrue(skills)
        self.assertEqual(skills.keys(), aliases.keys())
        for name, source in skills.items():
            self.assertTrue((aliases[name] / "SKILL.md").samefile(source), name)

    def test_roles_available_in_both_clients(self):
        roles = {path.stem for path in (ROOT / ".codex/agents").glob("cellar-*.toml")}
        self.assertTrue(roles)
        self.assertEqual(roles, {path.stem for path in (ROOT / ".claude/agents").glob("cellar-*.md")})

    def test_stop_commands_from_a_subdirectory(self):
        # A repository with no HEAD makes the real diff check fail, even when
        # the contributor's working tree is clean. Exercise both launchers.
        folder = tempfile.TemporaryDirectory(prefix="cellar hook ")
        self.addCleanup(folder.cleanup)
        root = Path(folder.name).resolve()
        subprocess.run(["git", "init", "-q"], cwd=root, check=True)
        (root / "tools").mkdir()
        shutil.copyfile(ROOT / "tools/agent_stop.py", root / "tools/agent_stop.py")
        for path in (".claude/settings.json", ".codex/hooks.json"):
            command = json.loads((ROOT / path).read_text())["hooks"]["Stop"][0]["hooks"][0]["command"]
            for enabled, continued, expected in (("0", False, None), ("1", False, "block"), ("1", True, None)):
                with self.subTest(path=path, enabled=enabled, continued=continued):
                    env = dict(os.environ, CLAUDE_PROJECT_DIR=str(root), CELLAR_AGENT_CHECKS=enabled)
                    output = subprocess.check_output(
                        ["sh", "-c", command], cwd=root / "tools", env=env, timeout=5,
                        input=json.dumps({"stop_hook_active": continued}), text=True)
                    self.assertEqual(json.loads(output).get("decision"), expected)

    def test_first_failure_requests_one_retry_without_echoing_output(self):
        failure = subprocess.CompletedProcess([], 1, stderr="private diagnostic")
        with mock.patch.object(agent_stop.subprocess, "run", return_value=failure) as run:
            reply = agent_stop.check_turn({"stop_hook_active": False})
            self.assertEqual(reply["decision"], "block")
            self.assertIn("git diff --check HEAD", reply["reason"])
            self.assertNotIn("private diagnostic", json.dumps(reply))
            self.assertEqual(agent_stop.check_turn({"stop_hook_active": True}), {})
            run.assert_called_once()

    def test_timeout_and_missing_command_do_not_pass(self):
        for error in (FileNotFoundError(), subprocess.TimeoutExpired([], 10)):
            with mock.patch.object(agent_stop.subprocess, "run", side_effect=error):
                self.assertEqual(agent_stop.check_turn({})["decision"], "block")

    def test_passing_checks_allow_stop(self):
        with mock.patch.object(agent_stop.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)):
            self.assertEqual(agent_stop.check_turn({}), {})


if __name__ == "__main__":
    unittest.main()
