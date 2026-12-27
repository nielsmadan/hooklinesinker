import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name("doctor.sh")
LEFTHOOK = Path(__file__).resolve().parent.parent / "lefthook.yml"
NODE = shutil.which("node")


class DoctorTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.log = self.root / "calls.jsonl"
        self.env = dict(
            os.environ,
            PATH=str(self.root) + os.pathsep + os.environ["PATH"],
            DOCTOR_TEST_LOG=str(self.log),
            DOCTOR_TEST_PYTHON="3.12.0",
            DOCTOR_TEST_NODE="24.0.0",
            DOCTOR_TEST_HOOKS="0",
        )
        for name in ["cargo", "rustc", "python3", "node", "npm", "lefthook"]:
            path = self.root / name
            path.write_text(
                f"#!{sys.executable}\n"
                "import json, os, sys\n"
                "from pathlib import Path\n"
                "name = Path(sys.argv[0]).name\n"
                "with open(os.environ['DOCTOR_TEST_LOG'], 'a') as log:\n"
                "    log.write(json.dumps([name, *sys.argv[1:]]) + '\\n')\n"
                "if name == 'python3':\n"
                "    version = tuple(int(part) for part in os.environ['DOCTOR_TEST_PYTHON'].split('.'))\n"
                "    code = f'import sys; sys.version_info = {version!r}\\n' + sys.argv[-1]\n"
                f"    os.execv({sys.executable!r}, [{sys.executable!r}, '-c', code])\n"
                "if name == 'node':\n"
                "    version = json.dumps(os.environ['DOCTOR_TEST_NODE'])\n"
                '    code = "Object.defineProperty(process.versions, \'node\', {value: " + version + "});" + sys.argv[-1]\n'
                f"    os.execv({NODE!r}, [{NODE!r}, '-e', code])\n"
                "if name == 'lefthook' and sys.argv[1:] == ['check-install']:\n"
                "    sys.exit(int(os.environ['DOCTOR_TEST_HOOKS']))\n"
            )
            path.chmod(0o755)

    def invoke(self):
        return subprocess.run(
            ["/bin/bash", str(SCRIPT)],
            cwd=self.root,
            env=self.env,
            capture_output=True,
            text=True,
        )

    def test_accepts_ready_checkout_without_installing_or_testing(self):
        result = self.invoke()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        for name in [
            "cargo",
            "rustc",
            "rustfmt",
            "clippy",
            "Python 3.9+",
            "Node 22.12+",
            "npm",
            "lefthook",
            "Git hooks",
        ]:
            self.assertIn(f"ok       {name}", result.stdout)
        calls = [json.loads(line) for line in self.log.read_text().splitlines()]
        self.assertEqual(
            calls[:4],
            [
                ["cargo", "--version"],
                ["rustc", "--version"],
                ["cargo", "fmt", "--version"],
                ["cargo", "clippy", "--version"],
            ],
        )
        self.assertEqual(calls[-2:], [["lefthook", "version"], ["lefthook", "check-install"]])
        self.assertEqual(len(calls), 9)

    def test_checks_python_version_at_the_tooling_boundary(self):
        for version, expected in [
            ("2.7.18", 1),
            ("3.8.0", 1),
            ("3.8.19", 1),
            ("3.9.0", 0),
            ("3.12.0", 0),
        ]:
            with self.subTest(version=version):
                self.env["DOCTOR_TEST_PYTHON"] = version
                result = self.invoke()
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                if expected:
                    self.assertIn("MISSING  Python 3.9+", result.stdout)

    def test_checks_node_version_at_the_adapter_tooling_boundary(self):
        for version, expected in [
            ("20.20.0", 1),
            ("22.6.0", 1),
            ("22.11.0", 1),
            ("22.12.0", 0),
            ("24.0.0", 0),
        ]:
            with self.subTest(version=version):
                self.env["DOCTOR_TEST_NODE"] = version
                result = self.invoke()
                self.assertEqual(result.returncode, expected, result.stdout + result.stderr)
                if expected:
                    self.assertIn("MISSING  Node 22.12+", result.stdout)

    def test_missing_hooks_report_setup_instruction(self):
        self.env["DOCTOR_TEST_HOOKS"] = "1"
        result = self.invoke()
        self.assertEqual(result.returncode, 1)
        self.assertIn("MISSING  Git hooks — run: just setup", result.stdout)

    def test_pre_push_hook_uses_curtains_when_present_and_falls_back_to_just_check(self):
        match = re.search(
            r"(?ms)^pre-push:\s*\n.*?^\s+check:\s*\n\s+run:\s*(.+)$",
            LEFTHOOK.read_text(),
        )
        self.assertIsNotNone(match, "pre-push check command missing from lefthook.yml")
        command = match.group(1).strip()

        for with_curtains, expected in [
            (True, [["curtains", "run", "--", "just", "check"]]),
            (False, [["just", "check"]]),
        ]:
            with self.subTest(with_curtains=with_curtains):
                with tempfile.TemporaryDirectory() as directory:
                    bin_dir = Path(directory)
                    log = bin_dir / "calls.jsonl"
                    tools = ["just", "curtains"] if with_curtains else ["just"]
                    for tool in tools:
                        stub = bin_dir / tool
                        stub.write_text(
                            f"#!{sys.executable}\n"
                            "import json, os, sys\n"
                            "from pathlib import Path\n"
                            "with open(os.environ['HOOK_TEST_LOG'], 'a') as f:\n"
                            "    f.write(json.dumps([Path(sys.argv[0]).name, *sys.argv[1:]]) + '\\n')\n"
                        )
                        stub.chmod(0o755)
                    result = subprocess.run(
                        ["/bin/sh", "-c", command],
                        cwd=bin_dir,
                        env={"PATH": str(bin_dir), "HOOK_TEST_LOG": str(log)},
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    calls = [json.loads(line) for line in log.read_text().splitlines()]
                    self.assertEqual(calls, expected)


if __name__ == "__main__":
    unittest.main()
