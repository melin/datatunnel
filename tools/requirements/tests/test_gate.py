"""FRS gate plans, terminal proofs and workflow wiring."""

import sys
import unittest
from pathlib import Path

import yaml

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE))
import gate


class Gate(unittest.TestCase):
    def test_plan(self):
        docs = [b"docs/planning/guide.md"]
        self.assertEqual(gate.plan("pull_request", docs), "docs")
        for path in (
            b"README.md",
            b"docs/getting-started/installation.md",
            b"pom.xml",
            b"specs/new.md",
            b".github/workflows/a.yml",
            b"unknown",
            b"docs/tool.py",
            b"docs/sql/source.md",
            b"docs/examples/distcp.md",
            b"docs/connectors/mysql.md",
            b"examples/sql/quick-start.sql",
            b"dev/docs/check.py",
            b"dev/docs/manual.lock",
            b"docs/README.md",
            b"docs/reference/compatibility.md",
        ):
            self.assertEqual(gate.plan("pull_request", docs + [path]), "full")
        self.assertEqual(gate.plan("push", docs), "full")
        self.assertEqual(gate.plan("pull_request", []), "full")

    def test_results(self):
        for valid in (
            ["docs", "success", "skipped", "skipped", "", "", "skipped", ""],
            ["full"] + ["success"] * 7,
        ):
            self.assertTrue(gate.passed(*valid))
            for i in range(len(valid)):
                for status in (
                    "success",
                    "cancelled",
                    "failure",
                    "skipped",
                    "",
                    "unknown",
                ):
                    if status != valid[i]:
                        changed = valid.copy()
                        changed[i] = status
                        self.assertFalse(gate.passed(*changed), changed)

    def test_wiring(self):
        def workflow(name):
            source = BASE.parents[1] / ".github/workflows" / (name + ".yml")
            return yaml.load(source.read_text(), Loader=yaml.BaseLoader)

        main = workflow("frs")
        self.assertIn("master", main["on"]["push"]["branches"])
        self.assertIn("edited", main["on"]["pull_request"]["types"])
        jobs = main["jobs"]
        steps = jobs["trace"]["steps"]
        manual, = [s["with"] for s in steps if "repository" in s.get("with", {})]
        self.assertEqual(manual["repository"], "melin/datatunnel-website")
        self.assertEqual(manual["ref"], "${{ steps.manual.outputs.revision }}")
        self.assertEqual(manual["persist-credentials"], "false")
        check, = [s for s in steps if "dev/docs/check.py" in s.get("run", "")]
        self.assertEqual(check["env"]["DT_WEBSITE"], "${{ github.workspace }}/" + manual["path"])
        self.assertIn("dev/docs/generate.py --check", check["run"])
        self.assertIn("unittest discover dev/docs", check["run"])
        self.assertEqual(
            jobs["merge-gate"]["needs"], ["trace", "spark", "candidate", "distribution"]
        )
        self.assertEqual(jobs["merge-gate"]["if"], "always()")
        for name, terminal in (
            ("spark", "matrix-check"),
            ("candidate", "collect"),
            ("distribution", "verify"),
        ):
            self.assertEqual(jobs[name]["uses"], f"./.github/workflows/{name}.yml")
            self.assertEqual(jobs[name]["needs"], "trace")
            child = workflow(name)
            self.assertIn(
                terminal, child["on"]["workflow_call"]["outputs"]["verified"]["value"]
            )
            self.assertEqual(child["jobs"][terminal]["steps"][-1]["id"], "proof")
            self.assertEqual(child["permissions"], {"contents": "read"})
