"""Synthetic execution records only live in temporary fixture directories."""

import contextlib
import csv
import json
import shutil
import sys
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import yaml
from jsonschema import Draft202012Validator

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE))
from dt_req.catalog import SCHEMAS, Catalog, parse
from dt_req.cli import command, main, parser
from dt_req.reports import generate, trace
from dt_req.status import Assessment

ROOT = BASE.parents[1]
REQ = "TR-BUILD-001"
TASK = "TASK-BUILD-001"
V = "5.0.0"


class Workflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.repo = Catalog(ROOT)
        assert not cls.repo.errors, cls.repo.errors

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for directory in (
            "docs/planning",
            "specs/registry",
            "specs/templates",
            "specs/releases",
        ):
            shutil.copytree(ROOT / directory, self.root / directory)
        for id in [
            "TDS-BUILD-001",
            REQ,
            "TR-BUILD-002",
            TASK,
            "TASK-BUILD-002",
            "TC-BUILD-001",
            "TC-BUILD-002",
            "TC-BUILD-003",
            "TC-BUILD-004",
        ]:
            self.copy(id)
        # Keep the review fixture independent of actual M0 delivery progress.
        for key in (REQ, "TR-BUILD-002"):
            self.edit(key, approvalStatus="REVIEWING")
        self.edit("TDS-BUILD-001", status="REVIEWING")
        for key in (TASK, "TASK-BUILD-002"):
            self.edit(
                key, status="TODO", completion=None, blocked=None, blockReason=None
            )

    def copy(self, key):
        p = self.root / self.repo.paths[key]
        p.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / self.repo.paths[key], p)

    def edit(self, key, **fields):
        p = self.root / self.repo.paths[key]
        _, info, body = p.read_text().split("---", 2)
        data = parse(info)
        for name, value in fields.items():
            if value is None:
                data.pop(name, None)
            else:
                data[name] = value
        p.write_text("---\n" + yaml.safe_dump(data, allow_unicode=True) + "---" + body)

    def candidate(self):
        self.edit(REQ, approvalStatus="APPROVED")
        self.edit("TDS-BUILD-001", status="APPROVED")
        self.edit(
            TASK,
            status="DONE",
            completion={
                "commit": "deadbee",
                "report": "fixture",
                "expected": "ok",
                "actual": "ok",
            },
        )
        p = self.root / "specs/releases" / V / "scope.yaml"
        scope = parse(p.read_text())
        scope["artifacts"] = {"host": {"gitCommit": "deadbee", "digest": "fixture"}}
        p.write_text(yaml.safe_dump(scope))

    def record(self, n, number=1, **updates):
        d = {
            "schemaVersion": "1.0",
            "evidenceId": f"EV-fixture-{n}-{number}",
            "testCaseId": f"TC-BUILD-{n:03}",
            "testRevision": 1,
            "requirements": {REQ: 1},
            "criteria": [f"AC-{REQ}-{n:02}"],
            "environment": "host",
            "environmentDetails": {"source": "synthetic"},
            "version": V,
            "gitCommit": "deadbee",
            "artifactDigest": "fixture",
            "method": "build",
            "result": "PASSED",
            "executedAt": f"2026-01-01T00:00:0{number}Z",
            "expected": "ok",
            "actual": "ok",
            "reportPath": "fixture",
        }
        d.update(updates)
        p = self.root / "specs/evidence" / (d["evidenceId"] + ".json")
        p.parent.mkdir(exist_ok=True)
        p.write_text(json.dumps(d))

    def view(self):
        c = Catalog(self.root)
        self.assertFalse(c.errors, c.errors)
        return Assessment(c)

    def test_registered_schemas(self):
        for p in SCHEMAS.glob("*.schema.json"):
            Draft202012Validator.check_schema(json.loads(p.read_text()))

    def test_decision_and_packages(self):
        self.assertTrue({f"Q{n}" for n in range(1, 96)} <= self.repo.sources.keys())
        for wp in self.repo.milestones["packages"]:
            self.assertTrue(self.repo.children(wp, "task"), wp)
        for key in (
            "FR-COMMIT-001",
            "FR-COMMIT-002",
            "TC-COMMIT-002",
            "TASK-COMMIT-001",
        ):
            self.assertIn(key, trace(self.repo, "Q25"))

    def test_dangling_and_cross_type(self):
        self.edit(TASK, dependsOn=["TASK-X-999"], designs=[REQ])
        self.assertGreaterEqual(len(Catalog(self.root).errors), 2)

    def test_cycle(self):
        self.edit(TASK, dependsOn=["TASK-BUILD-002"])
        self.assertTrue(any("循环" in e for e in Catalog(self.root).errors))

    def test_duplicate_yaml_key(self):
        with self.assertRaises(ValueError):
            parse("a: 1\na: 2")

    def test_duplicate_id(self):
        p = self.root / self.repo.paths[TASK]
        q = p.parent / "copy" / p.name
        q.parent.mkdir()
        shutil.copyfile(p, q)
        self.assertTrue(any("重复 ID" in e for e in Catalog(self.root).errors))

    def test_no_approval_or_evidence(self):
        state = self.view().assess(REQ)
        self.assertFalse(state["ready"])
        self.assertEqual(state["cases"]["percent"], 100)
        self.assertEqual(state["criteria"]["percent"], 0)

    def test_ready_and_dependencies(self):
        self.edit(REQ, approvalStatus="APPROVED")
        self.edit("TDS-BUILD-001", status="APPROVED")
        a = self.view()
        self.assertFalse(a.task_gaps(TASK))
        self.assertIn("未完成 " + TASK, a.task_gaps("TASK-BUILD-002"))

    def test_complete_and_latest_failure(self):
        self.candidate()
        self.record(1)
        self.record(2)
        self.assertEqual(self.view().assess(REQ)["status"], "VERIFIED")
        self.record(1, 2, result="FAILED")
        self.assertEqual(self.view().assess(REQ)["status"], "IMPLEMENTED")

    def test_skip_never_passes(self):
        self.candidate()
        self.record(1, result="SKIPPED")
        self.record(2, result="BLOCKED")
        self.assertEqual(self.view().assess(REQ)["criteria"]["done"], 0)

    def test_expired_evidence(self):
        self.candidate()
        self.record(1, artifactDigest="other")
        self.record(2, testRevision=2)
        self.assertEqual(self.view().assess(REQ)["criteria"]["done"], 0)
        self.record(1, 2)
        self.edit(REQ, revision=2)
        self.assertEqual(self.view().assess(REQ)["criteria"]["done"], 0)

    def test_invalid_record(self):
        self.record(1, requirements={"FR-INC-001": 1})
        self.assertTrue(Catalog(self.root).errors)

    def test_no_artifact(self):
        self.record(1)
        self.assertEqual(self.view().assess(REQ)["criteria"]["done"], 0)

    def test_release_and_empty_scope(self):
        a = self.view()
        self.assertEqual(a.release(V)["status"], "BLOCKED")
        self.assertIsNone(a.coverage("5.5.0")["cases"]["percent"])
        self.assertEqual(a.release("5.5.0")["status"], "BLOCKED")

    def test_new_each_kind(self):
        for name in ("fr", "nfr", "tr", "design", "task", "test", "bug", "change"):
            args = parser().parse_args(
                ["new", name, "--domain", "BUILD", "--requirement", REQ]
            )
            code, path = command(Catalog(self.root), args)
            self.assertEqual(code, 0)
            self.assertTrue((self.root / path).exists())
        self.assertFalse(Catalog(self.root).errors)

    def test_refresh_tracked_version_coverage(self):
        a = self.view()
        path = generate(a, "coverage", V, "md")[0]
        report = self.root / path
        expected = report.read_text()
        report.write_text("stale")
        baseline = report.with_name("baseline-" + V + ".json")
        baseline.write_text("unchanged")
        self.assertIn(path, generate(a, "all", None, "md"))
        self.assertEqual(report.read_text(), expected)
        self.assertEqual(baseline.read_text(), "unchanged")

    def test_derived_reports(self):
        a = self.view()
        paths = generate(a, "all", None, "md")
        self.assertEqual(len(paths), 7)
        path = generate(a, "matrix", V, "csv")[0]
        with (self.root / path).open() as f:
            self.assertEqual(len(list(csv.reader(f))), 5)
        path = generate(a, "matrix", V, "json")[0]
        self.assertEqual(len(json.loads((self.root / path).read_text())), 4)

    def test_cli_codes(self):
        for args, expected in [
            (["validate"], 0),
            (["ready", TASK], 3),
            (["verify", REQ], 3),
            (["show", "UNKNOWN"], 2),
            (["release-check", V], 3),
        ]:
            out = StringIO()
            with (
                contextlib.chdir(self.root),
                patch.object(sys, "argv", ["dt-req", *args, "--format", "json"]),
                contextlib.redirect_stdout(out),
            ):
                self.assertEqual(main(), expected)
            json.loads(out.getvalue())

    def test_baseline_change(self):
        before = self.view().c.baseline(V)
        self.edit(REQ, revision=2)
        self.assertNotEqual(before, self.view().c.baseline(V))

    def test_evidence_must_match_test_case(self):
        self.record(1, criteria=["AC-TR-BUILD-001-02"])
        self.assertTrue(any("证据超出" in e for e in Catalog(self.root).errors))

    def test_cross_stage_deadlock(self):
        self.edit("TASK-BUILD-002", milestone="M1", workPackage="M1.1", dependsOn=[])
        self.edit(TASK, dependsOn=["TASK-BUILD-002"])
        self.assertTrue(any("循环" in e for e in Catalog(self.root).errors))

    def test_decision_verification(self):
        code, r = command(self.repo, parser().parse_args(["verify", "Q25"]))
        self.assertEqual(
            {o["id"] for o in r["requirements"]}, {"FR-COMMIT-001", "FR-COMMIT-002"}
        )
        self.assertEqual(
            code, 0 if all(not o["blockers"] for o in r["requirements"]) else 3
        )

    def test_release_requires_frozen_matching_files(self):
        self.candidate()
        self.record(1)
        self.record(2)
        self.edit("TR-BUILD-002", approvalStatus="CANCELLED")
        self.edit("TASK-BUILD-002", status="CANCELLED")
        folder = self.root / "specs/releases" / V
        path = folder / "scope.yaml"
        scope = parse(path.read_text())
        scope["gates"] = dict.fromkeys(scope["gates"], True)
        scope["artifacts"] = dict.fromkeys(self.repo.envs, scope["artifacts"]["host"])
        path.write_text(yaml.safe_dump(scope))
        a = self.view()
        self.assertEqual(a.release(V)["status"], "BLOCKED")
        (folder / "baseline.json").write_text(json.dumps(a.c.baseline(V)))
        self.assertEqual(self.view().release(V)["status"], "READY")
        self.edit(REQ, title="changed")
        self.assertEqual(self.view().release(V)["status"], "BLOCKED")
