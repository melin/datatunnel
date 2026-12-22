import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import integration as it


class Integration(unittest.TestCase):
    def setUp(self):
        self.ctx = {
            "event": "pull_request",
            "paths": ["core/a"],
            "runId": "42",
            "attempt": 1,
            "head": "a" * 40,
            "artifacts": {"3.5": "b" * 64, "4.1": "c" * 64},
            "images": {
                k: "sha256:" + "d" * 64 for k in ("mysql", "postgresql", "minio")
            },
        }
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.index = []
        for key, case in it.plan(self.ctx).items():
            self.index.append({"caseId": key})
            self.save(
                self.index[-1],
                {
                    "case": case,
                    "result": "PASSED",
                    "resources": ["tmp"],
                    "cleanup": "PASSED",
                    "checks": {
                        "matched": True,
                        "negativeControls": True,
                        "isolation": True,
                        "cancelledPeer": True,
                        "redacted": True,
                    },
                    "started": "2026-01-01T00:00:00Z",
                    "ended": "2026-01-01T00:00:10Z",
                },
            )
        self.first = self.index[0]
        self.path = self.folder / (self.first["caseId"] + ".json")
        self.original = self.path.read_bytes()

    def save(self, item, record):
        raw = json.dumps(record).encode()
        (self.folder / (item["caseId"] + ".json")).write_bytes(raw)
        item["sha256"] = it.digest(raw)

    def errors(self):
        return it.collect(self.ctx, self.folder, self.index)["failures"]

    def test_selection(self):
        for paths, size in [
            ([], 52),
            (["docs/planning/test.md"], 0),
            (["connectors/jdbc/X"], 40),
            (["README.md"], 52),
            (["dev/risks/a"], 52),
            (["unknown"], 52),
            (["connectors/s3/a", "core/b"], 52),
            (["connectors/log/a"], 4),
        ]:
            self.assertEqual(len(it.plan(dict(self.ctx, paths=paths))), size)
        self.assertEqual(len(it.plan(dict(self.ctx, event="local"))), 28)
        self.assertTrue(
            it.collect(dict(self.ctx, paths=["docs/planning/a.md"]), self.folder, [])[
                "failures"
            ]
        )

    def test_exact_set(self):
        self.assertFalse(self.errors())
        self.index.append(self.first)
        self.assertTrue(self.errors())
        self.index.pop()
        self.index.pop()
        self.assertIn("NOT_RUN", self.errors()[0])

    def test_replacement(self):
        for field in json.loads(self.original)["case"]:
            rec = json.loads(self.original)
            rec["case"][field] = "substitute"
            self.save(self.first, rec)
            self.assertTrue(self.errors(), field)
        self.path.write_bytes(self.original)
        self.assertIn("digest", self.errors()[0])
        self.path.unlink()
        self.assertTrue(self.errors())

    def test_run_outcomes(self):
        for result in (
            "FAILED",
            "CANCELLED",
            "TIMEOUT",
            "SKIPPED",
            "BLOCKED",
            "NOT_RUN",
        ):
            self.save(
                self.first,
                dict(json.loads(self.original), result=result, reason="unavailable"),
            )
            self.assertIn(result + "/unavailable", self.errors()[0])
        for change in (
            {"cleanup": "FAILED"},
            {"resources": []},
            {"checks": {}},
            {"checks": {"matched": False}},
            {"ended": "2026-01-02T00:01:00Z"},
        ):
            self.save(self.first, dict(json.loads(self.original), **change))
            self.assertTrue(self.errors())

    def test_ambiguous_inputs(self):
        with self.assertRaises(ValueError):
            it.decode('{"a":1,"a":2}')
        with self.assertRaises(ValueError):
            it.plan(dict(self.ctx, paths=["docs/planning/../x.md"]))

    def test_manifest_tracks_spec(self):
        import yaml

        specs = Path(__file__).resolve().parents[3] / "specs"

        def header(path):
            return yaml.safe_load(path.read_text().split("---")[1])

        req = header(specs / "requirements/technical/test/TR-TEST-006.md")
        for case in it.plan(self.ctx).values():
            tc = header(specs / "tests/test" / (case["test"] + ".md"))
            self.assertEqual(
                (case["requirement"], case["revision"], case["criterionRevision"]),
                (req["id"], req["revision"], req["revision"]),
            )
            self.assertEqual(
                (case["testRevision"], case["method"], case["criterion"]),
                (tc["revision"], tc["method"], tc["verifies"][0]),
            )
            self.assertIn(f"spark-{case['line']}-jdk{case['jdk']}", tc["environments"])
