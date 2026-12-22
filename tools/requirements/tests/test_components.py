"""Host regressions use fixtures. Real endpoints are only owned loopback containers."""

import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "dev/risks"))
import components
import integration as it
from review_local import review


class Components(unittest.TestCase):
    def setUp(self):
        self.ctx = {
            "head": "0" * 40,
            "runId": "ut",
            "attempt": 1,
            "event": "isolation",
            "paths": [],
            "artifacts": {"3.5": "a" * 64, "4.1": "b" * 64},
            "images": {k: "sha256:" + "c" * 64 for k in components.PORTS},
        }
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_ownership(self):
        case = next(iter(it.plan(self.ctx).values()))
        a, b = (
            components.World(self.ctx["images"], self.root, i, case) for i in range(2)
        )
        self.assertNotEqual(a.owner, b.owner)
        self.assertFalse(set(a.passwords.values()) & set(b.passwords.values()))
        with patch.object(components, "docker", return_value="") as call:
            components.cleanup(a.owner)
            self.assertEqual(call.call_count, 4)
            for args in call.call_args_list:
                self.assertEqual(args.args[-1], f"label={components.LABEL}={a.owner}")
            with self.assertRaises(ValueError):
                components.cleanup("")
        (b.work / "log").write_text(b.passwords["MINIO_ROOT_PASSWORD"])
        with self.assertRaisesRegex(ValueError, "credential leak"):
            b.check_log()

    def test_evidence(self):
        cases = it.plan(self.ctx)
        self.assertEqual(len(cases), 24)
        self.assertEqual({c["dialect"] for c in cases.values()}, set(components.PORTS))
        index = []
        for key, case in cases.items():
            rec = {
                "case": case,
                "started": "2026-01-01T00:00:00Z",
                "ended": "2026-01-01T00:01:00Z",
                "cleanup": "PASSED",
                "result": "PASSED",
                "resources": ["first", "second"],
                "details": {
                    "hit": "PgSleep",
                    "cancelExit": 143,
                    "distinctPorts": 6,
                    "peer": "completed",
                },
                "checks": {"cancelledPeer": True, "redacted": True, "isolation": True},
            }
            raw = json.dumps(rec).encode()
            (self.root / (key + ".json")).write_bytes(raw)
            index.append({"caseId": key, "sha256": it.digest(raw)})
        (self.root / "index.json").write_text(json.dumps(index))
        self.assertEqual(review(self.ctx, [self.root])["status"], "REVIEW_REQUIRED")
        self.assertEqual(review(self.ctx, [self.root, self.root])["status"], "BLOCKED")
        for field, bad in (
            ("hit", "timeout"),
            ("cancelExit", 0),
            ("peer", "failed"),
            ("distinctPorts", 5),
        ):
            altered = {**rec, "details": {**rec["details"], field: bad}}
            raw = json.dumps(altered).encode()
            (self.root / (key + ".json")).write_bytes(raw)
            index[-1]["sha256"] = it.digest(raw)
            self.assertEqual(
                it.collect(self.ctx, self.root, index)["status"], "BLOCKED"
            )

    def test_fault_evidence(self):
        ctx = {**self.ctx, "event": "fault"}
        cases = it.plan(ctx)
        self.assertEqual(len(cases), 12)
        self.assertEqual({case["test"] for case in cases.values()}, {"TC-TEST-012"})
        self.assertEqual(
            {case["faultPoint"] for case in cases.values()},
            {"partition-check", "before-commit", "lost-ack"},
        )
        key = "postgresql-lost-ack-4.1-21"
        case = cases[key]
        proof = {
            "hit": "lost-ack",
            "attempts": 1,
            "rows": 4,
            "commitCalls": 1,
            "commits": 1,
            "acks": 0,
            "constraintCalls": 8,
            "reported": "UNKNOWN",
            "retry": "rejected",
            "ddl": "unchanged",
        }

        def check(details):
            raw = json.dumps(
                {
                    "case": case,
                    "result": "PASSED",
                    "cleanup": "PASSED",
                    "resources": ["one"],
                    "started": "2026-01-01T00:00:00Z",
                    "ended": "2026-01-01T00:00:10Z",
                    "checks": {
                        "keys": True,
                        "dependencies": True,
                        "replayRejected": True,
                    },
                    "details": details,
                }
            ).encode()
            (self.root / (key + ".json")).write_bytes(raw)
            return it.validate_report(self.root, {"sha256": it.digest(raw)}, case)

        self.assertIsNone(check(proof))
        for field, bad in (
            ("hit", "before-commit"),
            ("attempts", 2),
            ("retry", "allowed"),
            ("commitCalls", 2),
            ("rows", 10000),
            ("commits", 0),
            ("reported", "SUCCESS"),
            ("acks", 1),
            ("ddl", "changed"),
        ):
            self.assertEqual(check({**proof, field: bad}), "missing fault proof")
