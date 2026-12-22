"""Scheduling regressions using archived synthetic-data observations."""

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "dev/risks"))
import batch
from batch import it


class Batch(unittest.TestCase):
    def setUp(self):
        env = patch.dict(
            os.environ, BATCH="candidate", REVISION="a" * 40, RUN_ID="234", ATTEMPT="2"
        )
        env.start()
        self.addCleanup(env.stop)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.images = {k: "sha256:" + "f" * 64 for k in batch.IMAGES}

    def builds(self):
        return {
            k: dict(batch.identity(), line=k, archive="a" * 64, runtime="b" * 64)
            for k in it.RUNTIMES
        }

    def test_no_nightly_entry(self):
        source = (ROOT / ".github/workflows/integration.yml").read_text()
        workflow = yaml.load(source, Loader=yaml.BaseLoader)
        self.assertEqual(set(workflow["on"]), {"workflow_dispatch", "workflow_call"})
        self.assertFalse(workflow["on"]["workflow_dispatch"])
        self.assertNotIn("schedule", source)
        with patch.dict(os.environ, BATCH="schedule"), self.assertRaises(ValueError):
            batch.identity()
        with self.assertRaises(ValueError):
            it.select("schedule", [])

    def test_scopes_and_stale_attempt(self):
        for trigger, count in (("pr", 28), ("candidate", 64)):
            os.environ["BATCH"] = trigger
            builds = self.builds()
            plan = batch.contexts(builds, {} if trigger == "pr" else self.images)
            self.assertEqual(sum(len(it.plan(c)) for c in plan.values()), count)
            self.assertTrue(all(trigger in c["runId"] for c in plan.values()))
            builds["3.5"]["attempt"] = 1
            with self.assertRaises(ValueError):
                batch.contexts(builds, self.images)
        with self.assertRaises(KeyError):
            batch.contexts(self.builds(), {})

    def fixture(self):
        plan = batch.contexts(self.builds(), self.images)
        for mode, ctx in plan.items():
            filename = "local-reports" if mode == "local" else mode + "-raw"
            data = ROOT / "specs/reports/1.0.0-dev/Q2" / (filename + ".jsonl")
            expected = it.plan(ctx)
            for row in data.read_bytes().splitlines():
                rec = it.decode(row)
                key = rec["case"]["caseId"]
                case = expected[key]
                # Test fixture only. Never persist these substituted identities as EV.
                rec["case"] = case
                folder = self.root / f"{case['line']}-{case['jdk']}" / mode
                folder.mkdir(parents=True, exist_ok=True)
                batch.write(folder / (key + ".json"), rec)
                idx = folder / "index.json"
                items = batch.read(idx) if idx.exists() else []
                items.append(
                    {
                        "caseId": key,
                        "sha256": it.digest((folder / (key + ".json")).read_bytes()),
                    }
                )
                batch.write(idx, items)
        return plan

    def test_strict_inventory(self):
        plan = self.fixture()

        def status():
            return batch.review(plan, self.root)["status"]

        self.assertEqual(status(), "REVIEW_REQUIRED")
        folder = self.root / "4.1-21" / "isolation"
        idx = folder / "index.json"
        original = batch.read(idx)
        for items in (
            [],
            original[:-1],
            original + original[:1],
            original[1:] + original[1:2],
        ):
            batch.write(idx, items)
            self.assertEqual(status(), "BLOCKED")
        batch.write(idx, original)
        extra = folder / "extra.json"
        extra.touch()
        self.assertEqual(status(), "BLOCKED")
        extra.unlink()
        idx.unlink()
        self.assertEqual(status(), "BLOCKED")

    def test_wrong_identity_even_with_fresh_checksum(self):
        plan = self.fixture()
        folder = self.root / "3.5-17" / "isolation"
        idx = folder / "index.json"
        items = batch.read(idx)
        path = folder / (items[0]["caseId"] + ".json")
        original = batch.read(path)
        for field, value in (
            ("head", "d" * 40),
            ("artifactDigest", "e" * 64),
            ("attempt", 1),
            ("protocol", "s3a-other"),
            ("dialect", "oss"),
            ("criterionRevision", 0),
            ("direction", "wrong"),
            ("imageDigest", "sha256:" + "c" * 64),
        ):
            batch.write(path, dict(original, case={**original["case"], field: value}))
            items[0]["sha256"] = it.digest(path.read_bytes())
            batch.write(idx, items)
            self.assertEqual(batch.review(plan, self.root)["status"], "BLOCKED", field)

    def test_cleanup_restricted_to_recorded_owners(self):
        journal = self.root / "owners"
        owner = "dtq23-" + "a" * 32
        journal.write_text(owner + "\n")
        with (
            patch.dict(os.environ, DT_BATCH_OWNERS=str(journal)),
            patch.object(batch.components, "local_engine"),
            patch.object(batch.components, "cleanup") as clean,
        ):
            batch.main("cleanup")
            clean.assert_called_once_with(owner)
