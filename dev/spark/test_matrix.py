import json
import tempfile
import unittest
from pathlib import Path

from matrix import EXPECTED, check, record


class MatrixTests(unittest.TestCase):
    def test_interleaved_log_is_not_a_version_record(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            manifest = folder / "manifest"
            manifest.write_text("bundle")
            log = folder / "smoke.log"
            version = "SMOKE 3.5.8 11 3.3.4 2.12.18"
            log.write_text(version + "26/12/20 06:40:10 INFO BlockManagerInfo: Removed broadcast")
            with self.assertRaises(ValueError):
                record(folder, "3.5", manifest, log)
            report = folder / "smoke.record"
            report.write_text(version + "\n")
            record(folder, "3.5", manifest, report)
            self.assertEqual(json.loads((folder / "3.5-jdk11.json").read_text())["scala"], "2.12.18")

    def test_missing_or_rebuilt(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            manifest = folder / "manifest"
            smoke = folder / "smoke"
            for line, (spark, scala, jdks) in EXPECTED.items():
                manifest.write_text(line)
                for jdk in jdks:
                    smoke.write_text(f"SMOKE {spark} {jdk} 3.4.3 {scala}")
                    record(folder, line, manifest, smoke)
            check(folder)
            for path in list(folder.glob("*.json")):
                content = path.read_text()
                path.unlink()
                with self.assertRaisesRegex(SystemExit, "Missing combination"):
                    check(folder)
                result = json.loads(content)
                result["manifest"] = "0" * 64
                path.write_text(json.dumps(result))
                with self.assertRaisesRegex(SystemExit, "Different bundles"):
                    check(folder)
                path.write_text(content)
