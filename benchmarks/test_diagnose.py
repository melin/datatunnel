import tempfile
import unittest
from pathlib import Path

from diagnose import diagnostics


class DiagnosticTest(unittest.TestCase):
    def test_counters_and_gc(self):
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            for phase, count in (("before", 1), ("after", 3)):
                (folder / f"cpu-{phase}.txt").write_text(
                    f"usage_usec {count}\nnr_throttled 1\nthrottled_usec 10\n")
            log = folder / "gc.log"
            log.write_text("GC(1) Pause Young 1.2ms\nGC(2) Concurrent Cycle 12.3ms\n")
            report = diagnostics(folder)
            self.assertEqual(report["pause_ms"], 1.2)
            self.assertEqual(report["postgres_cpu"]["usage_usec"], 2)
            log.write_text("")
            with self.assertRaisesRegex(ValueError, "missing GC"):
                diagnostics(folder)
            (folder / "cpu-after.txt").write_text(
                "usage_usec 0\nnr_throttled 1\nthrottled_usec 10\n")
            with self.assertRaisesRegex(ValueError, "counter reset"):
                diagnostics(folder)

    def test_one_regression_is_not_averaged_away(self):
        from unittest.mock import patch
        from diagnose import pairs

        def sample(path):
            rate = 80 if path.name == "B3" else 100
            return {"config": {}, "narrow": [{"rows_s": rate}] * 4,
                    "skewed": [{"rows_s": 100}] * 4}

        with patch("diagnose.summarize", side_effect=sample), patch("diagnose.diagnostics"):
            result = pairs(Path("samples"))
        self.assertEqual([p["pair"] for p in result if p["state"] == "INVESTIGATE"], [3])
        self.assertEqual(result[2]["tables"]["narrow"]["median_change_pct"], -20)
