"""Independent Q2.2 comparator regressions, run with governance CI."""

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "dev/risks"))
from compare_rows import SIZES, differences, encode, generate, value


class Rows(unittest.TestCase):
    def test_sizes_and_order(self):
        for size in SIZES:
            rows = list(generate(17, size))
            self.assertEqual(len(rows), size)
            self.assertFalse(differences(generate(17, size), reversed(rows)))
        self.assertNotEqual(rows, list(generate(18, size)))
        self.assertEqual(rows[15], rows[16])
        self.assertNotEqual(rows[0], rows[1])
        self.assertEqual(rows[0][0], rows[1][0])

    def test_multiset(self):
        rows = list(generate(11, 20))
        diff = differences(rows, rows[1:] + [rows[16]])
        self.assertEqual(sum(r["missing"] for r in diff.values()), 1)
        self.assertEqual(sum(r["extra"] for r in diff.values()), 1)
        self.assertNotIn("中文", json.dumps(diff, ensure_ascii=False))
        self.assertNotIn("9999", json.dumps(diff))
        swapped = [x.copy() for x in rows]
        swapped[0][2], swapped[1][2] = swapped[1][2], swapped[0][2]
        self.assertEqual(
            next(iter(differences(rows, swapped).values()))["columns"],
            ["row-combination"],
        )

    def test_types(self):
        for x, y in [(None, ""), ("中文", "中文\x00"), ("é", "e\u0301")]:
            self.assertNotEqual(
                encode([x], [("a", "text")]), encode([y], [("a", "text")])
            )
        self.assertNotEqual(
            encode(["YQ=="], [("a", "bytes")]), encode(["a"], [("a", "text")])
        )
        self.assertEqual(value("decimal", "1.23000"), value("decimal", "1.23"))
        self.assertEqual(
            value("instant", "2026-01-01T00:00:00Z"),
            value("instant", "2026-01-01T08:00:00+08:00"),
        )
        for kind, bad in [
            ("decimal", "1.00001"),
            ("decimal", "NaN"),
            ("decimal", "100000000000000"),
            ("instant", "2026-01-01T00:00:00"),
            ("local", "2026-01-01T00:00:00Z"),
            ("local", "2026-01-01T00:00:00.1234567"),
            ("int", True),
            ("bytes", "bad"),
        ]:
            with self.assertRaisesRegex(ValueError, "invalid column test"):
                encode([bad], [("test", kind)])
