import unittest
from pathlib import Path
from unittest.mock import patch

import snapshot


class SnapshotTest(unittest.TestCase):
    def test_missing_direction(self):
        read = {("demo", "read"): [("demo.jar", "Reader")]}
        with patch.object(snapshot, "declarations", return_value={("demo", "write")}):
            result = snapshot.matrix(
                Path("reader-only.tar.gz"), "fixture", read, read, set()
            )
        self.assertIn("reader-only.tar.gz", result)
        self.assertIn("demo | write | √ | — | — | — | 声明缺包 | NOT_RUN", result)
        self.assertNotIn("PASSED", result)

    def test_missing_class(self):
        with self.assertRaises(ValueError):
            snapshot.register({}, "demo=Missing", "read", "fixture", set())

    def test_credential(self):
        data = (
            (snapshot.HERE / "cases.tsv")
            .read_text()
            .replace("${DT_PASSWORD}", "unsafe")
        )
        with (
            patch.object(Path, "open", unittest.mock.mock_open(read_data=data)),
            self.assertRaisesRegex(ValueError, "unsafe password"),
        ):
            snapshot.cases()


class FrozenInputs(unittest.TestCase):
    def test_legacy_baseline(self):
        entries = snapshot.declarations()
        self.assertEqual(len(entries), 66)
        self.assertIn(("oceabase", "read"), entries)
        self.assertIn(("guassdb", "write"), entries)
        self.assertEqual(len(snapshot.cases()), 10)
