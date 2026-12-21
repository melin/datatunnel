from pathlib import Path
import tempfile
import unittest

from baseline import BUILDS, COMMANDS, p95, regression, size


class Baseline(unittest.TestCase):
    def test_boundaries(self):
        with self.assertRaises(ValueError):
            p95([1] * 19)
        self.assertEqual(p95(range(20, 0, -1)), 19)
        self.assertEqual(p95(range(1, 22)), 20)
        self.assertFalse(regression([120] * 20, 100))
        self.assertTrue(regression([121] * 20, 100))
        self.assertEqual(len(BUILDS), 6)
        self.assertEqual([v[0] for v in COMMANDS.values()], [500, 1000, 2000, 3000, 15000])

    def test_layout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cli = root / "lib/cli"
            cli.mkdir(parents=True)
            artifact = root / "archive"
            artifact.write_bytes(b"123")
            (cli / "dep.jar").write_bytes(b"12")
            (root / "lib/datatunnel-core-a.jar").touch()
            self.assertEqual(size(root, artifact), {"cli": 2, "archive": 3})
            for name in ["datatunnel-core-a.jar", "spark-core.jar", "scala-library.jar", "python3", "extra.py"]:
                with self.subTest(name=name), self.assertRaises(ValueError):
                    (cli / name).touch()
                    size(root, artifact)
                (cli / name).unlink()
