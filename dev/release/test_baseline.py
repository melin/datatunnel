from argparse import Namespace
import json
import tarfile
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import baseline

from baseline import BUILDS, COMMANDS, collect_groups, comparison, p95, regression, runtime_hash, size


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


class Checkpoints(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        home = self.base / "example"
        home.mkdir()
        (home / "datatunnel-core-test.jar").touch()
        (home / "release.json").write_text(json.dumps(dict(line="3.5", spark="3.5.8", commit="a" * 40)))
        archive = self.base / "example.tar.gz"
        with tarfile.open(archive, "w:gz") as tar:
            tar.add(home, "example")
        self.args = Namespace(archive=archive, output=self.base / "record.json", settings=None,
                              resources="fixed", previous=None, samples=20, builds=False, resume=False)
        for mock in (patch("baseline.platform.platform", return_value="test"),
                     patch.dict("os.environ", JAVA_HOME="/jdk", SPARK_HOME="/spark"),
                     patch("baseline.subprocess.check_output", return_value='java version "17.0.1"')):
            mock.start()
            self.addCleanup(mock.stop)

    def run_sample(self, timing):
        with tempfile.TemporaryDirectory() as tmp, patch("baseline.measure", side_effect=timing), \
                patch("baseline.runtime_hash", return_value="runtime"):
            baseline.sample(self.args, Path(tmp))
        return json.loads(self.args.output.read_text())

    def test_interrupted(self):
        with self.assertRaises(TimeoutError):
            self.run_sample([1., 2., TimeoutError()])
        self.assertEqual(json.loads(self.args.output.read_text())["samples"]["cold/help"], [1., 2.])
        self.args.resume = True
        self.args.resources = "other"
        with self.assertRaises(ValueError):
            self.run_sample([])
        self.args.resources = "fixed"
        old = self.args.archive.read_bytes()
        self.args.archive.write_bytes(old + b"changed")
        with self.assertRaises(ValueError):
            self.run_sample([])
        self.args.archive.write_bytes(old)
        result = self.run_sample([3.] * 203)
        self.assertEqual(result["samples"]["cold/help"], [1., 2.] + [3.] * 18)
        self.assertEqual(len(result["p95"]), 10)
        self.assertTrue(result["startup_complete"])
        self.assertFalse(result["complete"])

    def test_short_run(self):
        self.args.samples = 1
        result = self.run_sample([2.] * 15)
        self.assertFalse(result["startup_complete"])
        self.assertFalse(result["complete"])
        self.assertEqual(result["p95"], {})

    def test_previous_uses_raw_values_and_checks_coverage(self):
        config = dict(samples=20, builds=True, resources="fixed")
        raw = {key: [100.] * 20 for key in collect_groups(config)}
        prior = dict(environment=config, complete=True, samples=raw, p95={"build/clean": 999})
        state, previous = comparison(prior, config)
        self.assertEqual(state, "matched")
        self.assertEqual(previous["build/clean"], 100.)
        self.assertEqual(comparison(prior, dict(config, resources="other")), ("different-environment", {}))
        self.assertEqual(comparison(dict(prior, complete=False), config), ("incomplete", {}))
        for bad in [[1] * 19, [1] * 21, [True] * 20, [0] * 20, [float("nan")] * 20]:
            raw["build/switch"] = bad
            with self.assertRaises(ValueError):
                comparison(prior, config)
        del raw["build/switch"]
        with self.assertRaises(ValueError):
            comparison(prior, config)

    def test_build_resume_and_regression(self):
        self.args.builds = True
        with patch("baseline.subprocess.run"):
            with self.assertRaises(TimeoutError):
                self.run_sample([100.] * 210 + [TimeoutError()])
            self.args.resume = True
            prior = self.run_sample([100.] * 155)
            self.assertTrue(prior["complete"])
            self.assertTrue(prior["builds_complete"])
            self.args.previous = self.args.output
            self.args.output = self.base / "other.json"
            self.args.resume = False
            data = self.run_sample([100.] * 205 + [121.] * 20 + [120.] * 140)
            self.assertEqual(data["warnings"], ["build/clean"])
            self.assertEqual(data["comparison"], "matched")

    def test_runtime_change(self):
        (self.base / "bin").mkdir()
        (self.base / "bin/spark-submit").touch()
        (self.base / "jars").mkdir()
        with self.assertRaises(ValueError):
            runtime_hash(self.base)
        jar = self.base / "jars/spark-test.jar"
        jar.write_bytes(b"original")
        original = runtime_hash(self.base)
        jar.write_bytes(b"modified")
        self.assertNotEqual(runtime_hash(self.base), original)
