import copy
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE))
import branch


class Branch(unittest.TestCase):
    def test_cleanup(self):
        options = dict(clean=True, integrated=True, green=True, dependent=False)
        with patch.object(branch.subprocess, "run") as run:
            run.return_value.returncode = 0
            args = ("codex/topic", "a" * 40, "b" * 40)
            self.assertEqual(branch.cleanup(*args, **options)["expectedTip"], "a" * 40)
            run.assert_called_once_with(
                ["git", "merge-base", "--is-ancestor", *args[1:]]
            )
            for key in options:
                with self.assertRaises(ValueError):
                    branch.cleanup(*args, **{**options, key: not options[key]})
            for name in ("master", "branch-legacy", "branch-5.x", "main"):
                with self.assertRaises(ValueError):
                    branch.cleanup(name, *args[1:], **options)
            run.return_value.returncode = 1
            with self.assertRaises(ValueError):
                branch.cleanup(*args, **options)

    def test_backport(self):
        msg = "fix(dev): [TR-DEV-009] 回移修复\n\nRefs: TR-DEV-009"
        picked = msg + "\n(cherry picked from commit abc)"
        with patch.object(branch, "git", side_effect=[msg, picked, "parent", "parent"]):
            branch.backport("abc", "def")
        for invalid in (
            [msg, msg],
            [msg, picked.replace("009", "008")],
            [msg, picked, "a b"],
        ):
            with (
                patch.object(branch, "git", side_effect=invalid),
                self.assertRaises(ValueError),
            ):
                branch.backport("abc", "def")

    def test_versions(self):
        self.assertEqual(
            [branch.support(8, i) for i in (8, 7, 6, 5)],
            ["Active", "Maintenance", "Security Only", "EOL"],
        )
        for suffix in ("-alpha1", "-beta1", "-rc1", ""):
            branch.tag_check(
                "5.0.0", "tag-5.0.0" + suffix, annotated=True, existing=False
            )
        for tag, annotated, existing in (
            ("tag-5.0.0", False, False),
            ("tag-5.0.0", True, True),
            ("tag-5.0.0-rc0", True, False),
            ("tag-6.0.0", True, False),
        ):
            with self.assertRaises(ValueError):
                branch.tag_check("5.0.0", tag, annotated=annotated, existing=existing)

    def test_promotion(self):
        lock = dict(
            commit="a" * 40,
            artifacts={
                k: dict(index="b" * 64, buildLog="c" * 64) for k in ("3.5", "4.1")
            },
        )
        branch.promotion("5.0.0", lock, lock)
        for version, change in [
            ("5.0.0-SNAPSHOT", lambda x: None),
            ("5.0.0", lambda x: x.update(commit="e" * 40)),
            ("5.0.0", lambda x: x["artifacts"].pop("4.1")),
            ("5.0.0", lambda x: x["artifacts"]["3.5"].update(index="d" * 64)),
        ]:
            other = copy.deepcopy(lock)
            change(other)
            with self.assertRaises(ValueError):
                branch.promotion(version, lock, other)
        with self.assertRaises(ValueError):
            branch.promotion(
                "5.0.0", dict(lock, artifacts={}), dict(lock, artifacts={})
            )

    def test_authority(self):
        root = BASE.parents[1]
        policy = (root / "AGENTS.md").read_text()
        skill = (root / ".agents/skills/dt-branch/SKILL.md").read_text()
        for phrase in ("草稿 PR", "专项授权", "生产环境", "其他仓库"):
            self.assertIn(phrase, policy)
            self.assertIn(phrase, skill)
