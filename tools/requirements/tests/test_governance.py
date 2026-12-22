"""Exercise real indexes without modifying the developer's Git history."""

import contextlib
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE))
from dt_req import commits
from dt_req.status import Assessment
from dt_req.catalog import Catalog
from dt_req.cli import command, parser

ROOT = BASE.parents[1]
KEY = "TASK-DEV-002"
MSG = """feat(frs): [TR-DEV-002] 增加提交检查

Refs: TR-DEV-002
Design: TDS-DEV-001
Task: TASK-DEV-002
AC: AC-TR-DEV-002-01"""


class Governance(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = Catalog(ROOT)

    def test_development_deferral(self):
        cat = self.catalog
        a = Assessment(cat)
        task = "TASK-FILE-002"
        cli = "TASK-CLI-001"
        entry = dict(decision="APPROVED", targetVersion="5.0.0", resume="OSS")
        with tempfile.TemporaryDirectory() as tmp, patch.object(
            cat, "specs", Path(tmp)
        ), patch.dict(cat.milestones, developmentDeferrals={task: entry}), patch.dict(
            a.o[task], status="IN_PROGRESS", blocked=True, blockReason="missing OSS"
        ), patch.dict(a.o["TASK-OLAP-001"], status="DONE", completion=True, blocked=False):
            gap = "前置里程碑未完成 M5"
            self.assertIn(gap, a.task_gaps(cli))
            report = Path(tmp) / "reports/5.0.0/M5/TASK-FILE-002.md"
            report.parent.mkdir(parents=True)
            report.write_text("TASK-FILE-002 FR-FILE-002 missing OSS")
            self.assertNotIn(gap, a.task_gaps(cli))
            self.assertIn(gap, a.task_gaps(cli, development=False))
            self.assertFalse(a.done(task))
            self.assertIn("任务阻断或取消", a.task_gaps(task))
            self.assertNotIn("任务阻断或取消", a.task_gaps(task, quality=True))
            self.assertIn("任务未完成 " + task, a.assess("FR-FILE-002")["blockers"])
            with patch.dict(a.o[cli], dependsOn=[task]):
                self.assertIn("未完成 " + task, a.task_gaps(cli))
            with patch.dict(a.o[task], verification=[]):
                self.assertIn("缺少 verification", a.task_gaps(task, quality=True))
            for change in (dict(decision="DRAFT"), dict(resume=" "), dict(targetVersion="6")):
                with patch.dict(entry, change):
                    self.assertIn(gap, a.task_gaps(cli))
            for change in (dict(status="CANCELLED"), dict(blockReason="new"),
                           dict(blocked=False), dict(requirements=["FR-FILE-001"])):
                with patch.dict(a.o[task], change):
                    self.assertFalse(a.deferred(task))
            with patch.dict(a.o["TASK-FILE-001"], blocked=True):
                self.assertIn(gap, a.task_gaps(cli))

    def test_invalid_messages(self):
        for text in [
            "update",
            MSG.splitlines()[0],
            MSG.replace("TR-DEV-002", "TR-DEV-999"),
            MSG.replace(KEY, "TASK-DEV-001"),
            MSG.replace("AC-TR-DEV-002", "AC-TR-DEV-003"),
            MSG.replace("TDS-DEV-001", "TDS-BUILD-001"),
            MSG.split("Design:")[0],
        ]:
            with self.subTest(text=text), self.assertRaises(ValueError):
                commits.validate_message(self.catalog, text, {"pom.xml"})

    def test_bootstrap(self):
        commits.validate_message(
            self.catalog,
            "docs(frs): [TR-DEV-002] 新增规格\n\nRefs: TR-DEV-002",
            {"specs/a.md"},
        )
        commits.validate_message(self.catalog, MSG, {"tool.py"})

    def fixture(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        for p in (
            "specs/registry",
            "specs/releases",
            "specs/requirements/technical/dev",
            "specs/designs/dev",
            # Match the DEV-only requirements and designs above. Other domains
            # can share this governance version and depend on product tasks.
            "specs/tasks/1.0.0-dev/DEV",
            "specs/tasks/1.0.0-dev/Q1",
            "docs/planning",
        ):
            shutil.copytree(ROOT / p, root / p)
        for path in (root / "specs/tasks").rglob("*.md"):
            import yaml

            _, meta, body = path.read_text().split("---", 2)
            data = yaml.safe_load(meta)
            data["status"] = "TODO"
            for field in ("completion", "blocked", "blockReason"):
                data.pop(field, None)
            path.write_text(
                "---\n" + yaml.safe_dump(data, allow_unicode=True) + "---" + body
            )
        return root

    def test_transition_failure_is_atomic(self):
        root = self.fixture()

        def step(action, *args):
            return command(
                Catalog(root), parser().parse_args(["task", action, KEY, *args])
            )[1]

        path = root / self.catalog.paths[KEY]
        step("ready")
        step("block", "--reason", "资源不足")
        before = path.read_bytes()
        with self.assertRaises(ValueError):
            step("start")
        self.assertEqual(path.read_bytes(), before)
        step("unblock")
        step("start")
        step("review")
        with self.assertRaises(ValueError):
            step("complete")
        self.assertEqual(step("rework")["to"], "IN_PROGRESS")

    def test_index_history_and_completion(self):
        root = self.fixture()
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        with contextlib.chdir(root), patch.dict(os.environ, env, clear=True):

            def git(*args):
                return commits.git(
                    "-c",
                    "user.name=Test",
                    "-c",
                    "user.email=test@example.org",
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.hooksPath=/dev/null",
                    *args,
                )

            git("init", "-q")
            git("commit", "--allow-empty", "-qm", "base")
            base = git("rev-parse", "HEAD")
            for action in ("start", "review"):
                command(Catalog(root), parser().parse_args(["task", action, KEY]))
            Path("tool.py").write_text("pass\n")
            git("add", ".")
            path = root / self.catalog.paths[KEY]
            original = path.read_bytes()
            path.write_text("broken")
            Path("msg").write_text(MSG)
            commits.run(parser().parse_args(["commit-check", "--message-file", "msg"]))
            git("commit", "-qm", MSG)
            sha = git("rev-parse", "HEAD")
            with patch.object(commits, "BASE", base):
                self.assertEqual(
                    commits.run(
                        parser().parse_args(
                            ["commit-check", "--range", base + "..HEAD"]
                        )
                    )["checked"],
                    1,
                )
            git("add", str(path))
            with self.assertRaises(ValueError):
                commits.run(parser().parse_args(["commit-check", "--staged"]))
            path.write_bytes(original)
            report = Path("specs/reports/test.md")
            report.parent.mkdir(exist_ok=True)
            args = parser().parse_args(
                [
                    "task",
                    "complete",
                    KEY,
                    "--report",
                    str(report),
                    "--commit",
                    sha,
                    "--expected",
                    "成功",
                    "--actual",
                    "成功",
                ]
            )
            report.write_text(KEY)
            with self.assertRaises(ValueError):
                command(Catalog(root), args)
            report.write_text(KEY + " " + sha)
            self.assertEqual(command(Catalog(root), args)[1]["to"], "DONE")

            completed = Catalog(root)
            with self.assertRaises(ValueError):
                commits.check_completion(completed, completed.objects[KEY], base)
            commits.check_completion(completed, completed.objects[KEY], [base, sha])

    def test_pure_merge_index_and_history(self):
        root = self.fixture()
        env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        env.update(GIT_AUTHOR_NAME="Test", GIT_COMMITTER_NAME="Test",
                   GIT_AUTHOR_EMAIL="test@example.org", GIT_COMMITTER_EMAIL="test@example.org")
        with contextlib.chdir(root), patch.dict(os.environ, env, clear=True):
            git = commits.git
            git("init", "-q")
            git("commit", "--allow-empty", "-qm", "base")
            base = commits.resolve("HEAD")
            Path("tool.py").write_text("pass")
            git("add", ".")
            git("commit", "-qm", MSG)
            tip = commits.resolve("HEAD")
            msg = "merge(dev): [TR-DEV-002] 汇总开发成果\n\nRefs: TR-DEV-002"
            git("switch", "-q", "--detach", base)
            git("merge", "--no-ff", "--no-commit", tip)
            Path("msg").write_text(msg)
            args = parser().parse_args(["commit-check", "--message-file", "msg"])
            commits.run(args)
            self.assertFalse(commits.pure_merge(tip, base, []))
            self.assertFalse(commits.pure_merge(tip, base, [tip, base]))
            other = git("commit-tree", "HEAD^{tree}", "-p", base, "-m", "other")
            self.assertFalse(commits.pure_merge(tip, other, [tip]))
            for bad in (msg.splitlines()[0], msg.replace("002", "999")):
                Path("msg").write_text(bad)
                with self.assertRaises(ValueError):
                    commits.run(args)
            Path("msg").write_text(msg)
            Path("tool.py").write_text("extra")
            git("add", "tool.py")
            with self.assertRaises(ValueError):
                commits.run(args)
            git("restore", "--source", tip, "--staged", "--worktree", "tool.py")
            git("commit", "-qm", msg)
            with patch.object(commits, "BASE", base):
                args = parser().parse_args(["commit-check", "--range", base + "..HEAD"])
                self.assertEqual(commits.run(args)["checked"], 2)

    def test_install_preserves_existing_hooks(self):
        with tempfile.TemporaryDirectory() as tmp:
            env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
            with contextlib.chdir(tmp), patch.dict(os.environ, env, clear=True):
                commits.git("init", "-q")
                commits.git("config", "--local", "core.hooksPath", "custom-hooks")
                result = subprocess.run(
                    [BASE / "install-hooks.sh"], capture_output=True, check=False
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(
                    commits.git("config", "--local", "--get", "core.hooksPath"),
                    "custom-hooks",
                )
