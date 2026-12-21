import base64
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

import draft
from manual import ROOT, WEBSITE, git


class ManualSync(unittest.TestCase):
    def test_incremental(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "product"
            site = Path(tmp) / "website"
            root.mkdir()
            for name in git(ROOT, "ls-files", "api", "connectors", "examples",
                            "dev/release/plugins.md", "README.md").splitlines():
                (root / name).parent.mkdir(exist_ok=True, parents=True)
                shutil.copyfile(ROOT / name, root / name)
            shutil.copytree(ROOT / "dev/docs", root / "dev/docs")
            git(root, "init", "-q")
            git(WEBSITE, "clone", "-q", "--no-hardlinks", str(WEBSITE), str(site))
            git(site, "checkout", "-q", "--detach", git(WEBSITE, "rev-parse", "HEAD"))

            def commit(repo):
                git(repo, "add", ".")
                git(repo, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                    "commit", "-qm", "test(docs): [TR-DOC-011] 同步样例", "-m", "Refs: TR-DOC-011")

            def run():
                subprocess.run([sys.executable, "-B", "dev/docs/sync.py"], cwd=root, check=True,
                               env=dict(os.environ, DT_WEBSITE=str(site)), stdout=subprocess.PIPE)

            with (root / "examples/sql/mysql/source.sql").open("a") as stream:
                stream.write("\n-- incremental test\n")
            commit(root)
            run()
            changed = set(git(site, "diff", "--name-only").splitlines())
            self.assertEqual(changed, {"docs/connectors/mysql.md", "docs/sql/source.md", "versions.json"})
            page = site / "docs/connectors/mysql.md"
            self.assertIn("-- incremental test", page.read_text())
            self.assertIn(git(root, "rev-parse", "HEAD"), page.read_text())
            self.assertIn("-- incremental test", (site / "docs/sql/source.md").read_text())
            commit(site)
            run()
            self.assertEqual(git(site, "status", "--porcelain"), "")

    @patch("draft.api")
    def test_draft(self, api):
        sha = "b" * 40
        data = {"product": sha, "base": "base", "files": {}}
        self.assertEqual(draft.draft(data, sha), "no changes")
        api.assert_not_called()
        original = (WEBSITE / "versions.json").read_bytes()
        manifest = json.loads(original)
        main, = [v for v in manifest["versions"] if v["id"] == "main"]
        main.update(revision=sha, pageRevisions={})
        data["files"] = {"versions.json": json.dumps(manifest), "docs/index.md": "# test"}
        api.side_effect = [[], {"object": {"sha": "base"}},
                           {"content": base64.b64encode(original)}, {"tree": {"sha": "old"}},
                           {"sha": "new"}, [], {"sha": "commit"}, {}, {"html_url": "url"},
                           [{"html_url": "url"}]]
        self.assertEqual(draft.draft(data, sha), "url")
        self.assertTrue(api.call_args.args[1]["draft"])
        self.assertEqual(draft.draft(data, sha), "url")
        self.assertEqual(api.call_count, 10)
        for bad in ("history/3.5/index.md", "docs/../x.md", ".github/workflows/x.yml"):
            with self.assertRaises(ValueError):
                draft.validate({**data["files"], bad: ""}, json.loads(original), sha)
        manifest["defaultVersion"] = "changed"
        data["files"]["versions.json"] = json.dumps(manifest)
        with self.assertRaises(ValueError):
            draft.validate(data["files"], json.loads(original), sha)

    def test_permission_boundary(self):
        workflow = (ROOT / ".github/workflows/manual-sync.yml").read_text()
        prepare, writer = workflow.split("\n  draft:\n")
        self.assertNotIn("pull_request_target", workflow)
        self.assertNotIn("secrets.", prepare)
        self.assertIn('.head.repo.full_name=="melin/datatunnel"', prepare)
        self.assertIn("github.ref == 'refs/heads/master'", prepare)
        self.assertIn("ref: ${{ github.sha }}", writer)
        self.assertIn("environment: manual-sync", writer)
        self.assertNotIn("ref: ${{ needs.prepare", writer)
