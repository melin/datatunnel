import json
import re
import unittest

from manual import BLOB, DOCS, SITE, checkout, documents, revision
from check import sections, links, safe, unique, validate
from extract import fields, sources
from generate import ROOT, refresh_links, source_base, replace, services, snapshot, snippet


class Documentation(unittest.TestCase):
    def test_sections(self):
        for name in services():
            text = (DOCS / f"connectors/{name}.md").read_text()
            sections(name, text)
            with self.assertRaises(ValueError):
                sections(name, text.replace("## 验证", "## 示例"))

    def test_links(self):
        path = ROOT / "README.md"
        self.assertEqual(links(path, "[a](#datatunnel)"), 1)
        for link in ("[x](missing.md)", "[a](#absent)", "![x](missing.png)", "[x](../)"):
            with self.assertRaises(ValueError):
                links(path, link)

    def test_website(self):
        checkout()
        for bad in ("main", "a"*39, "0"*40+"\nextra", "../docs"):
            with self.assertRaises(ValueError):
                revision(bad)
        for bad in ("missing.html", "../versions.html", "connectors/mysql.md",
                    "connectors/mysql.html#missing"):
            with self.assertRaises(ValueError):
                links(ROOT / "README.md", f"[x]({SITE}{bad})")
        with self.assertRaises(ValueError):
            links(DOCS / "index.md", "[x](../README.md)")

    def test_source_links(self):
        old = BLOB + "a"*40 + "/README.md"
        link = f"[project]({old})"
        with self.assertRaises(ValueError):
            links(DOCS / "index.md", link)
        self.assertEqual(refresh_links(link), f"[project]({source_base()}README.md)")
        self.assertEqual(refresh_links(old), old)
        with self.assertRaises(ValueError):
            links(DOCS / "index.md", f"[project]({source_base()}absent.java)")

    def test_secrets(self):
        safe("password='${DT_PASSWORD}'")
        for text in ('{"password":"literal"}', "secretKey='literal'", "jdbc:x://u:p@host"):
            with self.assertRaises(ValueError):
                safe(text)

    def test_repeated_key(self):
        with self.assertRaises(ValueError):
            json.loads('{"key":1,"key":2}', object_pairs_hook=unique)

    def test_inheritance(self):
        index = sources()
        path, = [p for p in index.values() if p.stem == "JdbcDataTunnelSourceOption"]
        options = fields(index, path)
        self.assertTrue(options["columns"][1])
        self.assertEqual(options["fetchsize"][2], "1000")
        self.assertNotIn("cteSql", options)

    def test_markers(self):
        text = "before<!-- GENERATED:x:BEGIN -->old<!-- GENERATED:x:END -->after"
        new = replace(text, "x", "updated")
        self.assertTrue(new.startswith("before") and new.endswith("after"))
        self.assertEqual(replace(new, "x", "updated"), new)
        with self.assertRaises(ValueError):
            validate(ROOT / "README.md", text, new)
        for invalid in (text + text, "", text.split("old")[0]):
            with self.assertRaises(ValueError):
                replace(invalid, "x", "")

    def test_outside_examples(self):
        with self.assertRaises(ValueError):
            snippet(ROOT / "other.sql")

    def test_governance(self):
        for path in ("AGENTS.md", "specs/governance/definition-of-done.md",
                     ".agents/skills/dt-review/SKILL.md", ".agents/skills/dt-implement/SKILL.md"):
            text = (ROOT / path).read_text()
            self.assertIn("dev/docs/check.py", text)
            self.assertIn("不能仅更新时间", text)

    def test_entry_points(self):
        guide = DOCS
        for name in ("getting-started/build", "getting-started/installation",
                     "getting-started/quick-start", "sql/job-sql", "sql/connector-sql"):
            self.assertIn(name + ".md", (guide / "index.md").read_text())
        build = (guide / "getting-started/build.md").read_text()
        for line in ("3.5", "4.1"):
            self.assertIn(f"./mvnw clean package -Pspark-{line}", build)
        self.assertIn("tar -xzf datatunnel-*.tar.gz", build)
        self.assertIn("cat release.json", build)
        self.assertNotIn("dev/release/", build)
        job = (guide / "sql/job-sql.md").read_text()
        self.assertIn(snippet(ROOT / "examples/sql/orders.sql"), job)
        self.assertRegex(job, r"\bmaxRetries\s*=\s*0\b")
        self.assertIn("CLI 不接受", (guide / "sql/connector-sql.md").read_text())

    def test_readme_connectors(self):
        readme = (ROOT / "README.md").read_text()
        pattern = re.escape("](" + SITE + "connectors/") + r"([a-z0-9_-]+)\.html\)"
        linked = set(re.findall(pattern, readme))
        self.assertEqual(linked - {"jdbc"}, set(services()))
        # Compare service directions independently of driver installation status.
        rows = {}
        for line in readme.splitlines():
            if not line.startswith("| ") or SITE + "connectors/" not in line:
                continue
            for name in re.findall(pattern, line):
                self.assertNotIn(name, rows)
                rows[name] = [v.strip() for v in line.strip("|").split("|")[-2:]]
        labels = {(True, True): "读写", (True, False): "仅读", (False, True): "仅写", (False, False): "—"}
        expected = {name: [labels["READ" in v, "WRITE" in v] for v in versions]
                    for name, versions in snapshot().items()}
        self.assertEqual(rows, expected)

    def test_distribution_entry(self):
        for path in [ROOT / "README.md", ROOT / "assembly/src/main/distribution/README.md",
                     *documents()]:
            if {"development", "planning"}.intersection(path.parts):
                continue
            text = path.read_text()
            self.assertNotRegex(text, r"(?i)\b(?:shasum|sha256sum|check_sha256)\b", path)
            self.assertNotRegex(text, r"(?i)\bpython(?:[0-9.]+)?\b|install\.py|bash dev/|unset SPARK_HOME", path)
        readme = (ROOT / "README.md").read_text()
        for command in ["doctor", "sql -f examples/sql/quick-start.sql"]:
            self.assertIn("bin/datatunnel " + command, readme)
