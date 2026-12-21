import json
import unittest

from check import links, safe, unique, validate
from extract import fields, sources
from generate import ROOT, replace, snippet


class Documentation(unittest.TestCase):
    def test_links(self):
        path = ROOT / "README.md"
        self.assertEqual(links(path, "[a](#datatunnel)"), 1)
        for link in ("[x](missing.md)", "[a](#absent)", "![x](missing.png)", "[x](../)"):
            with self.assertRaises(ValueError):
                links(path, link)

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
        guide = ROOT / "docs"
        for name in ("getting-started/build", "getting-started/installation",
                     "getting-started/quick-start", "sql/job-sql", "sql/connector-sql"):
            self.assertIn(name + ".md", (guide / "README.md").read_text())
        build = (guide / "getting-started/build.md").read_text()
        for line in ("3.5", "4.1"):
            self.assertIn(f"./mvnw clean package -Pspark-{line}", build)
        self.assertIn("SHA256SUMS", build)
        self.assertNotIn("dev/release/", build)
        self.assertIn("maxRetries=0", (guide / "sql/job-sql.md").read_text())
        self.assertIn("CLI 不接受", (guide / "sql/connector-sql.md").read_text())

    def test_distribution_entry(self):
        for path in [ROOT / "README.md", *(ROOT / "docs").rglob("*.md")]:
            if {"development", "planning"}.intersection(path.relative_to(ROOT).parts):
                continue
            text = path.read_text()
            self.assertNotRegex(text, r"(?i)\bpython(?:[0-9.]+)?\b|install\.py|bash dev/|unset SPARK_HOME", path)
        readme = (ROOT / "README.md").read_text()
        for command in ["doctor", "sql -f examples/sql/quick-start.sql"]:
            self.assertIn("bin/datatunnel " + command, readme)
