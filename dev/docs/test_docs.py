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
