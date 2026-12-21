"""Internal tests for the JDK-only connector packager."""
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from zipfile import ZipFile

SOURCE = Path(__file__).resolve().parents[2] / "connectors/PluginArchive.java"
SPI = "META-INF/services/com.superior.datatunnel.api.DataTunnel"


class PluginArchiveTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.root = Path(cls.tmp.name)
        subprocess.run(["javac", "-d", str(cls.root), str(SOURCE)], check=True)
        (cls.root / "LICENSE").write_text("fixture")

    def package(self, module="hive", version="1.2.3"):
        return subprocess.run([
            "java", "-cp", str(self.root), "PluginArchive", "jar",
            "datatunnel-connector-" + module, "module.jar", version,
            "5.0.0-SNAPSHOT", "3.5", "2.12", "LICENSE", "kafka-clients-3.4.1.jar", "3.4.1"
        ], cwd=self.root, capture_output=True, text=True)

    def provider(self, entries):
        with ZipFile(self.root / "module.jar", "w") as jar:
            jar.writestr(SPI + "Source", entries)
            jar.writestr("demo/Reader.class", b"fixture")
            jar.writestr(SPI + "Sink", "hive=demo.Writer")
            jar.writestr("demo/Writer.class", b"fixture")

    def test_snapshot(self):
        self.provider("hive=demo.Reader\nspark=demo.Reader")
        result = self.package()
        self.assertEqual(0, result.returncode, result.stderr)
        path = self.root / "datatunnel-connector-hive-1.2.3-spark-3.5_2.12.zip"
        with ZipFile(path) as archive:
            self.assertCountEqual(archive.namelist(), ["LICENSE", "connector.json", "connector.jar", "SHA256SUMS"])
            data = json.loads(archive.read("connector.json"))
            self.assertEqual(data["services"], {"source.hive": "demo.Reader", "source.spark": "demo.Reader",
                                                "sink.hive": "demo.Writer"})
            self.assertEqual(data["version"], "1.2.3")
            self.assertEqual(data["core"], "5.0.0-SNAPSHOT")
            self.assertEqual(archive.read("SHA256SUMS").decode(), "".join(
                hashlib.sha256(archive.read(k)).hexdigest() + "  " + k + "\n"
                for k in archive.namelist() if k != "SHA256SUMS"))
        previous = path.read_bytes()
        for entries in ("hive=demo.Reader\nHIVE=demo.Reader", "hive=demo.Absent", "bad"):
            self.provider(entries)
            self.assertNotEqual(0, self.package().returncode)
            self.assertEqual(previous, path.read_bytes())

    def test_invalid_version_and_missing_notices(self):
        self.provider("kafka=demo.Reader")
        self.assertNotEqual(0, self.package(version="../out").returncode)
        with ZipFile(self.root / "kafka-clients-3.4.1.jar", "w") as client:
            client.writestr("LICENSE", "fixture")
        self.assertIn("notice missing", self.package("kafka").stderr)
