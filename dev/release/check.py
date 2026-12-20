"""Test trusted local build outputs, with an empty home and no Maven cache."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import xml.etree.ElementTree as ET
import zipfile


def check(build, other, work):
    dist = build / "dist"
    for line in (dist / "SHA256SUMS").read_text().splitlines():
        sha, name = line.split("  ")
        assert hashlib.sha256((dist / name).read_bytes()).hexdigest() == sha
    manifest = json.loads((dist / "release.json").read_text())
    assert manifest["commit"] == json.loads((other / "dist/release.json").read_text())["commit"]
    jar, = dist.rglob("*.jar")
    with zipfile.ZipFile(jar) as sdk:
        assert sdk.read("META-INF/LICENSE") == (dist / "LICENSE").read_bytes()
        assert "com/superior/datatunnel/sdk/JobJson.class" in sdk.namelist()
    pom = ET.parse(jar.with_suffix(".pom"))
    assert ":".join(pom.findtext("{*}" + k) for k in ("groupId", "artifactId", "version")) == manifest["sdk"]
    archive, = dist.glob("*.tar.gz")
    plugin, = dist.glob("*.zip")
    wrong, = (other / "dist").glob("*.zip")
    with tarfile.open(archive) as source:
        source.extractall(work, filter="data")
    root, = work.glob("datatunnel-*")
    assert (root / "LICENSE").read_bytes() == (dist / "LICENSE").read_bytes()
    assert (root / "release.json").read_bytes() == (dist / "release.json").read_bytes()
    env = {k: os.environ[k] for k in ("PATH", "JAVA_HOME")}
    env.update(HOME=str(work), SPARK_LOCAL_IP="127.0.0.1", PYTHONDONTWRITEBYTECODE="1")
    def invoke(*args, error=None):
        result = subprocess.run(args, cwd=root, env=env, capture_output=True, text=True)
        if error is not None:
            assert result.returncode and error in result.stderr, result
        else:
            assert result.returncode == 0, result
        return result.stdout

    invoke(sys.executable, "install.py", wrong, build / "bundle", error="wrong connector set")
    invoke(sys.executable, "install.py", plugin, work, error="external dependency missing")
    invoke(sys.executable, "install.py", plugin, build / "bundle")
    invoke(sys.executable, "install.py", "--verify")
    entries = json.loads(invoke("bin/datatunnel", "plugins", "list"))["plugins"]
    assert any(p["name"] == "log" for p in entries)
    foreign, = (other / "bundle/lib").glob("datatunnel-core-*.jar")
    extra = root / "lib" / foreign.name
    shutil.copyfile(foreign, extra)
    invoke(sys.executable, "install.py", "--verify", error="unexpected binary")
    extra.unlink()
    print("verified", manifest["commit"], manifest["spark"], manifest["sdk"], len(entries))
    return root, invoke


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), Path(tmp))
