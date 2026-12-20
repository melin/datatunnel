"""Check offline identity and fail-closed diagnostics without submitting a Spark job."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from check import check


def exercise(build, other, work):
    root, invoke = check(build, other, work)
    manifest = root / "release.json"
    identity = json.loads(manifest.read_text())
    for command in ("version", "doctor"):
        result = json.loads(invoke("bin/datatunnel", command))
        assert result["state"] == "SUCCEEDED"
        assert all(result[k] == identity[k] for k in ("version", "commit", "spark", "scala"))
        if command == "doctor":
            assert all(c["status"] == "PASS" for c in result["checks"].values())

    def reject(command, key):
        child = subprocess.run(["bin/datatunnel", command], cwd=root, capture_output=True, text=True)
        result = json.loads(child.stdout)
        assert child.returncode and result["state"] == "FAILED" and "commit" not in result
        failure = result["checks"][key]
        assert failure["status"] == "FAIL" and failure["fix"] and failure["expected"]
        assert "submitting" not in child.stderr

    manifest.unlink()
    reject("version", "manifest")
    shutil.copy(other / "dist/release.json", manifest)
    reject("version", "core")
    shutil.copy(build / "dist/release.json", manifest)
    foreign, = (other / "bundle/spark").glob("scala-library-*.jar")
    shutil.copy(foreign, root / "spark")
    reject("doctor", "dependencies")
    (root / "spark" / foreign.name).unlink()
    next((root / "lib").glob("mysql-connector-j-*.jar")).unlink()
    reject("doctor", "dependencies")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        exercise(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), Path(tmp))
