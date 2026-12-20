"""Accept exactly two matching builds. Produce a local lock, never a release."""
import hashlib
import json
from pathlib import Path
import re
import sys
import zipfile

LICENSE = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"


def sha(file):
    with file.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def collect(builds, revision):
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("expected a full commit")
    sdk = None
    result = {"commit": revision, "artifacts": {}}
    for line, binary in (("3.5", "2.12"), ("4.1", "2.13")):
        root = builds / line
        folder = root / "dist"
        manifest = json.loads((folder / "release.json").read_text())
        if manifest["commit"] != revision or not manifest["spark"].startswith(line + ".") or not manifest["scala"].startswith(binary + "."):
            raise ValueError("mixed build")
        if "BUILD SUCCESS" not in (root / "build.log").read_text():
            raise ValueError("incomplete build")
        version = manifest["version"]
        if not re.fullmatch(r"[0-9a-zA-Z.-]+", version):
            raise ValueError("invalid version")
        stem = f"datatunnel-{version}-spark{line}-scala{binary}"
        coord = f"maven/com/superior/datatunnel/datatunnel-sdk/{version}/datatunnel-sdk-{version}"
        expected = {"LICENSE", "release.json", stem + ".tar.gz", stem + "-connectors.zip", coord + ".jar", coord + ".pom"}
        files = {str(p.relative_to(folder)): sha(p) for p in folder.rglob("*") if p.is_file() and p != folder / "SHA256SUMS"}
        checks = (folder / "SHA256SUMS").read_text().splitlines()
        if set(files) != expected or sorted(checks) != sorted(f"{files[p]}  {p}" for p in expected):
            raise ValueError("artifact checksum or inventory")
        if files["LICENSE"] != LICENSE or manifest["files"]["LICENSE"] != LICENSE:
            raise ValueError("project license")
        with zipfile.ZipFile(folder / (coord + ".jar")) as jar:
            classes = {p: hashlib.sha256(jar.read(p)).hexdigest() for p in jar.namelist() if p.endswith(".class")}
        identity = (manifest["sdk"], files[coord + ".pom"], classes)
        if not classes or (sdk is not None and identity != sdk):
            raise ValueError("SDK mismatch")
        sdk = identity
        result["artifacts"][line] = {"index": sha(folder / "SHA256SUMS"), "buildLog": sha(root / "build.log")}
    return result


if __name__ == "__main__":
    print(json.dumps(collect(Path(sys.argv[1]), sys.argv[2]), indent=2, sort_keys=True))
