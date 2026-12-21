"""Replay version and doctor against equivalent old and new layouts."""
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

legacy, current = [Path(p).resolve() for p in sys.argv[1:]]
identity = json.loads((current / "release.json").read_text())
files = json.loads((legacy / "manifest.json").read_text())
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    for name in files:
        dest = root / name
        dest.parent.mkdir(exist_ok=True)
        shutil.copy2(legacy / name, dest)
    (root / "release.json").write_text(json.dumps({
        **identity, "files": files, "external": {},
        "plugins": sorted(k for k in files if k.startswith("lib/datatunnel-connector-"))
    }))
    for command in ("version", "doctor"):
        responses = []
        for home in (root, current):
            result = subprocess.run([home / "bin/datatunnel", command], text=True,
                                    capture_output=True, check=True)
            assert "submitting" not in result.stderr
            value = json.loads(result.stdout)
            if command == "doctor":
                checks = value.pop("checks")
                assert all(checks[k]["status"] == "PASS" for k in
                           ("java", "spark", "scala", "core", "dependencies", "permissions", "manifest"))
            responses.append(value)
        assert responses[0] == responses[1], responses
        print(command, "matched")
