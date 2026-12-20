"""Install the matching connector ZIP and operator-supplied offline dependencies."""
import hashlib
import json
from pathlib import Path
import shutil
import sys
import zipfile


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify(root, manifest, pending=()):
    expected = {**manifest["files"], **manifest["external"]}
    for name, sha in expected.items():
        path = root / name
        if not path.resolve().is_relative_to(root.resolve()):
            raise ValueError("unexpected path")
        if name not in pending and (not path.is_file() or digest(path) != sha):
            raise ValueError("missing or changed " + name)
    for path in root.rglob("*.jar"):
        if str(path.relative_to(root)) not in expected:
            raise ValueError("unexpected binary " + path.name)


def install(root, plugins, dependencies):
    manifest = json.loads((root / "release.json").read_text())
    pending = set(manifest["external"]) | set(manifest["plugins"])
    verify(root, manifest, pending)
    with zipfile.ZipFile(plugins) as archive:
        names = set(manifest["plugins"]) | {"release.json", "LICENSE"}
        if sorted(names) != sorted(archive.namelist()) or archive.read("release.json") != (root / "release.json").read_bytes():
            raise ValueError("wrong connector set")
        for name in manifest["plugins"] + ["LICENSE"]:
            if hashlib.sha256(archive.read(name)).hexdigest() != manifest["files"][name]:
                raise ValueError("wrong connector content " + name)
        for name, sha in manifest["external"].items():
            source = dependencies / name
            if not source.is_file() or digest(source) != sha:
                raise ValueError("external dependency missing or changed " + name)
        for name in pending:
            if (root / name).exists():
                raise ValueError("expected clean installation " + name)
        for name in manifest["plugins"]:
            (root / name).write_bytes(archive.read(name))
        for name in manifest["external"]:
            dest = root / name
            dest.parent.mkdir(exist_ok=True)
            shutil.copyfile(dependencies / name, dest)
    verify(root, manifest)
    (root / "bin/datatunnel").chmod(0o755)


if __name__ == "__main__":
    base = Path(__file__).resolve().parent
    if len(sys.argv) == 2 and sys.argv[1] == "--verify":
        verify(base, json.loads((base / "release.json").read_text()))
    elif len(sys.argv) == 3:
        install(base, Path(sys.argv[1]), Path(sys.argv[2]))
    else:
        sys.exit("install.py CONNECTOR_ZIP OFFLINE_DEPS | --verify")
