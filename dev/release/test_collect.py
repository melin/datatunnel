"""Exercise the same aggregation logic on copies of two local builds."""
from pathlib import Path
import shutil
import sys
import tempfile

from collect import collect


def reject(path, revision):
    try:
        collect(path, revision)
    except (OSError, ValueError):
        return
    raise AssertionError("accepted incomplete or mismatched builds")


if __name__ == "__main__":
    revision = sys.argv[3]
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        for line, arg in zip(("3.5", "4.1"), sys.argv[1:3]):
            source = Path(arg)
            reject(folder, revision)
            shutil.copytree(source / "dist", folder / line / "dist")
            shutil.copyfile(source / "build.log", folder / line / "build.log")
        print(collect(folder, revision))
        reject(folder, "0" * 40)
        for path in (folder / "3.5/build.log", folder / "4.1/dist/LICENSE",
                     next((folder / "4.1/dist").glob("*.zip")), folder / "3.5/dist/SHA256SUMS"):
            original = path.read_bytes()
            path.write_bytes(b"broken")
            reject(folder, revision)
            path.write_bytes(original)
