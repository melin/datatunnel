"""Cross-check isolated case receipts against independently downloaded build artifacts."""
import hashlib
import json
from pathlib import Path
import re
import sys
import tarfile

LINES = {"3.5": ("2.12", ("11", "17")), "4.1": ("2.13", ("17", "21"))}
CASES = ("checksum", "first-run", "smoke", "isolation", "sql-check", "yarn-control", "no-python")


def exact(folder, expected):
    diff = set(expected) ^ {entry.name for entry in folder.iterdir()}
    if diff:
        raise ValueError(f"{folder}: unexpected or missing {sorted(diff)}")


def check_cases(path, revision, line, jdk, digest):
    records = path.read_text().splitlines()
    for case in CASES:
        expected = " ".join((revision, line, jdk, digest, case, "success"))
        if records.count(expected) != 1:
            raise ValueError(f"{path}: missing, duplicate or mismatched {case}")
    if len(records) != len(CASES):
        raise ValueError(f"{path}: unexpected case")


def verify(root, revision):
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("invalid commit")
    exact(root / "proofs", (f"distribution-proof-{line}-{jdk}"
                            for line, (_, jdks) in LINES.items() for jdk in jdks))
    exact(root / "builds", ("standard-" + line for line in LINES))
    for line, (scala, jdks) in LINES.items():
        folder = root / "builds" / ("standard-" + line)
        archives = list(folder.glob("*.tar.gz"))
        if len(archives) != 1 or not archives[0].name.endswith(f"-spark-{line}_{scala}.tar.gz"):
            raise ValueError(f"{line}: expected one matching archive")
        archive = archives[0]
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        with tarfile.open(archive) as tar:
            meta = json.load(tar.extractfile(archive.name.removesuffix(".tar.gz") + "/release.json"))
        if ((folder / "revision").read_text().strip() != revision or meta["commit"] != revision
                or meta["line"] != line or not meta["scala"].startswith(scala + ".")
                or not meta["spark"].startswith(line + ".")):
            raise ValueError(f"{line}: stale or incompatible build")
        for jdk in jdks:
            proof = root / "proofs" / f"distribution-proof-{line}-{jdk}"
            exact(proof, ["cases"])
            check_cases(proof / "cases", revision, line, jdk, digest)


if __name__ == "__main__":
    verify(Path(sys.argv[1]), sys.argv[2])
