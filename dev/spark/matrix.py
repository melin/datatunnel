"""Require one successful replay for each runtime, sharing a frozen bundle per line."""
import hashlib
import json
import sys
from pathlib import Path

EXPECTED = {"3.5": ("3.5.8", "2.12.18", ("11", "17")),
            "4.1": ("4.1.2", "2.13.17", ("17", "21"))}


def record(folder, line, manifest, smoke):
    [(_, spark, java, hadoop, scala)] = [
        row.split() for row in smoke.read_text().splitlines() if row.startswith("SMOKE ")
    ]
    folder.mkdir(parents=True, exist_ok=True)
    result = dict(line=line, spark=spark, java=java, hadoop=hadoop, scala=scala,
                  manifest=hashlib.sha256(manifest.read_bytes()).hexdigest())
    (folder / f"{line}-jdk{java}.json").write_text(json.dumps(result, indent=2) + "\n")


def check(folder):
    for line, (spark, scala, jdks) in EXPECTED.items():
        bundles = set()
        for java in jdks:
            path = folder / f"{line}-jdk{java}.json"
            if not path.exists():
                raise SystemExit(f"Missing combination: {path}")
            result = json.loads(path.read_text())
            if (result["line"], result["spark"], result["scala"], result["java"]) != (
                    line, spark, scala, java) or len(result["manifest"]) != 64:
                raise SystemExit(f"Unexpected runtime: {result}")
            bundles.add(result["manifest"])
        if len(bundles) != 1:
            raise SystemExit(f"Different bundles: {line}")
        print(line, spark, scala, jdks, bundles.pop())


if __name__ == "__main__":
    output = Path(sys.argv[1])
    if len(sys.argv) == 2:
        check(output)
    else:
        record(output, sys.argv[2], Path(sys.argv[3]), Path(sys.argv[4]))
