"""Assemble four independent local outputs for review, without writing official EV."""

import argparse
import json
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools/requirements"))
import integration as it


def review(ctx, cells):
    if ctx["event"] not in ("local", "isolation", "fault"):
        raise ValueError("expected local context")
    index = []
    expected = it.plan(ctx)
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        for cell in cells:
            for item in it.decode((cell / "index.json").read_bytes()):
                index.append(item)
                key = item["caseId"]
                if key not in expected:
                    continue
                target = folder / (key + ".json")
                source = cell / target.name
                if not target.exists() and source.is_file() and not source.is_symlink():
                    shutil.copyfile(source, target)
        result = it.collect(ctx, folder, index)
        # Archive only allowlisted synthetic measurements. Keep raw files on the runner.
        summary = []
        for item in result["review"]:
            key = item["case"]["caseId"]
            record = it.decode((folder / (key + ".json")).read_bytes())
            summary.append(
                {
                    "caseId": key,
                    "sha256": item["sha256"],
                    **(
                        {"rows": record["rows"]}
                        if ctx["event"] == "local"
                        else {"details": record["details"]}
                    ),
                    "started": record["started"],
                    "ended": record["ended"],
                    "cleanup": record["cleanup"],
                    "checks": record["checks"],
                }
            )
        return {
            "context": ctx,
            "status": result["status"],
            "failures": result["failures"],
            "measurements": summary,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("context", type=Path)
    parser.add_argument("cells", nargs="+", type=Path)
    args = parser.parse_args()
    outcome = review(it.decode(args.context.read_bytes()), args.cells)
    print(json.dumps(outcome, indent=2, sort_keys=True))
    sys.exit(int(bool(outcome["failures"])))
