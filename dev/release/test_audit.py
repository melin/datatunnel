"""Missing or mismatched runtime evidence must block review."""
import copy
import json
from pathlib import Path
import sys
import yaml

from audit import LOCK, issues

root = Path(sys.argv[1])
lock = json.loads(LOCK.read_text())
scope = yaml.safe_load(Path("specs/releases/5.0.0/scope.yaml").read_text())
assert not issues(root, lock, scope)
for env in ("spark-3.5-jdk11", "spark-3.5-jdk17", "spark-4.1-jdk17", "spark-4.1-jdk21"):
    for field in ("missing", "digest", "gitCommit"):
        changed = copy.deepcopy(scope)
        if field == "missing":
            del changed["artifacts"][env]
        else:
            changed["artifacts"][env][field] = "different"
        errors = issues(root, lock, changed)
        assert len(errors) == 1 and errors[0].startswith(env), errors
for line in lock["artifacts"]:
    stale = copy.deepcopy(lock)
    stale["artifacts"][line]["buildLog"] = "0" * 64
    assert issues(root, stale, scope)
print("verified 1 matching set and 14 rejection cases")
