"""Check the locked local evaluation artifacts before the independent FRS release gate."""
import json
from pathlib import Path
import subprocess
import sys

from collect import collect

LOCK = Path("specs/reports/5.0.0/M6/rc1-local.json")


def issues(builds, lock, scope):
    errors = []
    try:
        if collect(builds, lock["commit"]) != lock:
            errors.append("构件或构建日志与锁定摘要不符")
    except (OSError, ValueError, KeyError, TypeError) as error:
        errors.append("构件清单校验失败 " + str(error))
    for line, jdks in (("3.5", (11, 17)), ("4.1", (17, 21))):
        for java in jdks:
            env = f"spark-{line}-jdk{java}"
            expected = {"gitCommit": lock["commit"], "digest": "sha256:" + lock["artifacts"][line]["index"]}
            if scope["artifacts"].get(env) != expected:
                errors.append(env + " 缺失或构件身份不符")
    return errors


if __name__ == "__main__":
    import yaml
    scope = yaml.safe_load(Path("specs/releases/5.0.0/scope.yaml").read_text())
    problems = issues(Path(sys.argv[1]), json.loads(LOCK.read_text()), scope)
    result = subprocess.run(["tools/requirements/dt-req", "release-check", "5.0.0", "--format", "json"],
                            capture_output=True, text=True)
    if result.returncode not in (0, 3):
        sys.exit(result.stderr or "release-check failed")
    report = json.loads(result.stdout)
    problems += report["blockers"]
    blocked = result.returncode != 0 or problems or report["status"] != "READY"
    print(json.dumps(dict(status="BLOCKED" if blocked else "READY_FOR_REVIEW",
                          blockers=problems), ensure_ascii=False, indent=2))
    sys.exit(3 if blocked else 0)
