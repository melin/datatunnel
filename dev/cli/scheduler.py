"""Fail closed when consuming CLI output. Never resubmit on protocol failure."""
import json
import subprocess
import sys


def unique(items):
    obj = dict(items)
    if len(obj) != len(items):
        raise ValueError("duplicate keys")
    return obj


def classify(command, code, output):
    try:
        obj = json.loads(output, object_pairs_hook=unique)
    except (ValueError, UnicodeError):
        return "PROTOCOL_ERROR"
    if not isinstance(obj, dict) or obj.get("command", command) != command:
        return "PROTOCOL_ERROR"
    state = {0: "SUCCEEDED", 2: "INVALID", 3: "FAILED", 4: "PARTIAL", 5: "CANCELLED"}.get(code)
    if state is None or state != obj.get("state"):
        return "PROTOCOL_ERROR"
    if code:
        return state
    if obj.get("command") != command:
        return "PROTOCOL_ERROR"
    if command == "run":
        report = obj.get("report")
        if not isinstance(report, dict) or report.get("state") != state:
            return "PROTOCOL_ERROR"
        if not all(isinstance(report.get(k), str) and report[k].strip() for k in ("runId", "jobId", "unitId")):
            return "PROTOCOL_ERROR"
        if type(report.get("attempt")) is not int or report["attempt"] < 1:
            return "PROTOCOL_ERROR"
        counts = [report.get(k) for k in ("readRows", "committedRows")]
        if any(n is not None and (type(n) is not int or n < 0) for n in counts):
            return "PROTOCOL_ERROR"
        if None not in counts and counts[0] != counts[1]:
            return "PARTIAL"
    elif command not in ("validate", "explain") or not isinstance(obj.get("inspection"), dict):
        return "PROTOCOL_ERROR"
    return state


if __name__ == "__main__":
    child = subprocess.run(sys.argv[1:], capture_output=True)
    result = classify(sys.argv[2], child.returncode, child.stdout)
    print(result)
    sys.exit(0 if result == "SUCCEEDED" else 1)
