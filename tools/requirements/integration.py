"""Shadow integration plan and independent report validation. Never writes formal EV."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import gate

# connector, dialect, protocol, driver, entries, directions, test
SCENARIOS = (
    (
        "jdbc",
        "h2",
        "jdbc:file",
        "h2-2.3.232",
        ("sql", "cli", "sdk"),
        ("read", "write"),
        11,
    ),
    ("log", "local", "file-log", "builtin", ("cli",), ("write",), 11),
    (
        "jdbc",
        "mysql",
        "jdbc:mysql",
        "mysql-connector-j-8.4.0",
        ("sql",),
        ("read", "write"),
        10,
    ),
    (
        "jdbc",
        "postgresql",
        "jdbc:postgresql",
        "postgresql-42.7.7",
        ("sql",),
        ("read", "write"),
        10,
    ),
    ("s3", "minio", "s3a", "hadoop-aws", ("sql",), ("read", "write"), 10),
)
RUNTIMES = {
    "3.5": ("3.5.8", "2.12.18", (11, 17)),
    "4.1": ("4.1.2", "2.13.17", (17, 21)),
}
SEED = 20261222


def checked(value, pattern):
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise ValueError("invalid run identity or digest")
    return value


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON field")
        result[key] = value
    return result


def decode(data):
    return json.loads(data, object_pairs_hook=unique)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def select(event, paths):
    """The caller provides trusted build metadata and the entire no-renames diff."""
    if not isinstance(paths, list) or any(".." in p.split("/") for p in paths):
        raise ValueError("invalid diff")
    if gate.plan(event, [p.encode() for p in paths]) == "docs":
        return []
    selected = set()
    if event == "pull_request":
        for path in paths:
            if path.startswith("docs/planning/") and path.endswith(".md"):
                continue
            match = re.match(r"connectors/(jdbc|s3|log)/", path)
            if not match:
                selected.clear()
                break
            selected.add(match[1])
    if event not in (
        "local",
        "isolation",
        "fault",
        "pull_request",
        "push",
        "schedule",
        "candidate",
    ):
        raise ValueError("unknown event")
    return [
        scenario
        for scenario in SCENARIOS
        if (not selected or scenario[0] in selected)
        and (event != "local" or scenario[-1] == 11)
        and (event != "isolation" or scenario[-1] == 10)
        and (event != "fault" or scenario[1] == "postgresql")
    ]


def preview():
    event = os.environ["GITHUB_EVENT_NAME"]
    paths = []
    if event == "pull_request":
        base = checked(os.environ["BASE"], "[a-f0-9]{40}")
        diff = subprocess.check_output(
            ["git", "diff", "--no-renames", "--name-only", "-z", base + "...HEAD", "--"]
        )
        paths = [os.fsdecode(p) for p in diff.split(b"\0")[:-1]]
    for connector, dialect, _, _, entries, directions, _ in select(event, paths):
        print("planned only", connector, dialect, entries, directions, tuple(RUNTIMES))


def plan(context):
    event = context["event"]
    scenarios = select(event, context["paths"])
    head = checked(context["head"], "[a-f0-9]{40}")
    run = checked(context["runId"], "[A-Za-z0-9_-]{1,80}")
    attempt = context["attempt"]
    if type(attempt) is not int or attempt < 1:
        raise ValueError("invalid attempt")
    expected = {}
    for connector, dialect, protocol, driver, entries, directions, tc in scenarios:
        image = (
            "local"
            if tc == 11
            else checked(context["images"][dialect], "sha256:[0-9a-f]{64}")
        )
        for line, (spark, scala, jdks) in RUNTIMES.items():
            artifact = checked(context["artifacts"][line], "[a-f0-9]{64}")
            for jdk in jdks:
                for entry in entries:
                    for direction in directions:
                        key = f"{dialect}-{entry}-{direction}-{line}-{jdk}"
                        expected[key] = {
                            "caseId": key,
                            "requirement": "TR-TEST-006",
                            "revision": 1,
                            "criterion": f"AC-TR-TEST-006-{tc - 8:02}",
                            "criterionRevision": 1,
                            "test": f"TC-TEST-{tc:03}",
                            "testRevision": 1,
                            "method": "end-to-end" if tc == 11 else "integration",
                            "connector": connector,
                            "dialect": dialect,
                            "protocol": protocol,
                            "driver": (
                                (
                                    "hadoop-aws-3.3.4"
                                    if line == "3.5"
                                    else "hadoop-aws-3.4.3"
                                )
                                if dialect == "minio"
                                else driver
                            ),
                            "entry": entry,
                            "direction": direction,
                            "imageDigest": image,
                            "timeout": 1800,
                            "seed": SEED,
                            "faultPoint": "none" if tc == 11 else "cancel-peer",
                            "line": line,
                            "spark": spark,
                            "scala": scala,
                            "jdk": jdk,
                            "artifactDigest": artifact,
                            "head": head,
                            "runId": run,
                            "attempt": attempt,
                            "event": event,
                        }
    if event == "fault":
        faults = {}
        for case in expected.values():
            if case["direction"] != "write":
                continue
            for point in ("partition-check", "before-commit", "lost-ack"):
                key = f"postgresql-{point}-{case['line']}-{case['jdk']}"
                faults[key] = {
                    **case,
                    "caseId": key,
                    "entry": "SparkRun.transfer",
                    "method": "fault-injection",
                    "faultPoint": point,
                    "criterion": "AC-TR-TEST-006-04",
                    "test": "TC-TEST-012",
                }
        return faults
    return expected


def validate_report(folder, item, case):
    file = folder / (case["caseId"] + ".json")
    if file.is_symlink() or not file.is_file():
        return "missing or indirect report"
    raw = file.read_bytes()
    if digest(raw) != item["sha256"]:
        return "report digest mismatch"
    record = decode(raw)
    if json.dumps(record["case"], sort_keys=True) != json.dumps(case, sort_keys=True):
        return "case identity mismatch"
    if record["result"] != "PASSED":
        reason = checked(record["reason"], "[A-Za-z0-9_.-]{1,80}")
        return (
            checked(
                record["result"], "FAILED|SKIPPED|CANCELLED|BLOCKED|NOT_RUN|TIMEOUT"
            )
            + "/"
            + reason
        )
    start, end = (datetime.fromisoformat(record[k]) for k in ("started", "ended"))
    if (
        not start.tzinfo
        or not end.tzinfo
        or not 0 <= (end - start).total_seconds() <= case["timeout"]
    ):
        return "invalid duration"
    if (
        record["cleanup"] != "PASSED"
        or not isinstance(record["resources"], list)
        or not record["resources"]
    ):
        return "unconfirmed cleanup"
    if case["event"] == "fault":
        point = case["faultPoint"]
        committed = point == "lost-ack"
        partition = point == "partition-check"
        proof = {
            "hit": point,
            "attempts": 1,
            "rows": 4 if committed else 10000,
            "commitCalls": 0 if partition else 1,
            "commits": 1 if committed else 0,
            "acks": 0,
            "constraintCalls": 3 if partition else 8,
            "reported": "UNKNOWN",
            "retry": "rejected",
            "ddl": "unchanged",
        }
        if json.dumps(record["details"], sort_keys=True) != json.dumps(
            proof, sort_keys=True
        ):
            return "missing fault proof"
    if case["event"] == "isolation":
        detail = record["details"]
        if (
            len(set(record["resources"])) != 2
            or detail["hit"] != "PgSleep"
            or detail["cancelExit"] not in (-9, -15, 143)
            or detail["peer"] != "completed"
            or detail["distinctPorts"] != 6
        ):
            return "missing cancellation proof"
    required = (
        {"keys", "dependencies", "replayRejected"}
        if case["event"] == "fault"
        else {"isolation", "cancelledPeer", "redacted"}
        if case["test"] == "TC-TEST-010"
        else {"matched", "negativeControls"}
        if case["dialect"] == "h2"
        else {"matched"}
    )
    if (
        not isinstance(record["checks"], dict)
        or not required.issubset(record["checks"])
        or not all(value is True for value in record["checks"].values())
    ):
        return "missing or failed assertions"
    return None


def collect(context, folder, index):
    expected = plan(context)
    failures, seen, accepted = [], set(), []
    if not expected:
        failures.append("empty plan")
    for item in index:
        key = item["caseId"]
        if key not in expected or key in seen:
            failures.append("unexpected or duplicate case")
            continue
        seen.add(key)
        try:
            problem = validate_report(folder, item, expected[key])
        except (KeyError, OSError, TypeError, ValueError):
            problem = "malformed report"
        if problem:
            failures.append(key + ": " + problem)
        else:
            accepted.append({"case": expected[key], "sha256": item["sha256"]})
    failures.extend(key + ": NOT_RUN/missing" for key in sorted(expected.keys() - seen))
    return {
        "status": "BLOCKED" if failures else "REVIEW_REQUIRED",
        "failures": failures,
        "review": accepted,
    }


def main():
    if sys.argv[1:] == ["--preview"]:
        preview()
        return 0
    parser = argparse.ArgumentParser()
    parser.add_argument("context", type=Path)
    parser.add_argument(
        "--collect", type=Path, help="directory with index.json and case reports"
    )
    args = parser.parse_args()
    context = decode(args.context.read_bytes())
    if args.collect is None:
        print(json.dumps(plan(context), indent=2))
        return 0
    result = collect(
        context, args.collect, decode((args.collect / "index.json").read_bytes())
    )
    print(json.dumps(result, indent=2))
    return int(bool(result["failures"]))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, TypeError, ValueError, KeyError):
        sys.exit("Invalid integration input")
