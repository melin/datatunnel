"""Run one local Spark/JDK cell from a trusted standard archive and a separate H2 jar."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tarfile
import tempfile
from datetime import UTC, datetime
from pathlib import Path

from compare_rows import differences, generate

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "tools/requirements"))
import integration as it

H2 = "8dae62d22db8982c3dcb3826edb9c727c5d302063a67eef7d63d82de401f07d3"
SIZE = 10000


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def verify(rows):
    def diff(actual):
        return differences(generate(it.SEED, SIZE), actual)

    mismatch = diff(rows)
    check(not mismatch, "multiset mismatch " + json.dumps(mismatch))
    rows.sort(key=lambda row: row[0])
    a = rows[0]
    b = next(row for row in rows if row[0] != a[0] and row[2] != a[2])
    a[2], b[2] = b[2], a[2]
    swapped = diff(rows)
    a[2], b[2] = b[2], a[2]
    check(
        swapped and all(v["columns"] == ["label"] for v in swapped.values()),
        "swap undetected",
    )
    duplicate = diff([b] + rows[1:])
    missing = diff(rows[1:])
    for result, extra in ((duplicate, 1), (missing, 0)):
        check(
            sum(v["missing"] for v in result.values()) == 1
            and sum(v["extra"] for v in result.values()) == extra,
            "multiplicity undetected",
        )
    return {"swap": swapped, "duplicateAndDrop": duplicate, "missing": missing}


def run(work, args, sample):
    env = os.environ.copy()
    for key in (
        "DATATUNNEL_HOME",
        "DATATUNNEL_CONF_DIR",
        "SPARK_CONF_DIR",
        "CLASSPATH",
    ):
        env.pop(key, None)
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    java = Path(env["JAVA_HOME"]) / "bin"
    spark = Path(env["SPARK_HOME"])
    env["PATH"] = str(java) + os.pathsep + env["PATH"]
    check(
        it.digest(args.archive.read_bytes()) == sample["artifactDigest"],
        "archive digest",
    )
    check(it.digest(args.driver.read_bytes()) == H2, "driver digest")
    with tarfile.open(args.archive) as archive:
        archive.extractall(work, filter="data")
    [home] = work.glob("datatunnel-*")
    release = it.decode((home / "release.json").read_bytes())
    check(
        release["commit"] == sample["head"]
        and all(release[k] == sample[k] for k in ("line", "scala", "spark")),
        "build identity",
    )
    shutil.copyfile(args.driver, home / "drivers/h2.jar")
    (home / "drivers/SHA256SUMS").write_text(H2 + "  h2.jar\n")
    cli = home / "bin/datatunnel"

    def execute(*cmd):
        result = subprocess.run(
            cmd, cwd=work, env=env, capture_output=True, timeout=300, check=False
        )
        if result.returncode:
            # JVM diagnostics stay local. Never append raw stdout or secrets to collected records.
            with (args.output / "diagnostic.log").open("xb") as log:
                log.write(result.stderr + result.stdout)
            raise ValueError("execution failed")
        return result.stdout.decode()

    log = execute(cli, "sql", "-f", home / "examples/sql/quick-start.sql")
    log_rows = [
        line.replace(" ", "")
        for line in log.splitlines()
        if line.strip().startswith("|")
    ]
    check(log_rows == ["|id|amount|", "|1|10.20|"], "Log output")
    cp = os.pathsep.join(
        str(p / "*")
        for p in (
            home / "lib",
            home / "connectors/jdbc",
            home / "drivers",
            spark / "jars",
        )
    )
    cp = str(work) + os.pathsep + cp
    execute(
        java / "javac", "-proc:none", "-cp", cp, "-d", work, HERE / "EntryProbe.java"
    )
    with (work / "input.jsonl").open("w") as data:
        for row in generate(it.SEED, SIZE):
            print(json.dumps(row), file=data)
    sql = (
        (home / "examples/sql/orders.sql")
        .read_text()
        .replace("'id', 'amount'", "'id','amount','label','payload','local_time'")
    )
    (work / "job.sql").write_text(sql)
    (work / "bindings").write_text(
        (home / "examples/conf/bindings.json").read_text().replace("${WORK}", str(work))
    )
    probe = [
        java / "java",
        "-Duser.timezone=UTC",
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
        "--add-opens=java.base/java.nio=ALL-UNNAMED",
        "-cp",
        cp,
        "EntryProbe",
    ]
    execute(*probe, "run")
    runtime = it.decode((work / "runtime.json").read_bytes())
    check(
        all(runtime[k] == sample[k] for k in ("jdk", "spark", "scala")),
        "runtime mismatch",
    )
    report = it.decode(
        execute(cli, "run", "--sql-file", "job.sql", "--bindings", "bindings")
    )["report"]
    check(
        report["state"] == "SUCCEEDED"
        and report["readRows"] == SIZE
        and report["committedRows"] is None,
        "CLI outcome",
    )
    execute(*probe, "read-cli")
    evidence = {}
    for entry in ("sql", "sdk", "cli"):
        if entry != "cli":
            check((work / (entry + ".count")).read_text() == str(SIZE), "read count")
        with (work / (entry + ".jsonl")).open() as data:
            evidence[entry] = verify([json.loads(line) for line in data])
    return evidence


def main():
    parser = argparse.ArgumentParser()
    for name in ("context", "archive", "driver", "output"):
        parser.add_argument(name, type=Path)
    parser.add_argument("line", choices=it.RUNTIMES)
    parser.add_argument("jdk", type=int)
    args = parser.parse_args()
    ctx = it.decode(args.context.read_bytes())
    check(ctx["event"] == "local", "local runs only")
    cases = [
        v
        for v in it.plan(ctx).values()
        if v["line"] == args.line and v["jdk"] == args.jdk
    ]
    check(len(cases) == 7, "invalid local matrix")
    args.output.mkdir(mode=0o700)
    started = datetime.now(UTC).isoformat()
    result = "FAILED"
    cleanup = "FAILED"
    evidence = {}
    try:
        tmp = tempfile.TemporaryDirectory()
        try:
            evidence = run(Path(tmp.name).resolve(), args, cases[0])
            result = "PASSED"
        finally:
            tmp.cleanup()
            cleanup = "PASSED"
    finally:
        index = []
        for case in cases:
            key = case["caseId"]
            record = {
                "case": case,
                "started": started,
                "ended": datetime.now(UTC).isoformat(),
                "resources": ["isolated-directory"],
                "cleanup": cleanup,
                "result": result,
            }
            if result == "PASSED":
                record["checks"] = {"matched": True}
                record["rows"] = 1
                if case["connector"] == "jdbc":
                    record["rows"] = SIZE
                    record["checks"]["negativeControls"] = True
                    record["differences"] = evidence[case["entry"]]
            else:
                record["reason"] = "cell_failed"
            data = (json.dumps(record, sort_keys=True) + "\n").encode()
            (args.output / (key + ".json")).write_bytes(data)
            index.append({"caseId": key, "sha256": it.digest(data)})
        (args.output / "index.json").write_text(json.dumps(index) + "\n")
    print(args.line, args.jdk, result, len(index))


if __name__ == "__main__":
    main()
