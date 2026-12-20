"""Test the installed CLI with independent, file-backed H2 databases."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from scheduler import classify


def check(bundle, work):
    java = Path(os.environ["JAVA_HOME"]) / "bin/java"
    h2, = (bundle / "spark").glob("h2-*.jar")
    url = "jdbc:h2:file:" + str(work / "orders") + ";DATABASE_TO_LOWER=TRUE"

    def sql(query):
        out = subprocess.check_output([java, "-cp", h2, "org.h2.tools.Shell",
                                       "-url", url, "-sql", query], text=True)
        assert "Exception" not in out and "Error" not in out, out
        return out.splitlines()[:-1]

    def rows():
        return sql("select id,amount from orders_stage order by id")

    sql("create table orders(id int primary key, amount decimal(12,2));"
        "insert into orders values(4,3.45),(2,10.20),(9,0.00);"
        "create table orders_stage(id int primary key,amount decimal(12,2))")
    expected = sql("select id,amount from orders order by id")
    empty = rows()
    assert len(expected) == 4 and len(empty) == 1
    (work / "bindings").write_text(json.dumps({"crm": {"type": "h2", "url": url + ";IFEXISTS=TRUE"}}))
    (work / "orders.sql").write_text("""DATATUNNEL OPTIONS(jobId='orders',maxRetries=0)
      SOURCE('h2') OPTIONS(datasource='crm',tableName='orders',syncMode='FULL',columns=['id','amount'])
      SINK('h2') OPTIONS(datasource='crm',tableName='orders_stage',writeMode='APPEND',columns=['id','amount']);""")
    shared = dict(datasource="crm", columns=["id", "amount"])
    job = dict(specVersion="1.0", jobId="orders", options=dict(maxRetries=0),
               source=dict(type="h2", options=dict(**shared, tableName="orders", syncMode="FULL")),
               sinks=[dict(type="h2", options=dict(**shared, tableName="orders_stage", writeMode="APPEND"))])
    (work / "orders.json").write_text(json.dumps(job))

    def invoke(action, option, filename, code=0):
        run = subprocess.run([bundle / "bin/datatunnel", action, option, filename, "--bindings", "bindings"],
                             cwd=work, capture_output=True, text=True)
        assert run.returncode == code, (action, filename, run)
        assert "DO_NOT_PRINT" not in run.stdout + run.stderr
        result = json.loads(run.stdout)
        assert result["state"] == {0: "SUCCEEDED", 2: "INVALID", 3: "FAILED"}[code]
        assert classify(action, code, run.stdout) == result["state"]
        if not code:
            for broken in ("", "log " + run.stdout, run.stdout * 2, '{}', '{"state":"SUCCEEDED","state":"FAILED"}'):
                assert classify(action, code, broken) == "PROTOCOL_ERROR"
            assert classify(action, 3, run.stdout) == "PROTOCOL_ERROR"
            assert classify(action, 4, '{"state":"PARTIAL"}') == "PARTIAL"
            if action == "run":
                partial = json.loads(run.stdout)
                partial["report"]["committedRows"] = 1
                assert classify(action, 0, json.dumps(partial)) == "PARTIAL"
        print(action, filename, result["state"], flush=True)
        return result

    (work / "bad.json").write_text('{"DO_NOT_PRINT":true}')
    assert invoke("run", "--config", "bad.json", 2)["errorCode"] == "DT-ARG"
    dep = subprocess.run([bundle / "bin/datatunnel", "validate", "--config", "orders.json",
                          "--bindings", "bindings"], cwd=work, env={**os.environ, "SPARK_HOME": str(work)},
                         text=True, capture_output=True)
    assert dep.returncode == 3 and json.loads(dep.stdout)["errorCode"] == "DT-DEP"
    plans = []
    for flag, path in [("--sql-file", "orders.sql"), ("--config", "orders.json")]:
        sql("truncate table orders_stage")
        for command in ("validate", "explain"):
            info = invoke(command, flag, path)["inspection"]
            assert not info["columnDifferences"] and rows() == empty, info
            plans.append(info["plan"])
        report = invoke("run", flag, path)["report"]
        assert report["readRows"] == 3 and rows() == expected, report
    assert all(plan == plans[0] for plan in plans)
    # Duplicate primary keys fail inside the JDBC sink after writing could have started.
    unknown = invoke("run", "--config", "orders.json", 3)
    assert unknown["errorCode"] == "DT-COMMIT-UNKNOWN" and unknown["retryable"] is False, unknown
    assert unknown["guide"].endswith("#dt-commit-unknown") and rows() == expected
    sql("drop table orders")
    failed = invoke("run", "--config", "orders.json", 3)
    assert failed["errorCode"] == "DT-RUN" and failed["stage"] == "execution", failed
    assert rows() == expected


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(sys.argv[1]).resolve(), Path(tmp))
