"""Exercise profile selection, parameter precedence and closed failures."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def check(root, work):
    java = Path(os.environ["JAVA_HOME"]) / "bin/java"
    driver, = (root / "spark").glob("h2-*.jar")
    url = "jdbc:h2:file:" + str(work / "profiles") + ";DATABASE_TO_LOWER=TRUE"

    def sql(statement):
        output = subprocess.check_output([java, "-cp", driver, "org.h2.tools.Shell",
                                          "-url", url, "-sql", statement], text=True)
        assert "Exception" not in output, output
        return output.splitlines()[:-1]

    sql("create table src(id int);insert into src values(42);create table dest(id int)")
    (work / "common.json").write_text('{"param":{"table":"missing","keep":"default"}}')
    (work / "dev.json").write_text('{"param":{"x":"a","x":"b"}}')
    (work / "prod.json").write_text('{"connections":{"crm":{"type":"h2","url":"jdbc:h2:mem:prod","password":"${env.MISSING_PROBE}"}}}')
    (work / "test.json").write_text(json.dumps({
        "param": {"table": "other", "target": "dest"},
        "connections": {"crm": {"type": "h2", "url": url + ";IFEXISTS=TRUE"}}}))
    definition = """DATATUNNEL OPTIONS(jobId='orders',maxRetries=0)
      SOURCE('h2') OPTIONS(datasource='crm',tableName='${param.table}',syncMode='FULL',columns=['id'])
      SINK('h2') OPTIONS(datasource='crm',tableName='${param.target}',writeMode='APPEND',columns=['id']);"""
    (work / "in.sql").write_text(definition)

    def call(command, profile, code):
        child = subprocess.run([root / "bin/datatunnel", command, "--sql-file", "in.sql",
                                "--bindings", "common.json", "--profile", profile, "--param", "table=src"],
                               cwd=work, text=True, capture_output=True)
        assert child.returncode == code and "MISSING_PROBE" not in child.stdout + child.stderr, child
        return json.loads(child.stdout)

    for name in ("dev", "prod", "../test", "unknown"):
        call("run", name, 2)
    for action in ("validate", "explain", "run"):
        obj = call(action, "test", 0)
        assert obj["profile"] == "test"
        assert obj["configOrigins"] == {"param.table": "cli", "param.keep": "common",
                                         "param.target": "test", "connections.crm": "test"}
        if action != "run":
            assert not obj["inspection"]["columnDifferences"]
    (work / "in.sql").write_text(definition.replace("'crm'", "'${param.table}'"))
    call("run", "test", 2)
    assert sql("select id from dest") == ["id", "42"]


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        check(Path(sys.argv[1]).resolve(), Path(tmp))
