"""Internal migration oracle. Both clients see identical input and separate H2 files."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

source = Path(__file__).resolve().parents[2]
legacy, current = [Path(p).resolve() for p in sys.argv[1:]]
driver, = (legacy / "spark").glob("h2-*.jar")
env = dict(os.environ)
env.pop("SPARK_HOME", None)


def run(home, args, work, code=0):
    result = subprocess.run([home / "bin/datatunnel", *args], cwd=work, capture_output=True,
                            env=env if home == legacy else os.environ, text=True)
    assert result.returncode == code, (args[0], result)
    assert "D2_SENTINEL" not in result.stderr + result.stdout
    return json.loads(result.stdout)


def stable(obj):
    if isinstance(obj, dict):
        return {k: stable(v) for k, v in obj.items() if k != "runId"}
    if isinstance(obj, list):
        return [stable(v) for v in obj]
    return obj


with tempfile.TemporaryDirectory() as tmp:
    work = Path(tmp)
    url = "jdbc:h2:file:" + str(work / "orders") + ";DATABASE_TO_LOWER=TRUE"
    def sql(statement):
        return subprocess.check_output([Path(env["JAVA_HOME"]) / "bin/java", "-cp", driver,
                                        "org.h2.tools.Shell", "-url", url, "-sql", statement], text=True).splitlines()[:-1]
    (work / "bindings").write_text(json.dumps({"crm": {"type": "h2", "url": url + ";IFEXISTS=TRUE"}}))
    for mode, relative in (("--sql-file", "sql/orders.sql"), ("--config", "json/orders.json")):
        args = [mode, str(source / "examples" / relative), "--bindings", "bindings", "--param", "字段= A 😃 "]
        results = []
        for home in (legacy, current):
            sql((source / "examples/datasets/h2.sql").read_text())
            expected = sql("select * from orders order by id")
            records = []
            for action in ("validate", "explain", "run"):
                records.append(stable(run(home, [action, *args], work)))
                rows = sql("select * from orders_stage order by id")
                assert rows == (expected if action == "run" else expected[:1]), rows
            results.append(records)
            (work / "orders.mv.db").rename(work / (mode + home.name + ".mv.db"))
        assert results[0] == results[1], results
        print(mode, "matched", flush=True)
    for args in (["run"], ["run", "--config", "D2_SENTINEL", "--bindings", "bindings"]):
        assert run(current, args, work, 2) == run(legacy, args, work, 2)
    first, second = [run(home, ["plugins", "list"], work) for home in (legacy, current)]
    assert first["inputDigest"] == second["inputDigest"]
    assert [(p["name"], sorted(p["directions"])) for p in first["plugins"]] == [
        (p["name"], sorted(p["directions"])) for p in second["plugins"]]
