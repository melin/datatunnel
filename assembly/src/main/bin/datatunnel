#!/usr/bin/env python3
"""Local DataTunnel CLI. Spark's own output is never a scheduler report."""
import argparse
import hashlib
import json
import os
import re
from pathlib import Path
import subprocess
import zipfile
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
EXIT = {"SUCCEEDED": 0, "INVALID": 2, "FAILED": 3, "PARTIAL": 4, "CANCELLED": 5}


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ValueError("invalid arguments")


def unique(items):
    result = {}
    for k, v in items:
        if k in result:
            raise ValueError("duplicate key")
        result[k] = v
    return result


def read(path):
    data = json.loads(path.read_text(encoding="utf8"), object_pairs_hook=unique)
    if not isinstance(data, dict):
        raise ValueError("expected object")
    return data


def request(argv):
    if argv == ["plugins", "list"]:
        return {"command": "plugins", "profile": None}
    parser = Parser(prog="datatunnel", allow_abbrev=False)
    parser.add_argument("command", choices=("run", "validate", "explain"))
    files = parser.add_mutually_exclusive_group(required=True)
    files.add_argument("--config", type=Path)
    files.add_argument("--sql-file", type=Path)
    parser.add_argument("--bindings", type=Path, required=True)
    parser.add_argument("--profile", choices=("dev", "test", "prod"))
    parser.add_argument("--param", action="append", default=[])
    args = parser.parse_args(argv)
    params = unique(p.split("=", 1) for p in args.param)
    if "" in params:
        raise ValueError("empty key")
    connections = read(args.bindings)
    config, origins = {}, {}
    if args.profile:
        base = connections
        selected = args.bindings.with_name(args.profile + ".json")
        if selected.resolve() == args.bindings.resolve() or selected.is_symlink():
            raise ValueError("invalid profile")
        overlay = read(selected)
        connections, defaults = {}, {}
        for name, layer in (("common", base), (args.profile, overlay)):
            if set(layer) - {"connections", "param", "conf"}:
                raise ValueError("unknown layer")
            for key, output in (("connections", connections), ("param", defaults), ("conf", config)):
                values = layer.get(key, {})
                if not isinstance(values, dict):
                    raise ValueError("invalid layer")
                for field, value in values.items():
                    if key != "connections" and not isinstance(value, str):
                        raise ValueError("non-string setting")
                    output[field] = value
                    origins[key + "." + field] = name
        origins.update({"param." + key: "cli" for key in params})
        params = {**defaults, **params}
    for endpoint in connections.values():
        if not isinstance(endpoint, dict) or set(endpoint) - {"type", "url", "user", "password", "readLimit"}:
            raise ValueError("invalid endpoint")
        if not all(isinstance(endpoint.get(k), str) and endpoint[k] for k in ("type", "url")):
            raise ValueError("missing endpoint")
        limit = endpoint.get("readLimit", 1)
        if type(limit) is not int or not 1 <= limit <= 2147483647:
            raise ValueError("read limit")
        for key in ("user", "password"):
            if key in endpoint:
                ref = endpoint[key]
                if not isinstance(ref, str) or not ref.startswith("${env.") or not ref.endswith("}") or ref[6:-1] not in os.environ:
                    raise ValueError("missing credential reference")
    content = (args.sql_file or args.config).read_text(encoding="utf8")
    return dict(command=args.command, input=content, profile=args.profile, origins=origins,
                sql=bool(args.sql_file), connections=connections, param=params, conf=config)


def inventory(result, lib):
    drivers = {"mysql": "mysql-connector-j-", "postgresql": "postgresql-", "oracle": "ojdbc",
               "sqlserver": "mssql-jdbc-", "dameng": "DmJdbcDriver", "db2": "jcc-",
               "hana": "ngdbc-", "gauss": "gauss", "kingbasees": "kingbase",
               "oceanbase": "oceanbase-", "greenplum": "postgresql-", "hashdata": "postgresql-"}
    for plugin in result["plugins"]:
        driver = drivers.get(plugin["name"])
        for direction, jar in plugin["directions"].items():
            version = "UNKNOWN"
            with zipfile.ZipFile(lib / jar) as archive:
                for name in archive.namelist():
                    if name.startswith("META-INF/maven/") and name.endswith("/pom.properties"):
                        for line in archive.read(name).decode("latin1").splitlines():
                            if line.startswith("version="):
                                version = line.split("=", 1)[1]
                                break
                        if version != "UNKNOWN":
                            break
            missing = driver and not any(lib.glob(driver + "*.jar"))
            plugin["directions"][direction] = dict(source=jar, version=version,
                status="MISSING_DRIVER" if missing else "DISCOVERED", certification="UNVERIFIED")
    return result


def submit(data):
    lib = ROOT / "lib" if (ROOT / "lib").is_dir() else ROOT
    cores = list(lib.glob("datatunnel-core-*.jar"))
    if len(cores) != 1:
        raise FileNotFoundError("expected one core")
    core = cores[0]
    spark = Path(os.environ["SPARK_HOME"]) / "jars" if "SPARK_HOME" in os.environ else ROOT / "spark"
    if (ROOT / "release.json").is_file() and spark.resolve() != (ROOT / "spark").resolve():
        raise FileNotFoundError("conflicting Spark home")
    if not list(spark.glob("spark-core_*.jar")):
        raise FileNotFoundError("missing spark")
    java = str(Path(os.environ["JAVA_HOME"]) / "bin/java") if "JAVA_HOME" in os.environ else "java"
    opens = ["--add-opens=java.base/" + name + "=ALL-UNNAMED"
             for name in ("sun.nio.ch", "java.nio", "java.lang.invoke", "java.util")]
    with tempfile.TemporaryDirectory() as work:
        report = Path(work) / "result.json"
        cmd = [java, *opens, "-cp", os.pathsep.join([str(spark / "*"), str(lib / "*")]),
               "org.apache.spark.deploy.SparkSubmit", "--master", "local[2]",
               "--class", "com.superior.datatunnel.core.BatchCli", str(core), str(report)]
        print("DataTunnel submitting local Spark job", file=sys.stderr)
        # Raw driver output can include connection details. Only emit classified failures.
        subprocess.run(cmd, cwd=work, input=json.dumps(data).encode(), check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if not report.is_file():
            raise ValueError("missing result")
        result = read(report)
        if data["command"] == "plugins" and result.get("state") == "SUCCEEDED":
            return inventory(result, lib)
        return result


STAGES = {"DT-ARG": "input", "DT-DEP": "dependencies", "DT-RUN": "execution",
          "DT-COMMIT-UNKNOWN": "commit", "DT-UNKNOWN": "unknown"}


def classify_error(result):
    state = result["state"]
    default = {"INVALID": "DT-ARG", "PARTIAL": "DT-COMMIT-UNKNOWN"}.get(state, "DT-UNKNOWN")
    code = result.get("errorCode", default)
    if code not in STAGES:
        code = "DT-UNKNOWN"
    safe = {k: result[k] for k in ("state", "command", "runId", "inputDigest") if k in result}
    return dict(safe, errorCode=code, stage=STAGES[code], retryable=False,
                guide="troubleshooting.md#" + code.lower())


def diagnose(command):
    checks = {}

    def record(name, ok, expected, fix):
        checks[name] = dict(status="PASS" if ok else "FAIL", expected=expected, fix="" if ok else fix)

    try:
        manifest = read(ROOT / "release.json")
        version, revision, spark, scala = [manifest[k] for k in ("version", "commit", "spark", "scala")]
        if not all(isinstance(s, str) and re.fullmatch(r"[A-Za-z0-9.-]+", s)
                   for s in (version, revision, spark, scala)) or not re.fullmatch("[0-9a-f]{40}", revision):
            raise ValueError("identity")
        line, binary = spark.rsplit(".", 1)[0], scala.rsplit(".", 1)[0]
        if {"3.5": "2.12", "4.1": "2.13"}.get(line) != binary:
            raise ValueError("binary")
        expected = unique([*manifest["files"].items(), *manifest["external"].items()])
        if not manifest["plugins"] or not set(manifest["plugins"]).issubset(expected):
            raise ValueError("plugins")
    except (ValueError, KeyError, TypeError, AttributeError, OSError):
        record("manifest", False, "release.json", "从原始 Runtime 重新安装清单")
        return {"state": "FAILED", "checks": checks, "errorCode": "DT-DEP"}
    record("manifest", True, revision, "")
    java = str(Path(os.environ["JAVA_HOME"]) / "bin/java") if "JAVA_HOME" in os.environ else "java"
    try:
        details = subprocess.run([java, "-version"], text=True, capture_output=True, check=True, timeout=15)
        current = re.search(r'version "([0-9][^"]*)"', details.stderr).group(1)
    except (OSError, AttributeError, subprocess.SubprocessError):
        current = "UNKNOWN"
    supported = ("11", "17") if line == "3.5" else ("17", "21")
    record("java", current.split(".")[0] in supported, "/".join(supported), "切换 JAVA_HOME")
    record("permissions", os.access(ROOT / "lib", os.R_OK | os.X_OK) and
           os.access(tempfile.gettempdir(), os.W_OK | os.X_OK), "read lib, write tmp", "检查安装目录和 TMPDIR 权限")
    required = {"spark": f"spark/spark-core_{binary}-{spark}.jar",
                "scala": f"spark/scala-library-{scala}.jar",
                "core": f"lib/datatunnel-core-{version}-spark-{line}_{binary}.jar"}
    bad = []
    for name, digest in expected.items():
        path = ROOT / name
        try:
            if not path.resolve().is_relative_to(ROOT) or not path.is_file():
                raise OSError()
            with path.open("rb") as f:
                actual = hashlib.sha256()
                for chunk in iter(lambda: f.read(1024 * 1024), b""):
                    actual.update(chunk)
                if actual.hexdigest() != digest:
                    bad.append(name)
        except OSError:
            bad.append(name)
    for key, name in required.items():
        record(key, name in expected and name not in bad, name, "恢复匹配版本的运行库")
    extra = [str(p.relative_to(ROOT)) for p in ROOT.rglob("*.jar") if str(p.relative_to(ROOT)) not in expected]
    record("dependencies", not bad and not extra, f"Spark {spark}, Scala {scala}", "移除混装 JAR，按清单补齐依赖")
    checks["dependencies"].update(missingOrChanged=bad, unexpected=sorted(extra))
    if not all(c["status"] == "PASS" for c in checks.values()):
        return {"state": "FAILED", "checks": checks, "errorCode": "DT-DEP"}
    result = dict(state="SUCCEEDED", version=version, commit=revision, spark=spark, scala=scala, java=current)
    if command == "doctor":
        result["checks"] = checks
    return result


def main(argv):
    if argv in (["version"], ["doctor"]):
        result = diagnose(argv[0])
        if result["state"] == "FAILED":
            result = {**classify_error(result), "checks": result["checks"]}
        print(json.dumps(dict(result, command=argv[0])))
        return EXIT[result["state"]]
    try:
        data = request(argv)
        digest = hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
    except (OSError, ValueError):
        result = {"state": "INVALID"}
    else:
        try:
            result = submit(data)
            if not isinstance(result.get("state"), str) or result["state"] not in EXIT:
                raise ValueError("missing state")
            if result["state"] == "SUCCEEDED" and data["command"] == "run":
                report = result.get("report")
                if not isinstance(report, dict) or report.get("state") != "SUCCEEDED":
                    raise ValueError("missing run report")
                read_rows, committed = report.get("readRows"), report.get("committedRows")
                if read_rows is not None and committed is not None and committed != read_rows:
                    result["state"] = "PARTIAL"
        except FileNotFoundError:
            result = {"state": "FAILED", "errorCode": "DT-DEP"}
        except (OSError, ValueError, zipfile.BadZipFile, subprocess.SubprocessError):
            result = {"state": "FAILED", "errorCode":
                      "DT-COMMIT-UNKNOWN" if data["command"] == "run" else "DT-UNKNOWN"}
        result.update(command=data["command"], inputDigest=digest)
        if data["profile"]:
            result.update(profile=data["profile"], configOrigins=data["origins"])
    if result["state"] != "SUCCEEDED":
        result = classify_error(result)
    print(json.dumps(result, ensure_ascii=True))
    return EXIT[result["state"]]


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
