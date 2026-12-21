"""Developer-only D2 distribution benchmarks. Never run builds in the caller's tree."""
import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import tarfile
import tempfile
import time

COMMANDS = {"help": (500, "help"), "version": (1000, "version"),
            "plugins": (2000, "plugins", "list"), "doctor": (3000, "doctor"),
            "sql": (15000, "sql", "-e", "SELECT 1")}
BUILDS = {"clean": ["clean", "package"], "cached": ["package"],
          "skip": ["clean", "package", "-DskipTests"], "module": ["-pl", "cli", "-am", "clean", "package"],
          "offline": ["clean", "verify"], "switch": ["clean", "package"]}


def p95(values):
    if len(values) < 20:
        raise ValueError("need 20 samples")
    return sorted(values)[math.ceil(.95 * len(values)) - 1]


def regression(values, previous):
    return p95(values) > 1.2 * previous


def size(home, archive):
    files = [p for p in home.rglob("*") if p.is_file()]
    if len(list(home.rglob("datatunnel-core-*.jar"))) != 1:
        raise ValueError("core count")
    for p in files:
        if p.name.lower().startswith(("scala-", "spark-", "python", "pyspark", "py4j-")) or p.suffix in (".py", ".pyc"):
            raise ValueError(p.name)
    return {"cli": sum(p.stat().st_size for p in files if home / "lib/cli" in p.parents),
            "archive": archive.stat().st_size}


def measure(cmd, cwd, env):
    start = time.monotonic_ns()
    subprocess.run(cmd, cwd=cwd, env=env, stdout=None if cmd[0] == "./mvnw" else subprocess.DEVNULL,
                   check=True, timeout=3600 if cmd[0] == "./mvnw" else 120)
    return (time.monotonic_ns() - start) / 1e6


def sample(args, root):
    archive = args.archive.resolve()
    with tarfile.open(archive) as tar:
        tar.extractall(root, filter="data")
    home = root / archive.name.removesuffix(".tar.gz")
    release = json.loads((home / "release.json").read_text())
    sizes = size(home, archive)
    env = {k: os.environ[k] for k in ("PATH", "HOME", "JAVA_HOME", "SPARK_HOME", "JAVA_TOOL_OPTIONS") if k in os.environ}
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    java = subprocess.check_output([env["JAVA_HOME"] + "/bin/java", "-version"],
                                   stderr=subprocess.STDOUT, text=True).splitlines()
    if args.builds and not any('version "17.' in row for row in java):
        raise ValueError("builds require JDK 17")
    config = dict(host=platform.node(), system=platform.platform(), cpu=os.cpu_count(), java=java,
                  spark=release["spark"], samples=args.samples, builds=args.builds,
                  settings=hashlib.sha256(args.settings.read_bytes()).hexdigest() if args.settings else None,
                  java_options=env.get("JAVA_TOOL_OPTIONS", ""), profiles=BUILDS, commands=COMMANDS, resources=args.resources)
    data = dict(complete=False, environment=config, release=release, sizes=sizes, samples={}, p95={}, warnings=[],
                sha256=hashlib.sha256(archive.read_bytes()).hexdigest(), network="offline")
    for key, limit in (("cli", 15), ("archive", 150)):
        if sizes[key] > limit * 1000000:
            data["warnings"].append(key)
    prior = json.loads(args.previous.read_text()) if args.previous else {}
    comparable = bool(prior.get("complete")) and json.loads(json.dumps(config)) == prior.get("environment")
    data["comparison"] = "matched" if comparable else "initial"
    for group in ("cold", "warm"):
        shared = root / group
        shared.mkdir()
        for name, (limit, *argv) in COMMANDS.items():
            key = group + "/" + name
            values = data["samples"][key] = []
            for i in range(-int(group == "warm"), args.samples):
                cwd = Path(tempfile.mkdtemp(dir=shared)) if group == "cold" else shared
                elapsed = measure([str(home / "bin/datatunnel"), *argv], cwd,
                                  dict(env, HOME=str(cwd), DATATUNNEL_CONNECTORS_DIR=str(cwd / "plugins"),
                                       JAVA_TOOL_OPTIONS=env.get("JAVA_TOOL_OPTIONS", "") + " -Duser.home=" + str(cwd)))
                if i >= 0:
                    values.append(elapsed)
            if args.samples >= 20:
                data["p95"][key] = p95(values)
                if p95(values) > limit:
                    data["warnings"].append(key)
            args.output.write_text(json.dumps(data, indent=2))
    if args.builds:
        src = root / "src"
        subprocess.run(["git", "clone", "--quiet", "--local", ".", src], check=True)
        subprocess.run(["git", "checkout", "--detach", release["commit"]], cwd=src, check=True)
        line = release["line"]
        other = "4.1" if line == "3.5" else "3.5"
        base = ["./mvnw", "-B", "-ntp", "-o"]
        if args.settings:
            base += ["-gs", str(args.settings.resolve())]
        for name, profile in BUILDS.items():
            key = "build/" + name
            values = data["samples"][key] = []
            for _ in range(args.samples):
                if name in ("cached", "switch"):
                    measure(base + ["-Pspark-" + (other if name == "switch" else line), "clean", "package"], src, env)
                values.append(measure(base + ["-Pspark-" + line] + profile, src, env))
            if args.samples >= 20:
                data["p95"][key] = p95(values)
                if comparable and regression(values, prior["p95"][key]):
                    data["warnings"].append(key)
            args.output.write_text(json.dumps(data, indent=2))
    data["complete"] = args.builds and args.samples >= 20
    args.output.write_text(json.dumps(data, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--resources", required=True)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--settings", type=Path)
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--builds", action="store_true")
    options = parser.parse_args()
    if options.output.exists():
        parser.error("use a new output path")
    if options.samples < 1:
        parser.error("positive samples required")
    with tempfile.TemporaryDirectory() as tmp:
        sample(options, Path(tmp))
