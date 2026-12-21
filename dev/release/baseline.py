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


def collect_groups(config):
    groups = {f"{phase}/{name}": limit for phase in ("cold", "warm")
              for name, (limit, *_) in COMMANDS.items()}
    if config["builds"]:
        groups.update({"build/" + name: None for name in BUILDS})
    return groups


def checked_samples(record, config, full):
    samples = record["samples"]
    groups = collect_groups(config)
    if not isinstance(samples, dict) or samples.keys() - groups.keys():
        raise ValueError("unexpected sample groups")
    for name in groups:
        values = samples.get(name, [])
        if (not isinstance(values, list) or len(values) > config["samples"]
                or (full and len(values) != config["samples"])
                or any(type(x) not in (int, float) or not math.isfinite(x) or x <= 0 for x in values)):
            raise ValueError(f"invalid samples for {name}")
    return samples


def comparison(prior, config):
    if not prior:
        return "initial", {}
    if prior.get("environment") != config:
        return "different-environment", {}
    if prior.get("complete") is not True or not config["builds"] or config["samples"] < 20:
        return "incomplete", {}
    raw = checked_samples(prior, config, full=True)
    return "matched", {key: p95(values) for key, values in raw.items()}


def save(output, data, previous):
    config = data["environment"]
    groups = collect_groups(config)
    ready = {key: p95(values) for key, values in data["samples"].items()
             if len(values) == config["samples"] and len(values) >= 20}
    data["p95"] = ready
    data["startup_complete"] = all(key in ready for key, limit in groups.items() if limit)
    data["builds_complete"] = config["builds"] and all("build/" + name in ready for name in BUILDS)
    data["complete"] = data["startup_complete"] and data["builds_complete"]
    warnings = [key for key, limit in (("cli", 15), ("archive", 150))
                if data["sizes"][key] > limit * 1000000]
    for key, value in ready.items():
        if groups[key] is not None:
            if value > groups[key]:
                warnings.append(key)
        elif previous and regression(data["samples"][key], previous[key]):
            warnings.append(key)
    data["warnings"] = warnings
    with tempfile.NamedTemporaryFile(mode="w", dir=output.parent, delete=False) as tmp:
        json.dump(data, tmp, indent=2, allow_nan=False)
        tmp.write("\n")
    os.replace(tmp.name, output)


def runtime_hash(spark):
    fingerprint = hashlib.sha256()
    jars = sorted((spark / "jars").glob("*.jar"))
    if not jars:
        raise ValueError("missing Spark runtime")
    for path in [spark / "bin/spark-submit", *jars]:
        fingerprint.update(path.name.encode() + b"\0")
        with path.open("rb") as stream:
            fingerprint.update(hashlib.file_digest(stream, "sha256").digest())
    return fingerprint.hexdigest()


def sample(args, root):
    archive = args.archive.resolve()
    with tarfile.open(archive) as tar:
        tar.extractall(root, filter="data")
    home = root / archive.name.removesuffix(".tar.gz")
    release = json.loads((home / "release.json").read_text())
    sizes = size(home, archive)
    env = {k: os.environ[k] for k in ("PATH", "HOME", "JAVA_HOME", "SPARK_HOME", "JAVA_TOOL_OPTIONS") if k in os.environ}
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    java = subprocess.check_output(
        [env["JAVA_HOME"] + "/bin/java", "-version"], env=env,
        stderr=subprocess.STDOUT, text=True).splitlines()
    java = [row for row in java if not row.startswith("Picked up ")]
    if args.builds and not any('version "17.' in row for row in java):
        raise ValueError("builds require JDK 17")
    config = dict(
        schema=2, host=hashlib.sha256(platform.node().encode()).hexdigest(),
        system=platform.platform(), cpu=os.cpu_count(), java=java,
        spark=release["spark"], runtime_sha256=runtime_hash(Path(env["SPARK_HOME"])),
        samples=args.samples, builds=args.builds, resources=args.resources,
        settings=hashlib.sha256(args.settings.read_bytes()).hexdigest() if args.settings else None,
        java_options_sha256=hashlib.sha256(env.get("JAVA_TOOL_OPTIONS", "").encode()).hexdigest(),
        profiles=BUILDS, commands=COMMANDS,
    )
    config = json.loads(json.dumps(config))
    data = dict(environment=config, release=release, sizes=sizes, samples={},
                sha256=hashlib.sha256(archive.read_bytes()).hexdigest(), network="offline")
    baseline = args.previous.read_bytes() if args.previous else None
    prior = json.loads(baseline) if baseline is not None else {}
    data["comparison"], previous = comparison(prior, config)
    if args.previous:
        data["previous_sha256"] = hashlib.sha256(baseline).hexdigest()
    if args.resume:
        saved = json.loads(args.output.read_text())
        for key in ("environment", "release", "sha256", "previous_sha256"):
            if saved.get(key) != data.get(key):
                raise ValueError(f"cannot resume: changed {key}")
        data["samples"] = checked_samples(saved, config, full=False)
    elif args.output.exists():
        raise ValueError("output already exists")
    save(args.output, data, previous)
    for group in ("cold", "warm"):
        shared = root / group
        shared.mkdir()
        for name, (_, *argv) in COMMANDS.items():
            key = group + "/" + name
            values = data["samples"].setdefault(key, [])
            remaining = args.samples - len(values)
            if not remaining:
                continue
            for i in range(-int(group == "warm"), remaining):
                cwd = Path(tempfile.mkdtemp(dir=shared)) if group == "cold" else shared
                elapsed = measure([str(home / "bin/datatunnel"), *argv], cwd,
                                  dict(env, HOME=str(cwd), DATATUNNEL_CONNECTORS_DIR=str(cwd / "plugins"),
                                       JAVA_TOOL_OPTIONS=env.get("JAVA_TOOL_OPTIONS", "") + " -Duser.home=" + str(cwd)))
                if i >= 0:
                    values.append(elapsed)
                    save(args.output, data, previous)
    if args.builds and any(len(data["samples"].get("build/" + name, [])) < args.samples for name in BUILDS):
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
            values = data["samples"].setdefault(key, [])
            for _ in range(len(values), args.samples):
                if name in ("cached", "switch"):
                    measure(base + ["-Pspark-" + (other if name == "switch" else line), "clean", "package"], src, env)
                values.append(measure(base + ["-Pspark-" + line] + profile, src, env))
                save(args.output, data, previous)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("archive", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--resources", required=True)
    parser.add_argument("--previous", type=Path)
    parser.add_argument("--settings", type=Path)
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--builds", action="store_true")
    parser.add_argument("--resume", action="store_true")
    options = parser.parse_args()
    if options.output.exists() and not options.resume:
        parser.error("use a new output path")
    if options.samples < 1:
        parser.error("positive samples required")
    with tempfile.TemporaryDirectory() as tmp:
        sample(options, Path(tmp))
