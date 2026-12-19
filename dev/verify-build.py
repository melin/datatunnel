"""Rebuild one commit twice with fresh Maven repositories. Run with JDK 17."""

import argparse
import hashlib
import json
import os
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
VERSION = "5.0.0-SNAPSHOT"
GROUP = "com.superior.datatunnel"


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def inspect_model(path):
    projects = ET.parse(path).findall("{*}project")
    versions = {}
    for p in projects:
        artifact = p.findtext("{*}artifactId")
        require(p.findtext("{*}version") == VERSION, artifact)
        if artifact != "datatunnel":
            parent = p.find("{*}parent")
            expected = (
                "datatunnel-connectors"
                if artifact.startswith("datatunnel-connector-")
                else "datatunnel"
            )
            require(
                parent is not None
                and parent.findtext("{*}groupId") == GROUP
                and parent.findtext("{*}artifactId") == expected
                and parent.findtext("{*}version") == VERSION,
                f"wrong parent: {artifact}",
            )
        versions[artifact] = {
            plugin.findtext("{*}artifactId"): plugin.findtext("{*}version")
            for plugin in p.findall("{*}build/{*}plugins/{*}plugin")
        }
    require(
        {
            "datatunnel",
            "datatunnel-core",
            "datatunnel-assembly",
            "datatunnel-connector-jdbc",
        }
        <= versions.keys(),
        "missing modules",
    )
    return versions


def run(output, sha, settings, jobs):
    checkout = output / "checkout"
    repo = output / "repository"
    repo.mkdir()
    subprocess.run(
        ["git", "clone", "-q", "--no-hardlinks", "--no-checkout", ROOT, checkout],
        check=True,
    )
    subprocess.run(["git", "checkout", "-q", "--detach", sha], cwd=checkout, check=True)
    cmd = ["mvn", "-B", "-ntp", f"-Dmaven.repo.local={repo}"]
    if settings:
        cmd.extend(["-s", str(settings)])
    env = dict(os.environ, SPARK_LOCAL_IP="127.0.0.1")

    def maven(name, *args, negative=False):
        log = output / (name + ".log")
        with log.open("wb") as f:
            result = subprocess.run(
                [*cmd, *args],
                cwd=checkout,
                env=env,
                check=False,
                stdout=f,
                stderr=subprocess.STDOUT,
            )
        if negative:
            text = log.read_text(errors="replace")
            require(
                result.returncode
                and "spotless" in text
                and "InvalidLayout.java" in text,
                log,
            )
        else:
            require(result.returncode == 0, log)
        subprocess.run(
            ["git", "diff", "--exit-code", "HEAD", "--"], cwd=checkout, check=True
        )

    model = output / "effective.xml"
    maven(
        "model",
        "org.apache.maven.plugins:maven-help-plugin:3.5.1:effective-pom",
        f"-Doutput={model}",
    )
    versions = inspect_model(model)
    (output / "plugins.json").write_text(
        json.dumps(versions, indent=2, sort_keys=True) + "\n"
    )
    maven("verify", "-T", str(jobs), "verify")
    require(
        not (repo / "com/superior/datatunnel").exists(),
        "resolved DataTunnel outside reactor",
    )
    for name in ("BandwidthBroadcastTest", "BandwidthIntegrationTest"):
        reports = list(
            (checkout / "distcp/target/surefire-reports").glob(f"TEST-*.{name}.xml")
        )
        require(len(reports) == 1, f"missing {name}")
        suite = ET.parse(reports[0]).getroot()
        require(
            int(suite.get("tests")) > 0
            and all(suite.get(k) == "0" for k in ("errors", "failures", "skipped")),
            name,
        )
    artifact = checkout / "assembly/target" / f"datatunnel-{VERSION}.tar.gz"
    with artifact.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    sample = checkout / "core/src/main/java/InvalidLayout.java"
    sample.parent.mkdir(exist_ok=True, parents=True)
    content = "class InvalidLayout{int value=1;}\n"
    with sample.open("x") as f:
        f.write(content)
    maven("negative", "-pl", "core", "validate", negative=True)
    require(sample.read_text() == content, "format check rewrote source")
    sample.unlink()
    print(output, sha, digest, flush=True)
    return versions


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--settings", type=Path)
    parser.add_argument("--jobs", type=int, default=1)
    args = parser.parse_args()
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    root = Path(tempfile.mkdtemp(prefix="dt-build-")).resolve()
    print("Local reports and isolated workspaces:", root, flush=True)
    results = []
    for label in ("first", "second"):
        folder = root / label
        folder.mkdir()
        results.append(
            run(
                folder,
                commit,
                args.settings.resolve() if args.settings else None,
                args.jobs,
            )
        )
    require(results[0] == results[1], "effective plugin versions differ")
