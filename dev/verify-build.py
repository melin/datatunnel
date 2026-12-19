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


def verify_plugins(checkout, maven):
    maven("validate", "-pl", "core", "validate")
    samples = [
        (
            "java",
            "InvalidLayout.java",
            "class InvalidLayout{int value=1;}\n",
            "spotless-maven-plugin",
        ),
        (
            "scala",
            "InvalidLayout.scala",
            "object InvalidLayout{val value=1}\n",
            "spotless-maven-plugin",
        ),
        (
            "java",
            "InvalidStyle.java",
            "// TODO(owner) remove sample\nclass InvalidStyle {}\n",
            "maven-checkstyle-plugin",
        ),
    ]
    for language, filename, content, plugin in samples:
        sample = checkout / "core/src/main" / language / filename
        sample.parent.mkdir(exist_ok=True, parents=True)
        with sample.open("x") as f:
            f.write(content)
        maven(
            "negative-" + filename,
            "-pl",
            "core",
            "validate",
            negative=(plugin, filename),
        )
        require(sample.read_text() == content, "format check rewrote " + filename)
        sample.unlink()
    require(
        not subprocess.check_output(["git", "status", "--porcelain"], cwd=checkout),
        "validation left changes",
    )


def run(output, sha, settings, jobs, plugins_only=False, repository=None):
    checkout = output / "checkout"
    repo = repository or output / "repository"
    if not repository:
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

    def maven(name, *args, negative=None):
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
                and all(token in text for token in negative)
                and any(
                    "[ERROR]" in line and negative[0] in line
                    for line in text.splitlines()
                ),
                log,
            )
        else:
            require(result.returncode == 0, log)
        subprocess.run(
            ["git", "diff", "--exit-code", "HEAD", "--"], cwd=checkout, check=True
        )

    if plugins_only:
        verify_plugins(checkout, maven)
        return None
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
    artifact = checkout / "assembly/target" / f"datatunnel-{VERSION}-spark-3.5_2.12.tar.gz"
    with artifact.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    verify_plugins(checkout, maven)
    print(output, sha, digest, flush=True)
    return versions


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--settings", type=Path)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument(
        "--plugins-only",
        action="store_true",
        help="validate a clean clone and three invalid samples",
    )
    parser.add_argument(
        "--repository",
        type=Path,
        help="optional existing Maven cache for --plugins-only",
    )
    args = parser.parse_args()
    if args.repository and not args.plugins_only:
        parser.error("full rebuilds always need two empty repositories")
    commit = subprocess.check_output(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
    ).strip()
    root = Path(tempfile.mkdtemp(prefix="dt-build-")).resolve()
    print("Local reports and isolated workspaces:", root, flush=True)
    if args.plugins_only:
        run(
            root,
            commit,
            args.settings.resolve() if args.settings else None,
            args.jobs,
            True,
            args.repository.resolve() if args.repository else None,
        )
        print("Plugin checks passed")
        raise SystemExit(0)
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
