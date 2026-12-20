"""Freeze the assembly and its matching Spark test runtime as a portable classpath."""

import argparse
import hashlib
import json
import shutil
import subprocess
import tarfile
import xml.etree.ElementTree as ET
from pathlib import Path


def freeze(line, output):
    scala = {"3.5": "2.12", "4.1": "2.13"}[line]
    (archive,) = Path("assembly/target").glob(
        f"datatunnel-*-spark-{line}_{scala}.tar.gz"
    )
    report = next(Path("distcp/target/surefire-reports").glob("TEST-*.xml"))
    classpath = (
        ET.parse(report).find(".//property[@name='java.class.path']").get("value")
    )
    output.mkdir(parents=True)
    jars = []
    for entry in classpath.split(":"):
        src = Path(entry)
        if src.suffix != ".jar" or src.name.startswith("datatunnel-"):
            continue
        dst = output / "spark" / src.name
        dst.parent.mkdir(exist_ok=True)
        if dst.exists():
            raise ValueError(src)
        shutil.copyfile(src, dst)
        jars.append(dst)
    launcher = output / "bin" / "datatunnel"
    with tarfile.open(archive) as tar:
        for member in tar:
            if member.isfile() and member.name.endswith("/bin/datatunnel"):
                launcher.parent.mkdir(exist_ok=True)
                with launcher.open("xb") as dest:
                    shutil.copyfileobj(tar.extractfile(member), dest)
                launcher.chmod(0o755)
            if member.isfile() and member.name.endswith(".jar"):
                dst = output / "lib" / Path(member.name).name
                dst.parent.mkdir(exist_ok=True)
                with dst.open("xb") as f:
                    shutil.copyfileobj(tar.extractfile(member), f)
                jars.append(dst)
    if len(list((output / "lib").glob("datatunnel-sdk-*.jar"))) != 1:
        raise ValueError("expected one portable SDK")
    for name in ["core", "distcp", "connector-log", "connector-hive", "connector-jdbc"]:
        if (
            len(
                list(
                    (output / "lib").glob(
                        f"datatunnel-{name}-*-spark-{line}_{scala}.jar"
                    )
                )
            )
            != 1
        ):
            raise ValueError(name)
    if not any(p.name.startswith(f"spark-sql_{scala}-{line}.") for p in jars):
        raise ValueError("wrong Spark runtime")
    manifest = {
        str(p.relative_to(output)): hashlib.file_digest(
            p.open("rb"), "sha256"
        ).hexdigest()
        for p in [*jars, launcher]
    }
    index = output / "manifest.json"
    index.write_text(json.dumps(manifest, indent=2) + "\n")
    if not subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"]):
        revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
        identity = {"commit": revision, "manifest": hashlib.sha256(index.read_bytes()).hexdigest()}
        (output / "build.json").write_text(json.dumps(identity) + "\n")


def verify(folder):
    jars = []
    for path, digest in json.loads((folder / "manifest.json").read_text()).items():
        jar = folder / path
        if (
            not jar.resolve().is_relative_to(folder.resolve())
            or hashlib.file_digest(jar.open("rb"), "sha256").hexdigest() != digest
        ):
            raise ValueError(path)
        if path != "bin/datatunnel":
            jars.append(str(jar.resolve()))
    print(":".join(jars))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("folder", type=Path)
    parser.add_argument("--freeze", choices=["3.5", "4.1"])
    args = parser.parse_args()
    if args.freeze:
        freeze(args.freeze, args.folder)
    else:
        verify(args.folder)
