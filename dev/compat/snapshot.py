"""Compare documentation, source registrations, archive and observed local SQL."""

import argparse
import csv
import hashlib
import os
import re
import subprocess
import tarfile
import tempfile
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SERVICES = {"read": "Source", "write": "Sink"}
PREFIX = "META-INF/services/com.superior.datatunnel.api.DataTunnel"


def declarations():
    lines = (HERE / "fixtures/legacy-connectors.md").read_text().splitlines()
    start = next(i for i, line in enumerate(lines) if "| Reader | Writer" in line)
    result = set()
    for line in lines[start + 2 :]:
        if not line.startswith("|"):
            break
        _, label, read, write, doc, *_ = line.split("|")
        names = re.split(r"\(alias:\s*|、", label.strip().lower().rstrip(")"))
        if names == ["jdbc"]:
            # Preserve the published spelling, even where it differs from SPI.
            names = re.split(
                r"[,，]\s*", doc.split("支持:")[1].strip().replace("(dws)", "")
            )
        for direction, mark in (("read", read), ("write", write)):
            if mark.strip() == "√":
                result.update((name, direction) for name in names)
    if not result:
        raise ValueError("empty README table")
    return result


def register(index, text, direction, origin, classes=None):
    for line in text.splitlines():
        line = line.partition("#")[0].strip()
        if not line:
            continue
        name, clazz = map(str.strip, line.split("=", 1))
        key = (name.lower(), direction)
        if classes is not None and clazz.replace(".", "/") + ".class" not in classes:
            raise ValueError(f"{origin} missing {clazz}")
        index.setdefault(key, []).append((origin, clazz))


def inspect(archive, folder):
    source, package = {}, {}
    for direction, suffix in SERVICES.items():
        for p in sorted(
            ROOT.glob("connectors/*/src/main/resources/" + PREFIX + suffix)
        ):
            register(source, p.read_text(), direction, p.relative_to(ROOT).parts[1])
    with tarfile.open(archive, "r:gz") as tar:
        for item in tar:
            if not item.isfile() or not item.name.endswith(".jar"):
                continue
            jar = folder / Path(item.name).name
            with jar.open("xb") as f:
                f.write(tar.extractfile(item).read())
            if not jar.name.startswith("datatunnel-"):
                continue
            with zipfile.ZipFile(jar) as z:
                classes = set(z.namelist())
                for direction, suffix in SERVICES.items():
                    path = PREFIX + suffix
                    if path in classes:
                        register(
                            package, z.read(path).decode(), direction, jar.name, classes
                        )
    if not source or not package:
        raise ValueError("no DataTunnel services")
    return source, package


def cases():
    with (HERE / "cases.tsv").open() as f:
        entries = list(csv.DictReader(f, delimiter="\t"))
    if len(entries) != len({c["case"] for c in entries}) or not {
        "cte-star",
        "nested",
        "alias",
        "escape",
        "credentials",
    } <= {c["case"] for c in entries}:
        raise ValueError("missing or duplicate cases")
    for c in entries:
        sql = c["sql"]
        if not (ROOT / c["origin"]).is_file() or not c["expected"]:
            raise ValueError(c["case"])
        for key, ref in (("password", "DT_PASSWORD"), ("username", "DT_USER")):
            masked = re.sub(rf"(?i)\b{key}\s*=\s*['\"]\$\{{{ref}\}}['\"]", "", sql)
            if re.search(rf"(?i)\b{key}\b", masked) or (
                masked != sql and c["mode"] != "parse"
            ):
                raise ValueError(f"unsafe {key} in {c['case']}")
    return entries


def replay(folder, cp):
    entries = cases()
    env = dict(os.environ, SPARK_LOCAL_IP="127.0.0.1")
    java = Path(env["JAVA_HOME"]) / "bin/java"
    proc = subprocess.run(
        [
            java,
            "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
            "-cp",
            cp + os.pathsep + str(folder / "*"),
            HERE / "Replay.java",
            HERE / "cases.tsv",
        ],
        cwd=folder,
        env=env,
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        timeout=150,
    )
    ran = set()
    for c in entries:
        expected = f"{c['case']} {c['mode']} {c['expected']}"
        if proc.stdout.splitlines().count(expected) != 1:
            raise ValueError(c["case"])
        print(expected)
        if c["mode"] == "run":
            for name, direction in re.findall(
                r"""(?i)(SOURCE|SINK)\(['"](\w+)['"]\)""", c["sql"]
            ):
                ran.add(
                    (direction.lower(), "read" if name.lower() == "source" else "write")
                )
    return ran


def matrix(archive, digest, source, package, ran):
    docs = declarations()
    enum = (
        next(ROOT.glob("api/src/main/java/**/DataSourceType.java"))
        .read_text()
        .split("enum DataSourceType {")[1]
        .split(";")[0]
    )
    names = set(re.findall(r"(?m)^\s*([A-Z0-9]+)\s*,?", enum))
    lines = [
        "# M0.2 发行包方向清单",
        "",
        f"`{archive.name}` · SHA-256 `{digest}`",
        "",
        "README JDBC 组按原拼写展开。源码列为 SPI 所在模块，包内列已核对实现类。枚举按当前源码检查。实测只覆盖本地固定 SQL，未跑的方向不代表不支持。",
        "",
        "| 标识 | 方向 | README | 源码 | 包内 JAR | 枚举 | 差异 | 实测 |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for key in sorted(docs | source.keys() | package.keys()):
        name, direction = key
        gaps = []
        if key in docs and key not in package:
            gaps.append("声明缺包")
        if key in source and key not in package:
            gaps.append("源码未打包")
        if key in package and key not in docs:
            gaps.append("未声明")
        if max(len(source.get(key, [])), len(package.get(key, []))) > 1:
            gaps.append("重复注册")
        if key in package and sorted(c for _, c in package[key]) != sorted(
            c for _, c in source.get(key, [])
        ):
            gaps.append("实现不一致")
        if key in package and name.upper() not in names:
            gaps.append("枚举缺失")
        cells = [
            name,
            direction,
            "√" if key in docs else "—",
            "、".join(sorted(m for m, _ in source.get(key, []))) or "—",
            "、".join(sorted(m for m, _ in package.get(key, []))) or "—",
            "√" if name.upper() in names else "—",
            "、".join(gaps) or "—",
            "PASSED" if key in ran else "NOT_RUN",
        ]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument(
        "--spark-classpath", help="absolute Spark 3.5 classpath without DataTunnel jars"
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp)
        with args.archive.open("rb") as f:
            digest = hashlib.file_digest(f, "sha256").hexdigest()
        source, package = inspect(args.archive, folder)
        ran = replay(folder, args.spark_classpath) if args.spark_classpath else set()
        if not ran <= package.keys():
            raise ValueError("unregistered direction in replay")
        args.output.write_text(matrix(args.archive, digest, source, package, ran))
        print(
            "Source SPI",
            len(source),
            "Packaged SPI",
            len(package),
            "Observed",
            len(ran),
        )
