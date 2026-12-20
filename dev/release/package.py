"""Build offline evaluation archives from a verified, frozen build. Never publish."""
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import xml.etree.ElementTree as ET
import zipfile


def digest(file):
    with file.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def build(bundle, output):
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    if subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"]):
        raise ValueError("build requires a clean source revision")
    identity = json.loads((bundle / "build.json").read_text())
    if identity != {"commit": revision, "manifest": digest(bundle / "manifest.json")}:
        raise ValueError("build source or digest mismatch")
    inputs = json.loads((bundle / "manifest.json").read_text())
    actual = {str(p.relative_to(bundle)): digest(p) for p in bundle.rglob("*")
              if p.is_file() and p.name not in ("build.json", "manifest.json")}
    if inputs != actual:
        raise ValueError("bundle changed")
    core, = (bundle / "lib").glob("datatunnel-core-*.jar")
    version, line, scala = re.fullmatch(r"datatunnel-core-(.+)-spark-(3\.5|4\.1)_(2\.1[23])\.jar", core.name).groups()
    if scala != {"3.5": "2.12", "4.1": "2.13"}[line]:
        raise ValueError("incompatible Scala")
    suffix = f"-spark-{line}_{scala}.jar"
    spark, = (bundle / "spark").glob(f"spark-core_{scala}-{line}.*.jar")
    library, = (bundle / "spark").glob(f"scala-library-{scala}.*.jar")
    sdk = f"datatunnel-sdk-{version}.jar"
    pom = Path("sdk/pom.xml")
    if ET.parse(pom).findtext("{*}version") != version:
        raise ValueError("SDK version")
    stem = f"datatunnel-{version}-spark{line}-scala{scala}"
    output.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / stem
        root.mkdir()
        files, external, plugins = {}, {}, []
        for name, sha in sorted(inputs.items()):
            src = bundle / name
            if name.startswith("lib/datatunnel-") and src.name != sdk:
                if not name.endswith(suffix):
                    raise ValueError("wrong runtime " + name)
            elif name not in ("bin/datatunnel", "lib/" + sdk):
                external[name] = sha
                continue
            files[name] = sha
            if name.startswith("lib/datatunnel-connector-"):
                plugins.append(name)
                continue
            (root / name).parent.mkdir(exist_ok=True)
            shutil.copy2(src, root / name)
        if not plugins:
            raise ValueError("missing connectors")
        for path in map(Path, ["LICENSE", "dev/cli/troubleshooting.md", "dev/cli/README.md",
                               "dev/release/install.py", "dev/release/DEPENDENCIES.md"]):
            shutil.copy(path, root)
            files[path.name] = digest(path)
        manifest = dict(commit=revision, version=version, spark=spark.stem.split("-")[-1],
                        scala=library.stem.split("-")[-1], files=files, external=external, plugins=plugins,
                        sdk="com.superior.datatunnel:datatunnel-sdk:" + version, license="Apache-2.0")
        (root / "release.json").write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        with tarfile.open(output / (stem + ".tar.gz"), "w:gz") as archive:
            archive.add(root, arcname=stem)
        with zipfile.ZipFile(output / (stem + "-connectors.zip"), "w") as archive:
            for name in plugins:
                archive.write(bundle / name, name)
            archive.write("LICENSE")
            archive.write(root / "release.json", "release.json")
        maven = output / "maven/com/superior/datatunnel/datatunnel-sdk" / version
        maven.mkdir(parents=True)
        shutil.copy(bundle / "lib" / sdk, maven)
        shutil.copy(pom, maven / (Path(sdk).stem + ".pom"))
        shutil.copy("LICENSE", output)
        shutil.copy(root / "release.json", output)
    (output / "SHA256SUMS").write_text("".join(
        f"{digest(p)}  {p.relative_to(output)}\n" for p in sorted(output.rglob("*")) if p.is_file()))


if __name__ == "__main__":
    build(Path(sys.argv[1]), Path(sys.argv[2]))
