"""Plan before running. Reconstruct the expected set independently of results."""

import json
import os
import subprocess
import sys
import tarfile
from pathlib import Path

import components
from components import it, require

HERE = Path(__file__).resolve().parent
CELLS = [(line, jdk) for line, (_, _, jdks) in it.RUNTIMES.items() for jdk in jdks]
IMAGES = {
    "postgresql": "postgres:16",
    "mysql": "mysql:8.0",
    "minio": "dt-q24-minio:local",
}


def read(path):
    return it.decode(path.read_bytes())


def write(path, data):
    path.write_text(json.dumps(data, sort_keys=True, indent=2) + "\n")


def identity():
    event = os.environ["BATCH"]
    require(event in ("pr", "schedule", "candidate"), "unexpected trigger")
    return {
        "head": os.environ["REVISION"],
        "runId": f"dt-{event}-{os.environ['RUN_ID']}",
        "attempt": int(os.environ["ATTEMPT"]),
        "paths": [],
    }


def cp(root, line):
    parts = [root / "spark/jars/*", root / "runtime/*"]
    if line == "4.1":
        parts.append(root / "extra/*")
    return os.pathsep.join(map(str, parts))


def describe(root, line):
    (archive,) = root.glob("*.tar.gz")
    digest = it.digest(archive.read_bytes())
    require(Path(str(archive) + ".sha256").read_text().split()[0] == digest, "checksum")
    info = identity()
    with tarfile.open(archive) as tar:
        (release,) = [m for m in tar if m.name.endswith("/release.json") and m.isfile()]
        meta = it.decode(tar.extractfile(release).read())
        require(meta["line"] == line and meta["commit"] == info["head"], "wrong build")
        if os.environ["BATCH"] != "pr":
            jars = {
                Path(m.name).name: it.digest(tar.extractfile(m).read())
                for m in tar
                if m.isfile()
                and "/lib/cli/" not in m.name
                and Path(m.name).match("datatunnel-*.jar")
            }
            actual = {
                p.name: it.digest(p.read_bytes())
                for p in (root / "runtime").glob("datatunnel-*.jar")
            }
            require(jars and jars == actual, "candidate/runtime mismatch")
    return dict(
        info,
        line=line,
        archive=digest,
        runtime=components.manifest(cp(root, line))
        if os.environ["BATCH"] != "pr"
        else None,
    )


def contexts(builds, images):
    base = identity()
    for line in it.RUNTIMES:
        record = builds[line]
        require(
            record["line"] == line and all(record[k] == v for k, v in base.items()),
            "stale build",
        )
    modes = (
        ["local"] if os.environ["BATCH"] == "pr" else ["local", "isolation", "fault"]
    )
    result = {}
    for mode in modes:
        field = "archive" if mode == "local" else "runtime"
        ctx = dict(
            base,
            event=mode,
            images=images,
            artifacts={k: builds[k][field] for k in it.RUNTIMES},
        )
        it.plan(ctx)
        result[mode] = ctx
    return result


def review(plan, root):
    failures, accepted = [], []
    cells = {f"{line}-{jdk}" for line, jdk in CELLS}
    if root.exists() and any(
        p.name not in cells or p.is_symlink() for p in root.iterdir()
    ):
        failures.append("unexpected cell")
    for cell in cells:
        parent = root / cell
        if parent.is_dir() and any(
            p.name not in plan or p.is_symlink() for p in parent.iterdir()
        ):
            failures.append(cell + ": unexpected mode")
    for mode, ctx in plan.items():
        expected = it.plan(ctx)
        for line, jdk in CELLS:
            cell = f"{line}-{jdk}"
            folder = root / cell / mode
            keys = {
                k for k, c in expected.items() if (c["line"], c["jdk"]) == (line, jdk)
            }
            try:
                index = read(folder / "index.json")
                require(isinstance(index, list), "index")
                files = {p.name for p in folder.iterdir()}
                require(
                    files == {"index.json"} | {k + ".json" for k in keys}, "inventory"
                )
                require(
                    {i["caseId"] for i in index} == keys and len(index) == len(keys),
                    "index",
                )
                for item in index:
                    key = item["caseId"]
                    problem = it.validate_report(folder, item, expected[key])
                    if problem:
                        failures.append(key + ": " + problem)
                    else:
                        accepted.append(
                            {"case": expected[key], "sha256": item["sha256"]}
                        )
            except FileNotFoundError:
                failures.append(f"{cell}/{mode}: NOT_RUN/missing")
            except (KeyError, TypeError, ValueError, OSError, AttributeError):
                failures.append(f"{cell}/{mode}: invalid evidence")
    require(plan and (accepted or failures), "empty batch")
    return {
        "status": "BLOCKED" if failures else "REVIEW_REQUIRED",
        "failures": failures,
        "review": accepted,
    }


def run(plan, root, line, jdk, output):
    require((line, jdk) in CELLS, "cell")
    (archive,) = root.glob("*.tar.gz")
    env = dict(
        os.environ,
        SPARK_HOME=str(root / "spark"),
        SPARK_LOCAL_IP="127.0.0.1",
        DT_CP=cp(root, line),
    )
    output.mkdir(parents=True)
    failed = []
    for mode in plan:
        args = (
            [
                HERE / "replay_entries.py",
                Path(mode + ".json"),
                archive,
                root / "h2.jar",
                output / mode,
                line,
                str(jdk),
            ]
            if mode == "local"
            else [
                HERE / "components.py",
                Path(mode + ".json"),
                output / mode,
                line,
                str(jdk),
                mode,
            ]
        )
        if subprocess.call([sys.executable, "-B", *args], env=env):
            failed.append(mode)
    require(not failed, "failed: " + ",".join(failed))


def provision(resolve):
    components.local_engine()
    refs = {} if resolve else read(Path("references.json"))
    ids = {}
    for name, tag in IMAGES.items():
        image = tag if resolve else refs[name]
        if name != "minio":
            subprocess.run(["docker", "pull", image], check=True)
        meta = json.loads(components.docker("image", "inspect", image))[0]
        if resolve:
            refs[name] = tag if name == "minio" else meta["RepoDigests"][0]
        ids[name] = meta["Id"]
    if resolve:
        write(Path("images.json"), ids)
        write(Path("references.json"), refs)
    else:
        require(ids == read(Path("images.json")), "wrong image")


def main(action, *args):
    if action == "cleanup":
        journal = Path(os.environ["DT_BATCH_OWNERS"])
        if journal.exists():
            components.local_engine()
            for owner in journal.read_text().splitlines():
                components.cleanup(owner)
        return
    if action in ("resolve", "pull"):
        provision(action == "resolve")
        return
    if action == "build":
        line, folder = args
        write(Path(line + ".json"), describe(Path(folder).resolve(), line))
        return
    builds = {line: read(Path(line + ".json")) for line in it.RUNTIMES}
    images = read(Path("images.json")) if os.environ["BATCH"] != "pr" else {}
    plan = contexts(builds, images)
    if action == "plan":
        for mode, ctx in plan.items():
            write(Path(mode + ".json"), ctx)
        write(Path("expected.json"), {k: it.plan(v) for k, v in plan.items()})
        return
    require(
        read(Path("expected.json")) == {k: it.plan(v) for k, v in plan.items()},
        "changed plan",
    )
    if action == "run":
        line, jdk, folder, output = args
        root = Path(folder).resolve()
        require(describe(root, line) == builds[line], "build changed")
        for mode, ctx in plan.items():
            require(read(Path(mode + ".json")) == ctx, "context changed")
        run(plan, root, line, int(jdk), Path(output))
    elif action == "collect":
        result = review(plan, Path(args[0]))
        if os.environ.get("REPLAY_RESULT", "success") != "success":
            result["status"] = "BLOCKED"
            result["failures"].append("replay: " + os.environ["REPLAY_RESULT"])
        write(Path("review.json"), result)
        print(result["status"], len(result["review"]), result["failures"])
        return int(bool(result["failures"]))
    else:
        raise ValueError("invalid action")


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
