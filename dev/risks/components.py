"""Disposable paired Docker environments for Q2.3. No remote service endpoints."""

import argparse
import csv
import hashlib
import json
import os
import secrets
import select
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / "tools/requirements"))
import integration as it

LABEL = "org.datatunnel.q23.owner"
PORTS = {"postgresql": 5432, "mysql": 3306, "minio": 9000}


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def command(*args, env=None, data=None, timeout=60):
    result = subprocess.run(
        args, env=env, input=data, capture_output=True, check=False, timeout=timeout
    )
    require(result.returncode == 0, f"{args[0]} {args[1]} failed")
    return result.stdout.decode().strip()


def docker(*args, **kw):
    return command("docker", *args, **kw)


def manifest(cp):
    sha = hashlib.sha256()
    for part in cp.split(os.pathsep):
        files = (
            sorted(Path(part).parent.glob("*.jar"))
            if part.endswith("/*")
            else [Path(part)]
        )
        require(files and Path(part).is_absolute(), "invalid classpath")
        for file in files:
            with file.open("rb") as stream:
                sha.update(
                    (
                        hashlib.file_digest(stream, "sha256").hexdigest()
                        + "  "
                        + file.name
                        + "\n"
                    ).encode()
                )
    return sha.hexdigest()


def resources(owner, kind):
    it.checked(owner, "dtq23-[a-f0-9]{32}")
    return docker(
        kind,
        "ls",
        *(["-a"] if kind == "container" else []),
        "-q",
        "--no-trunc",
        "--filter",
        f"label={LABEL}={owner}",
    ).splitlines()


def cleanup(owner):
    for kind in ("container", "network"):
        for ident in resources(owner, kind):
            args = ["-fv"] if kind == "container" else []
            docker(kind, "rm", *args, ident)
        require(not resources(owner, kind), "cleanup incomplete")


def wait_for(condition, timeout=150):
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError("fixture readiness")
        time.sleep(0.5)


def reap(owners):
    # If the controller is killed its pipe closes. A deadline also covers hangs.
    ready, _, _ = select.select([sys.stdin], [], [], 1800)
    if ready and sys.stdin.buffer.read(1) == b"1":
        return
    for _ in range(3):
        for owner in owners:
            try:
                cleanup(owner)
            except (ValueError, subprocess.TimeoutExpired):
                continue
        time.sleep(2)


@contextmanager
def guarded(owners):
    watcher = subprocess.Popen(
        [sys.executable, "-B", __file__, "reap", *owners],
        start_new_session=True,
        stdin=subprocess.PIPE,
    )
    try:
        yield
    finally:
        try:
            with ExitStack() as stack:
                for owner in owners:
                    stack.callback(cleanup, owner)
            watcher.stdin.write(b"1")
        finally:
            watcher.stdin.close()
            require(watcher.wait(timeout=90) == 0, "reaper failed")


def local_engine():
    endpoint = os.environ.get("DOCKER_HOST") or docker(
        "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"
    )
    require(
        endpoint.startswith("unix://") and not os.environ.get("DOCKER_CONTEXT"),
        "local Docker only",
    )


class World:
    def __init__(self, images, work, key, case):
        scope = f"{case['head']}:{case['runId']}:{case['attempt']}:{case['line']}:{case['jdk']}"
        self.owner = "dtq23-" + it.digest(scope.encode())[:8] + secrets.token_hex(12)
        self.runtime = [case["spark"], str(case["jdk"]), case["scala"]]
        self.images = images
        self.work = work / self.owner
        self.work.mkdir(mode=0o700)
        self.key = key
        self.ports = {}
        self.ids = {}
        self.proc = None
        self.passwords = {
            name: secrets.token_hex(16)
            for name in (
                "MYSQL_ROOT_PASSWORD",
                "POSTGRES_PASSWORD",
                "MINIO_ROOT_PASSWORD",
            )
        }
        self.passwords["MINIO_ROOT_USER"] = secrets.token_hex(8)
        self.env = {
            **os.environ,
            **self.passwords,
            "AWS_ACCESS_KEY_ID": self.passwords["MINIO_ROOT_USER"],
            "AWS_SECRET_ACCESS_KEY": self.passwords["MINIO_ROOT_PASSWORD"],
            "AWS_REGION": "us-east-1",
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_SHARED_CREDENTIALS_FILE": os.devnull,
            "AWS_MAX_ATTEMPTS": "1",
            "NO_PROXY": "127.0.0.1,localhost",
            "no_proxy": "127.0.0.1,localhost",
        }
        for name in (
            "AWS_PROFILE",
            "AWS_SESSION_TOKEN",
            "AWS_ENDPOINT_URL",
            "AWS_ENDPOINT_URL_S3",
        ):
            self.env.pop(name, None)

    def start(self, services):
        label = f"{LABEL}={self.owner}"
        docker("network", "create", "--label", label, self.owner)
        for service in services:
            port = PORTS[service]
            env = {
                "postgresql": ["-e", "POSTGRES_PASSWORD"],
                "mysql": [
                    "-e",
                    "MYSQL_ROOT_PASSWORD",
                    "-e",
                    "MYSQL_DATABASE=crm",
                    "-e",
                    "MYSQL_ROOT_HOST=%",
                ],
                "minio": [
                    "-e",
                    "MINIO_ROOT_PASSWORD",
                    "-e",
                    "MINIO_ROOT_USER",
                    "-e",
                    "MINIO_BROWSER=off",
                ],
            }[service]
            args = ["server", "/data"] if service == "minio" else []
            ident = docker(
                "run",
                "--pull=never",
                "--rm",
                "-d",
                "--name",
                self.owner + "-" + service,
                "--network",
                self.owner,
                "--label",
                label,
                "-p",
                f"127.0.0.1::{port}",
                *env,
                self.images[service],
                *args,
                env=self.env,
            )
            self.ids[service] = ident
            addr = docker("port", ident, str(port) + "/tcp")
            require(addr.startswith("127.0.0.1:"), "non-local port")
            self.ports[service] = str(int(addr.split(":")[1]))

    def aws(self, *args, data=None):
        return command(
            "aws",
            "--endpoint-url",
            "http://127.0.0.1:" + self.ports["minio"],
            "--no-cli-pager",
            *args,
            env=self.env,
            data=data,
        )

    def ready(self):
        try:
            docker(
                "exec",
                self.ids["postgresql"],
                "pg_isready",
                "-h",
                "127.0.0.1",
                "-U",
                "postgres",
            )
            if "mysql" in self.ids:
                docker(
                    "exec",
                    self.ids["mysql"],
                    "mysqladmin",
                    "--protocol=tcp",
                    "ping",
                    "-h",
                    "127.0.0.1",
                )
                self.aws("s3api", "list-buckets")
            return True
        except ValueError:
            return False

    def launch(self, java, role):
        self.aws("s3api", "create-bucket", "--bucket", "dt-q23")
        self.aws(
            "s3",
            "cp",
            "-",
            "s3://dt-q23/input/seed.csv",
            data=f"id,caption\n{self.key},中文\n{self.key + 1},B\n".encode(),
        )
        self.spawn(
            [
                *java,
                str(self.key),
                self.ports["mysql"],
                self.ports["postgresql"],
                self.ports["minio"],
                *self.runtime,
                role,
            ]
        )

    def spawn(self, cmd):
        with (self.work / "log").open("xb") as out:
            self.proc = subprocess.Popen(
                cmd, env=self.env, cwd=self.work, stdout=out, stderr=subprocess.STDOUT
            )

    def verify_object(self):
        files = json.loads(
            self.aws(
                "s3api", "list-objects-v2", "--bucket", "dt-q23", "--prefix", "output/"
            )
        )
        [part] = [x["Key"] for x in files["Contents"] if "/part-" in x["Key"]]
        rows = list(
            csv.reader(self.aws("s3", "cp", "s3://dt-q23/" + part, "-").splitlines())
        )
        require(
            rows[0] == ["id", "caption"]
            and sorted(rows[1:])
            == sorted([[str(self.key), "中文"], [str(self.key + 1), "B"]]),
            "object mismatch",
        )

    def pending(self):
        require(self.proc.poll() is None, "probe exited early")
        return (self.work / "ready").exists()

    def sleeping(self):
        return (
            docker(
                "exec",
                self.ids["postgresql"],
                "psql",
                "-U",
                "postgres",
                "-Atc",
                "select count(*) from pg_stat_activity where wait_event='PgSleep' and query ilike '%orders_stage%'",
            )
            == "1"
        )

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=12)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)

    def check_log(self):
        log = self.work / "log"
        if log.exists():
            raw = log.read_bytes()
            require(
                not any(p.encode() in raw for p in self.passwords.values()),
                "credential leak",
            )
            if self.proc and self.proc.returncode not in (0, 143, -15, -9):
                for line in raw.decode(errors="replace").splitlines():
                    if line.startswith(("Caused by:", "Exception in thread")):
                        print(line[:200], file=sys.stderr)


def pair(worlds, java):
    victim, survivor = worlds
    for world in worlds:
        world.start(PORTS)
    ports = [v for world in worlds for v in world.ports.values()]
    require(
        len(set(ports)) == 6
        and len({v for world in worlds for v in world.passwords.values()}) == 8,
        "isolation",
    )
    for world in worlds:
        wait_for(world.ready)
    for world, role in zip(worlds, ("cancel", "resume")):
        world.launch(java, role)
    wait_for(lambda: all(w.pending() for w in worlds) and victim.sleeping())
    for world in worlds:
        world.verify_object()
    require(victim.sleeping(), "cancel point missed")
    victim.stop()
    require(victim.proc.returncode in (-15, 143, -9), "expected termination")
    cleanup(victim.owner)
    require(
        set(resources(survivor.owner, "container")) == set(survivor.ids.values()),
        "peer damaged",
    )
    (survivor.work / "resume").touch()
    require(
        survivor.proc.wait(timeout=150) == 0
        and b"PASS survivor" in (survivor.work / "log").read_bytes(),
        "survivor failed",
    )
    survivor.verify_object()
    return {
        "hit": "PgSleep",
        "cancelExit": victim.proc.returncode,
        "peer": "completed",
        "distinctPorts": len(set(ports)),
    }


def faults(world, java):
    world.start(["postgresql"])
    wait_for(world.ready)
    world.spawn([*java, world.ports["postgresql"], *world.runtime])
    require(world.proc.wait(timeout=180) == 0, "fault assertions failed")
    return {
        point: it.decode((world.work / (point + ".json")).read_bytes())
        for point in ("partition-check", "before-commit", "lost-ack")
    }


def main():
    if sys.argv[1:] == ["digest"]:
        print(manifest(os.environ["DT_CP"]))
        return
    local_engine()
    if sys.argv[1:2] == ["reap"]:
        reap(sys.argv[2:])
        return
    parser = argparse.ArgumentParser()
    parser.add_argument("context", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("line")
    parser.add_argument("jdk", type=int)
    parser.add_argument("mode", choices=["isolation", "fault"])
    args = parser.parse_args()
    ctx = it.decode(args.context.read_bytes())
    cp = os.environ["DT_CP"]
    require(
        ctx["event"] == args.mode and manifest(cp) == ctx["artifacts"][args.line],
        "context or classpath",
    )
    cases = [
        c
        for c in it.plan(ctx).values()
        if c["line"] == args.line and c["jdk"] == args.jdk
    ]
    fault = args.mode == "fault"
    probe = "CommitFaultProbe" if fault else "IsolationProbe"
    require(len(cases) == (3 if fault else 6), "matrix")
    args.output.mkdir(mode=0o700)
    started = datetime.now(UTC).isoformat()
    home = Path(os.environ["JAVA_HOME"]) / "bin"
    result = clean = "FAILED"
    details = {}
    owned = []
    try:
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp).resolve()
            command(
                home / "javac",
                "-proc:none",
                "-cp",
                cp,
                "-d",
                work,
                HERE / (probe + ".java"),
            )
            java = [
                home / "java",
                "-Xmx900m",
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
                "-cp",
                str(work) + os.pathsep + cp,
                probe,
            ]
            worlds = [
                World(ctx["images"], work, k, cases[0])
                for k in ((7,) if fault else (7, 37))
            ]
            owned = [w.owner for w in worlds]
            # Persist before starting Docker so an always() step can reclaim this cell.
            if os.environ.get("DT_BATCH_OWNERS"):
                with Path(os.environ["DT_BATCH_OWNERS"]).open("a") as journal:
                    for owner in owned:
                        print(owner, file=journal)
            with guarded(owned), ExitStack() as stack:
                for world in worlds:
                    stack.callback(world.check_log)
                    stack.callback(world.stop)
                details = faults(worlds[0], java) if fault else pair(worlds, java)
        clean = "PASSED"
        result = "PASSED"
    finally:
        index = []
        for case in cases:
            key = case["caseId"]
            record = {
                "case": case,
                "started": started,
                "ended": datetime.now(UTC).isoformat(),
                "resources": owned,
                "cleanup": clean,
                "result": result,
                "details": details.get(case["faultPoint"], {}) if fault else details,
            }
            if result == "PASSED":
                record["checks"] = (
                    {"keys": True, "dependencies": True, "replayRejected": True}
                    if fault
                    else {
                        "isolation": True,
                        "cancelledPeer": True,
                        "redacted": True,
                    }
                )
            else:
                record["reason"] = "probe_failed"
            raw = (json.dumps(record, sort_keys=True) + "\n").encode()
            (args.output / (key + ".json")).write_bytes(raw)
            index.append({"caseId": key, "sha256": it.digest(raw)})
        (args.output / "index.json").write_text(json.dumps(index) + "\n")
    print(args.line, args.jdk, result, details)


if __name__ == "__main__":

    def interrupted(*_):
        raise SystemExit(143)

    signal.signal(signal.SIGTERM, interrupted)
    main()
