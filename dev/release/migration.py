"""Replay the frozen M0.2 fixture against isolated distributions and rehearse single-writer cutover."""
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tarfile
import tempfile

from check import check

OLD = "67d98abb36da760d6cc34ce6f7d87047c309d099a165cde7f9ed19615b43b809"


def replay(home, java, cp, fixture):
    home.mkdir()
    args = [java, *["--add-opens=java.base/" + name + "=ALL-UNNAMED"
                    for name in ("sun.nio.ch", "java.nio", "java.lang.invoke", "java.util")],
            "-cp", cp, fixture / "Replay.java", fixture / "cases.tsv"]
    result = subprocess.run(args, cwd=home, text=True, stdout=subprocess.PIPE, check=True, timeout=180,
                            env={"PATH": os.environ["PATH"], "HOME": str(home), "SPARK_LOCAL_IP": "127.0.0.1"})
    expected = {}
    for row in (fixture / "cases.tsv").read_text().splitlines()[1:]:
        key, _, mode, value, _ = row.split("\t")
        if result.stdout.splitlines().count(f"{key} {mode} {value}") != 1:
            raise ValueError(key)
        if mode == "run":
            expected[key] = value
    return expected


def cutover(db, old, new):
    if not old or old != new:
        raise ValueError("snapshot mismatch")
    db.executescript("""
        CREATE TABLE control(id INTEGER PRIMARY KEY CHECK(id=1), owner TEXT, last_ok INTEGER, pending INTEGER);
        INSERT INTO control VALUES(1,'old',0,NULL);
        CREATE TABLE target(batch INTEGER, k TEXT, v TEXT, PRIMARY KEY(batch,k));
        CREATE TABLE receipt(batch INTEGER PRIMARY KEY, owner TEXT, digest TEXT);
    """)

    def switch(source, dest):
        with db:
            count = db.execute("UPDATE control SET owner=? WHERE owner=? AND pending IS NULL",
                               (dest, source)).rowcount
            if not count:
                raise RuntimeError("refuse writer transition")

    def reserve(owner, batch):
        with db:
            return db.execute("UPDATE control SET pending=? WHERE owner=? AND last_ok=? AND pending IS NULL",
                              (batch, owner, batch - 1)).rowcount

    for batch, owner, rows in [(1, "old", old), (2, "new", new), (3, "old", old)]:
        if batch > 1:
            switch("old" if owner == "new" else "new", owner)
        assert not reserve("old" if owner == "new" else "new", batch)
        assert reserve(owner, batch) and not reserve(owner, batch)
        with db:
            db.executemany("INSERT INTO target VALUES(?,?,?)", [(batch, k, v) for k, v in rows.items()])
            actual = dict(db.execute("SELECT k,v FROM target WHERE batch=?", (batch,)))
            assert actual == old
            sha = hashlib.sha256(json.dumps(actual, sort_keys=True).encode()).hexdigest()
            db.execute("INSERT INTO receipt VALUES(?,?,?)", (batch, owner, sha))
            db.execute("UPDATE control SET pending=NULL,last_ok=?", (batch,))
        print("committed", batch, owner, sha, flush=True)
    assert reserve("old", 4)
    with db:
        db.execute("INSERT INTO target VALUES(4,?,?)", next(iter(old.items())))
    try:
        switch("old", "new")
    except RuntimeError:
        pass
    else:
        raise AssertionError("switched despite pending batch")
    assert not reserve("old", 4) and not reserve("new", 4)
    assert db.execute("SELECT last_ok,pending FROM control").fetchone() == (3, 4)
    assert db.execute("SELECT count(*) FROM target WHERE batch=4").fetchone()[0] == 1
    print("frozen last_ok=3 pending=4 target=1")


if __name__ == "__main__":
    build, other, archive, spark35, record = map(lambda p: Path(p).resolve(), sys.argv[1:])
    with archive.open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == OLD
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        for name in ("Replay.java", "cases.tsv"):
            (work / name).write_bytes(subprocess.check_output(["git", "show", "83037e8e:dev/compat/" + name]))
        libs = work / "previous"
        libs.mkdir()
        with tarfile.open(archive) as tar:
            for item in tar:
                if item.isfile() and item.name.endswith(".jar"):
                    (libs / Path(item.name).name).write_bytes(tar.extractfile(item).read())
        old = replay(work / "old", Path(os.environ["OLD_JAVA_HOME"]) / "bin/java",
                     f"{spark35}/spark/*:{libs}/*", work)
        root, _ = check(build, other, work)
        new = replay(work / "new", Path(os.environ["JAVA_HOME"]) / "bin/java",
                     f"{root}/spark/*:{root}/lib/*", work)
        if record.exists():
            raise ValueError("preserve previous rehearsal")
        with sqlite3.connect(record) as db:
            cutover(db, old, new)
