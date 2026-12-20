"""Reconcile a read-only rehearsal database. No call can start a writer."""
import hashlib
import json
from pathlib import Path
import sqlite3
import sys


def decide(db, batch):
    owner, last, pending = db.execute("SELECT owner,last_ok,pending FROM control WHERE id=1").fetchone()
    rows = dict(db.execute("SELECT k,v FROM target WHERE batch=?", (batch,)))
    receipt = db.execute("SELECT owner,digest FROM receipt WHERE batch=?", (batch,)).fetchone()
    if pending is not None or owner not in ("old", "new"):
        return "FREEZE"
    if not rows and not receipt and batch == last + 1:
        return "NOT_PUBLISHED" if last == 0 or decide(db, last) == "CONFIRMED" else "FREEZE"
    digest = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()
    if rows and batch == last and receipt == (owner, digest):
        return "CONFIRMED"
    return "FREEZE"


def check(path):
    with sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True) as source, sqlite3.connect(":memory:") as db:
        source.backup(db)
        assert decide(db, 4) == "FREEZE"
        db.execute("DELETE FROM target WHERE batch=4")
        assert decide(db, 4) == "FREEZE"
        db.execute("UPDATE control SET pending=NULL")
        assert decide(db, 4) == "NOT_PUBLISHED"
        assert decide(db, 3) == "CONFIRMED"
        db.execute("UPDATE target SET v='changed' WHERE batch=3")
        assert decide(db, 3) == "FREEZE"
        assert decide(db, 4) == "FREEZE"
        db.execute("DELETE FROM receipt WHERE batch=3")
        assert decide(db, 3) == "FREEZE"
        db.execute("UPDATE control SET owner='unknown'")
        assert decide(db, 4) == "FREEZE"
        # A single owner row must survive both the replay and reconciliation.
        for connection in (source, db):
            assert connection.execute("SELECT count(*) FROM control").fetchone()[0] == 1
        assert decide(source, 4) == "FREEZE"
        print(path.name, "NOT_PUBLISHED CONFIRMED FREEZE")


if __name__ == "__main__":
    for record in sys.argv[1:]:
        check(Path(record))
