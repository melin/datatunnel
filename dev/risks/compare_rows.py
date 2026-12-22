"""Typed, disk-backed multiset comparison for synthetic JDBC fixtures."""

import base64
import hashlib
import random
import re
import sqlite3
import tempfile
from datetime import UTC, datetime
from decimal import Decimal, Inexact, InvalidOperation, localcontext
from pathlib import Path

SCHEMA = (
    ("id", "int"),
    ("amount", "decimal"),
    ("label", "text"),
    ("payload", "bytes"),
    ("local_time", "local"),
)
SIZES = (0, 1, 255, 256, 257, 10000)


def generate(seed, size):
    rng = random.Random(seed)
    previous = []
    for i in range(size):
        row = [
            i // 2,
            f"{rng.randrange(-999999, 999999)}.{i % 10000:04}",
            ("中文|换行\n", "", None, "e\u0301", "é")[i % 5],
            base64.b64encode(rng.randbytes(6)).decode(),
            "2024-02-29T23:59:59.123456",
        ]
        if i % 7 == 0:
            row[1] = "99999999999999.9999"
        if i % 7 == 1:
            row[1] = "-99999999999999.9999"
            row[3] = ""
        if i % 7 == 2:
            row[1] = row[3] = row[4] = None
        if i % 17 == 16:
            row = previous.copy()
        previous = row.copy()
        yield row


def value(kind, x):
    if kind == "int":
        if type(x) is not int or not -(2**31) <= x < 2**31:
            raise ValueError("int")
        return str(x).encode()
    if not isinstance(x, str):
        raise TypeError(kind)
    if kind == "decimal":
        with localcontext() as ctx:
            ctx.prec = 18
            ctx.traps[Inexact] = True
            number = Decimal(x)
            if not number.is_finite():
                raise ValueError(kind)
            return str(int(number.quantize(Decimal("0.0001")).scaleb(4))).encode()
    if kind in ("instant", "local"):
        if not re.fullmatch(
            r"\d{4}-\d\d-\d\dT\d\d:\d\d(:\d\d(\.\d{1,6})?)?(Z|[+-]\d\d:\d\d)?", x
        ):
            raise ValueError(kind)
        dt = datetime.fromisoformat(x)
        if (dt.tzinfo is None) != (kind == "local"):
            raise ValueError(kind)
        if kind == "instant":
            dt = dt.astimezone(UTC)
        return dt.isoformat(timespec="microseconds").encode()
    if kind == "bytes":
        return base64.b64decode(x, validate=True)
    if kind == "text":
        return x.encode()
    raise ValueError("type")


def encode(row, schema):
    if len(row) != len(schema):
        raise ValueError("width")
    fields = []
    for (name, kind), x in zip(schema, row):
        try:
            raw = b"" if x is None else value(kind, x)
        except (ValueError, TypeError, InvalidOperation, Inexact, OverflowError):
            raise ValueError("invalid column " + name) from None
        fields.append(
            kind.encode()
            + b"\0"
            + bytes([x is not None])
            + len(raw).to_bytes(8, "big")
            + raw
        )
    return fields


def differences(expected, actual, schema=SCHEMA):
    # SQLite BLOB index sorts the complete typed rows on disk, including duplicate keys.
    with tempfile.TemporaryDirectory() as temp:
        db = sqlite3.connect(Path(temp) / "sort.db")
        try:
            db.execute("PRAGMA cache_size=-2048")
            db.execute(
                "CREATE TABLE counts(bucket, k BLOB, row BLOB, n INTEGER, PRIMARY KEY(bucket,k,row)) WITHOUT ROWID"
            )
            for rows, delta in ((expected, 1), (actual, -1)):
                for row in rows:
                    fields = encode(row, schema)
                    bucket = hashlib.sha256(fields[0]).digest()[0] % 16
                    db.execute(
                        "INSERT INTO counts VALUES(?,?,?,?) ON CONFLICT DO UPDATE SET n=n+excluded.n",
                        (bucket, fields[0], b"".join(fields), delta),
                    )
            db.execute(
                "CREATE TABLE cells(bucket,k,col,v,n,PRIMARY KEY(bucket,k,col,v)) WITHOUT ROWID"
            )
            report = {}
            for bucket, key, raw, n in db.execute(
                "SELECT * FROM counts WHERE n<>0 ORDER BY bucket,k,row"
            ):
                item = report.setdefault(
                    bucket, {"missing": 0, "extra": 0, "columns": set()}
                )
                item["missing" if n > 0 else "extra"] += abs(n)
                # Column frequencies help locate field swaps without logging values.
                pos = 0
                for name, kind in schema:
                    offset = pos + len(kind) + 2
                    end = offset + 8 + int.from_bytes(raw[offset : offset + 8], "big")
                    db.execute(
                        "INSERT INTO cells VALUES(?,?,?,?,?) ON CONFLICT DO UPDATE SET n=n+excluded.n",
                        (bucket, key, name, raw[pos:end], n),
                    )
                    pos = end
            for bucket, col in db.execute(
                "SELECT DISTINCT bucket,col FROM cells WHERE n<>0"
            ):
                report[bucket]["columns"].add(col)
            for item in report.values():
                item["columns"] = sorted(item["columns"]) or ["row-combination"]
            return report
        finally:
            db.close()
