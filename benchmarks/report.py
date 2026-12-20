"""Summarize only validated samples. Compare repeated warm runs within one configuration."""

import argparse
import hashlib
import json
import re
from pathlib import Path


def compare(current, previous=None, reason=""):
    if previous is None:
        return "FIRST_BASELINE"
    if previous["config"] != current["config"]:
        raise ValueError("incomparable configuration or inputs")
    for name in ("narrow", "skewed"):
        old = previous[name][1:]
        new = current[name][1:]
        if len(old) != 3 or len(new) != 3:
            raise ValueError("incomplete warm samples")
        if all(b["rows_s"] < 0.9 * a["rows_s"] for a, b in zip(old, new, strict=True)):
            if not reason.strip():
                raise ValueError(f"{name} regression >10% requires investigation")
            return "INVESTIGATE"
    return "NO_STABLE_REGRESSION"


def fixture_digest(seed, wide):
    """Canonical lines, also verified by the Spark all-row predicate and unique ID range."""
    digest = hashlib.sha256()
    for i in range(1, 1000001):
        key = 1 if wide and i % 10 else i
        body = hashlib.md5(str(i + seed).encode(), usedforsecurity=False).hexdigest()
        digest.update(f"{i},{key},{body * (8 if wide else 1)}\n".encode())
    return digest.hexdigest()


def summarize(folder):
    lines = (folder / "results.txt").read_text().splitlines()
    if len(lines) != 11:
        raise ValueError("incomplete run")
    _, _, spark, jdk, seed = lines[0].split()
    _, kind, elapsed, manifest = lines[1].split(" ", 3)
    if (
        kind != "files"
        or not manifest.endswith(" damaged=REJECTED")
        or manifest.count(".bin=") != 32
    ):
        raise ValueError("invalid file run")
    _, kind, write_ns, before, after = lines[2].split()
    if (
        kind != "overwrite"
        or not before.startswith("10000/1/10000/")
        or not after.startswith("20000/10001/30000/")
    ):
        raise ValueError("invalid overwrite")
    config = {
        "spark": spark,
        "jdk": jdk,
        "seed": seed,
        "input_sha256": {
            name: fixture_digest(int(seed), name == "skewed")
            for name in ("narrow", "skewed")
        },
        "postgres": "16",
        "cpu": 2,
        "postgresMemory": "2g",
        "master": "local[2]",
        "heap": "2g",
        "partitions": 4,
        "guarantee": "static source, truncate overwrite",
        "files_sha256": hashlib.sha256(manifest.encode()).hexdigest(),
        "before": before,
        "after": after,
    }
    result = {
        "config": config,
        "files_ns": int(elapsed),
        "overwrite_ns": int(write_ns),
        "negative": "REJECTED",
        "narrow": [],
        "skewed": [],
    }
    for line in lines[3:]:
        _, name, run, planning, total, p95, rows, payload, check = line.split()
        if name not in ("narrow", "skewed") or int(run) != len(result[name]):
            raise ValueError(line)
        size = 32 if name == "narrow" else 256
        if check != f"[1000000,1000000,1,1000000,{size * 1000000},0]":
            raise ValueError(check)
        result[name].append(
            {
                "cache": "first" if run == "0" else "warm",
                "planning_ns": int(planning),
                "total_ns": int(total),
                "task_p95_ms": int(p95),
                "rows_s": float(rows),
                "payload_bytes_s": float(payload),
                "check": check,
            }
        )
    live = set()
    peak = 0
    sql = []
    with (folder / "postgres.log").open() as log:
        for line in log:
            pid = re.search(r"\[(\d+)\]", line)
            if not pid:
                continue
            if "connection authorized: user=postgres database=postgres" in line:
                live.add(pid[1])
                peak = max(peak, len(live))
            if "disconnection:" in line:
                live.discard(pid[1])
            if (
                "max_value" in line
                and "min_value" in line
                and "duration:" in line
                and "execute " in line
            ):
                sql.append(line.split("duration: ")[1].strip())
    if (
        len(sql) != 8
        or not 1 <= peak <= 5
        or any(len(result[n]) != 4 for n in ("narrow", "skewed"))
    ):
        raise ValueError((sql, peak))
    result.update(peak_connections=peak, statistics_sql=sql)
    return result


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("folder", type=Path)
    p.add_argument("--previous", type=Path)
    p.add_argument("--reason", default="")
    args = p.parse_args()
    report = summarize(args.folder)
    prior = json.loads(args.previous.read_text()) if args.previous else None
    report.update(status=compare(report, prior, args.reason), reason=args.reason)
    print(json.dumps(report, indent=2))
    if report["status"] == "INVESTIGATE":
        raise SystemExit(2)
