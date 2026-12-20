"""Compare adjacent control/candidate runs in both orders, retaining every alert."""
import argparse
import json
import re
from pathlib import Path
from statistics import median

from report import compare, summarize


def cpu(folder, phase):
    values = {}
    for line in (folder / f"cpu-{phase}.txt").read_text().splitlines():
        name, value = line.split()
        values[name] = int(value)
    return values


def diagnostics(folder):
    start, end = cpu(folder, "before"), cpu(folder, "after")
    delta = {k: end[k] - start[k] for k in ("usage_usec", "nr_throttled", "throttled_usec")}
    if min(delta.values()) < 0:
        raise ValueError("CPU counter reset")
    log = (folder / "gc.log").read_text()
    pauses = [float(x) for x in re.findall(r"Pause [^\n]*? ([0-9.]+)ms$", log, re.M)]
    if not pauses:
        raise ValueError("missing GC pause samples")
    return dict(postgres_cpu=delta, pauses=len(pauses), pause_ms=round(sum(pauses), 3))


def pairs(root):
    result = []
    for n in range(1, 5):
        a, b = root / f"A{n}", root / f"B{n}"
        old, new = summarize(a), summarize(b)
        state = compare(new, old, "Inspect the paired runs and resource measurements")
        tables = {}
        for table in ("narrow", "skewed"):
            control = [r["rows_s"] for r in old[table][1:]]
            candidate = [r["rows_s"] for r in new[table][1:]]
            tables[table] = dict(
                control=control, candidate=candidate,
                median_change_pct=round(100 * (median(candidate) / median(control) - 1), 2),
                ratios=[round(y / x, 5) for x, y in zip(control, candidate, strict=True)],
            )
        result.append(dict(pair=n, state=state, tables=tables,
                           control=diagnostics(a), candidate=diagnostics(b)))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    results = pairs(parser.parse_args().folder)
    print(json.dumps(results, indent=2))
    if any(r["state"] == "INVESTIGATE" for r in results):
        raise SystemExit(2)
