"""Refuse native SQL differences. No migration exceptions have been approved."""
import difflib
from pathlib import Path
import sys


CASES = ["select", "with", "create", "insert", "overwrite", "drop", "invalid"]


def compare(native, extended):
    baseline = native.splitlines()
    if [row.split("\t")[0] for row in baseline] != CASES:
        raise ValueError("incomplete native corpus")
    diff = list(difflib.unified_diff(
        baseline, extended.splitlines(), "native", "extended", lineterm=""
    ))
    if diff:
        raise ValueError("unapproved native SQL differences\n" + "\n".join(diff))


if __name__ == "__main__":
    left, right = sys.argv[1:]
    compare(Path(left).read_text(), Path(right).read_text())
    print(f"native SQL cases={len(CASES)} differences=0")
