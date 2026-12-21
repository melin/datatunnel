"""Plan a PR from the full Git diff and verify a complete set of job results."""

import os
import subprocess
import sys


def plan(event, paths):
    if (
        event == "pull_request"
        and paths
        and all(
            p == b"README.md"
            or (
                p.startswith(b"docs/")
                and p.endswith(b".md")
                and not p.startswith((b"docs/examples/", b"docs/sql/", b"docs/connectors/"))
            )
            for p in paths
        )
    ):
        return "docs"
    return "full"


def passed(mode, trace, spark, candidate, matrix, collected):
    if trace != "success":
        return False
    if mode == "docs":
        return (spark, candidate, matrix, collected) == ("skipped", "skipped", "", "")
    return mode == "full" and (spark, candidate, matrix, collected) == (
        "success",
        "success",
        "success",
        "success",
    )


if __name__ == "__main__":
    if sys.argv[1:] == ["plan"]:
        paths = []
        if os.environ["GITHUB_EVENT_NAME"] == "pull_request":
            paths = subprocess.check_output(
                [
                    "git",
                    "diff",
                    "--no-renames",
                    "--name-only",
                    "-z",
                    os.environ["BASE"] + "...HEAD",
                    "--",
                ]
            ).split(b"\0")[:-1]
        print("mode=" + plan(os.environ["GITHUB_EVENT_NAME"], paths))
    elif sys.argv[1:] == ["check"]:
        results = [
            os.environ[k]
            for k in ("MODE", "TRACE", "SPARK", "CANDIDATE", "MATRIX", "COLLECTED")
        ]
        print("plan, trace, spark, candidate, matrix, collect", results)
        sys.exit(0 if passed(*results) else 1)
    else:
        sys.exit("expected plan or check")
