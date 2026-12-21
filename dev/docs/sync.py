"""Compute an incremental manual update in a clean, disposable website checkout."""
import json
import os
import re
from pathlib import Path

from check import safe, sections
from generate import pages, services
from manual import BLOB, DOCS, PAGES, ROOT, WEBSITE, documents, git, revision, source

ALLOWED = re.compile(r"docs/(?:[a-z0-9_-]+/)*[a-z0-9_-]+\.md")


def plan(sha):
    revision(sha)
    if not os.environ.get("DT_WEBSITE") or WEBSITE == ROOT:
        raise ValueError("select a separate website checkout with DT_WEBSITE")
    if git(WEBSITE, "status", "--porcelain"):
        raise ValueError("website must be clean")
    if git(ROOT, "status", "--porcelain", "--", "api", "connectors", "examples", "dev/release/plugins.md"):
        raise ValueError("commit the product inputs first")
    if git(ROOT, "rev-parse", "HEAD") != sha:
        raise ValueError("wrong product revision")
    if (WEBSITE / "versions.json").is_symlink() or DOCS.is_symlink():
        raise ValueError("unexpected symlink")
    paths = list(documents())
    registered = set(services())
    if {p.stem for p in paths if p.parent == PAGES} != registered | {"index", "jdbc"}:
        raise ValueError("update SPI pages before syncing")
    changes = {}
    for path, text in pages().items():
        if path == ROOT / "README.md":
            if text != path.read_text():
                raise ValueError("regenerate and commit product README first")
            continue
        if text == path.read_text():
            continue
        name = path.relative_to(WEBSITE).as_posix()
        if not ALLOWED.fullmatch(name) or path.resolve() != path:
            raise ValueError(name)
        safe(text)
        if path.parent == PAGES and path.stem in registered:
            sections(path.stem, text)
        changes[name] = text.replace("](" + BLOB + source(path) + "/", "](" + BLOB + sha + "/")
    if changes:
        data = json.loads((WEBSITE / "versions.json").read_text())
        main, = [v for v in data["versions"] if v["id"] == "main"]
        main["pageRevisions"] = {
            p.relative_to(DOCS).as_posix(): source(p) for p in paths
            if p.relative_to(WEBSITE).as_posix() not in changes and source(p) != sha
        }
        main["revision"] = sha
        changes["versions.json"] = json.dumps(data, ensure_ascii=False, indent=2) + "\n"
    return changes


def apply(changes):
    for name, text in changes.items():
        (WEBSITE / name).write_text(text)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--payload", type=Path, help="export for the separate draft job instead of writing pages")
    args = parser.parse_args()
    sha = git(ROOT, "rev-parse", "HEAD")
    changes = plan(sha)
    if args.payload:
        args.payload.write_text(json.dumps({"base": git(WEBSITE, "rev-parse", "HEAD"),
                                           "product": sha, "files": changes}))
    else:
        apply(changes)
    print("changed", sorted(changes))
