"""Read the development manual from a separate, revision-locked checkout."""
import json
import os
from pathlib import Path
import re
import subprocess

from extract import ROOT

WEBSITE = Path(os.environ.get("DT_WEBSITE", ROOT.parent / "datatunnel-website")).resolve()
DOCS = WEBSITE / "docs"
PAGES = DOCS / "connectors"
SITE = "https://melin.github.io/datatunnel-website/main/"
BLOB = "https://github.com/melin/datatunnel/blob/"


def revision(value):
    if not re.fullmatch("[0-9a-f]{40}", value):
        raise ValueError("expected a full lowercase commit SHA")
    return value


def locked():
    return revision((ROOT / "dev/docs/manual.lock").read_text().strip())


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()


def source(page=None):
    manifest = json.loads((WEBSITE / "versions.json").read_text())
    if manifest["base"] != "/datatunnel-website/":
        raise ValueError("unexpected manual base path")
    current, = [item for item in manifest["versions"] if item["id"] == "main"]
    if page is not None and page.is_relative_to(DOCS):
        key = page.relative_to(DOCS).as_posix()
        return revision(current.get("pageRevisions", {}).get(key, current["revision"]))
    return revision(current["revision"])


def checkout():
    if not (WEBSITE / ".git").exists() or git(WEBSITE, "rev-parse", "HEAD") != locked():
        raise ValueError(f"check out datatunnel-website {locked()} at {WEBSITE} or set DT_WEBSITE")
    if git(WEBSITE, "status", "--porcelain", "--", "docs", "versions.json"):
        raise ValueError("commit the website changes and update dev/docs/manual.lock")
    if not (DOCS / "index.md").is_file():
        raise ValueError("missing manual index")


def documents():
    if DOCS.is_symlink() or PAGES.is_symlink():
        raise ValueError("manual directories must not be symbolic links")
    for path in sorted(DOCS.rglob("*.md")):
        if path.relative_to(DOCS).parts[0] in (".vitepress", "public"):
            continue
        if not path.resolve().is_relative_to(DOCS) or path.is_symlink():
            raise ValueError(f"invalid manual path {path}")
        yield path


def site_path(link):
    if not link.startswith(SITE):
        raise ValueError(f"wrong manual version: {link}")
    name = link[len(SITE):]
    if name.endswith("/") or not name:
        name += "index.html"
    if not name.endswith(".html"):
        raise ValueError(f"expected a Pages route: {link}")
    target = (DOCS / (name[:-5] + ".md")).resolve()
    if not target.is_relative_to(DOCS):
        raise ValueError(f"manual path escapes site: {link}")
    return target
