"""Consume data only, from a separate runner. Never execute PR code here."""
import base64
import json
import re
import subprocess
import sys
from pathlib import Path


def api(endpoint, body=None):
    cmd = ["gh", "api", "repos/melin/datatunnel-website/" + endpoint]
    if body is not None:
        cmd.extend(["--input", "-"])
    return json.loads(subprocess.check_output(cmd, input=json.dumps(body) if body else None, text=True))


def validate(files, original, sha):
    paths = set(files) - {"versions.json"}
    if not paths or any(not re.fullmatch(r"docs/(?:[a-z0-9_-]+/)*[a-z0-9_-]+\.md", p)
                        or not isinstance(files[p], str) for p in paths):
        raise ValueError("invalid development page")
    updated = json.loads(files["versions.json"])
    main, = [v for v in updated["versions"] if v["id"] == "main"]
    old, = [v for v in original["versions"] if v["id"] == "main"]
    overrides = main["pageRevisions"]
    for path, revision in overrides.items():
        if ("docs/" + path in paths or
                revision != old.get("pageRevisions", {}).get(path, old["revision"])):
            raise ValueError("invalid source revision")
    old.update(revision=sha, pageRevisions=overrides)
    if original != updated:
        raise ValueError("unexpected manifest change")


def draft(payload, sha):
    if not re.fullmatch("[a-f0-9]{40}", sha) or payload["product"] != sha:
        raise ValueError("wrong product")
    files = payload["files"]
    if not files:
        return "no changes"
    branch = "codex/TR-DOC-011-sync-" + sha
    existing = api(f"pulls?head=melin:{branch}&state=all")
    if existing:
        return existing[0]["html_url"]
    base = api("git/ref/heads/main")["object"]["sha"]
    if base != payload["base"]:
        raise ValueError("website moved, regenerate")
    manifest = api("contents/versions.json?ref=" + base)
    validate(files, json.loads(base64.b64decode(manifest["content"])), sha)
    tree = api("git/commits/" + base)["tree"]["sha"]
    new = api("git/trees", {"base_tree": tree, "tree": [
        {"path": path, "type": "blob", "mode": "100644", "content": content}
        for path, content in files.items()]})["sha"]
    title = "docs(sync): [TR-DOC-011] 同步开发版手册 " + sha[:12]
    message = title + "\n\nRefs: TR-DOC-011\nSource: melin/datatunnel@" + sha
    ref = "refs/heads/" + branch
    matches = api("git/matching-refs/heads/" + branch)
    prior = next((item for item in matches if item["ref"] == ref), None)
    if prior:
        commit = api("git/commits/" + prior["object"]["sha"])
        if commit["tree"]["sha"] != new or [p["sha"] for p in commit["parents"]] != [base]:
            raise ValueError("existing branch differs")
    else:
        commit = api("git/commits", {"message": message, "parents": [base], "tree": new})
        api("git/refs", {"ref": ref, "sha": commit["sha"]})
    return api("pulls", {"head": branch, "base": "main", "title": title,
                         "body": message, "draft": True})["html_url"]


if __name__ == "__main__":
    print(draft(json.loads(Path(sys.argv[1]).read_text()), sys.argv[2]))
