"""Validate the index or a commit using its own specs, never the working copy."""

import re
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from .catalog import REQ, Catalog, require
from .status import Assessment

BASE = "7db6d86a94ae5e8c012183eb4dcb55efd0b8c644"
HEADER = re.compile(
    r"(feat|fix|refactor|perf|test|build|ci|docs|chore|revert|merge)"
    r"\([a-zA-Z0-9._/-]+\): \[((?:FR|TR|NFR)-[A-Z][A-Z0-9]*-\d{3,})\] (?=.*[\u3400-\u9fff]).+"
)


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def resolve(ref):
    return git("rev-parse", "--verify", "--end-of-options", ref + "^{commit}")


@contextmanager
def snapshot(tree):
    # Use blob IDs, avoiding checkout filters, hooks, export-ignore and symlinks.
    files = subprocess.check_output(
        ["git", "ls-tree", "-rz", tree, "--", "specs", "docs/planning"]
    )
    entries = []
    for item in files.split(b"\0"):
        if not item:
            continue
        meta, name = item.split(b"\t", 1)
        mode, _kind, oid = meta.split()
        path = Path(name.decode())
        require(
            mode in (b"100644", b"100755")
            and not path.is_absolute()
            and ".." not in path.parts,
            f"规格快照包含不支持的文件 {path}",
        )
        entries.append((path, oid))
    with tempfile.TemporaryDirectory() as tmp:
        data = subprocess.check_output(
            ["git", "cat-file", "--batch"],
            input=b"".join(oid + b"\n" for _, oid in entries),
        )
        pos = 0
        for path, oid in entries:
            end = data.index(b"\n", pos)
            size = int(data[pos:end].split()[-1])
            dest = Path(tmp) / path
            dest.parent.mkdir(parents=True, exist_ok=True)
            dest.write_bytes(data[end + 1 : end + 1 + size])
            pos = end + size + 2
        cat = Catalog(tmp)
        require(not cat.errors, "\n".join(cat.errors))
        yield cat


def fields(message):
    lines = [s for s in message.splitlines() if not s.startswith("#")]
    match = HEADER.fullmatch(lines[0] if lines else "")
    require(match, "标题格式应为 type(scope): [需求ID] 中文摘要")
    result = {}
    for line in lines[1:]:
        key, sep, value = line.partition(":")
        if sep and key in ("Refs", "Design", "Task", "AC"):
            require(key not in result, f"重复 {key}")
            result[key] = set(re.split(r"[,\s]+", value.strip()))
    kind, primary = match.groups()
    require(primary in result.get("Refs", set()), "Refs 必须包含主需求")
    return kind, result


def validate_message(c, message, paths, parent=None):
    kind, f = fields(message)
    refs = f["Refs"]
    designs, tasks, acs = (f.get(k, set()) for k in ("Design", "Task", "AC"))
    o = c.objects
    missing = {r for r in refs if o.get(r, {}).get("type") not in REQ}
    if missing:
        approved = {
            r
            for k, x in o.items()
            if x["type"] == "change"
            and x["status"] in ("APPROVED", "IMPLEMENTED")
            and c.paths[k] in paths
            for r in x["affects"]
        }
        require(parent and missing <= approved, f"无效需求 {sorted(missing)}")
        with snapshot(parent) as old:
            require(
                all(old.objects.get(r, {}).get("type") in REQ for r in missing),
                "父版本缺少需求",
            )
    for key in designs:
        require(
            o.get(key, {}).get("type") == "design"
            and refs.intersection(o[key]["requirements"]),
            f"设计不匹配 {key}",
        )
    for key in acs:
        require(o.get(key, {}).get("parent") in refs, f"AC 不匹配 {key}")
    implementation = any(
        not (p.startswith(("docs/", "specs/")) or p.endswith(".md")) for p in paths
    )
    if implementation or kind not in ("docs", "merge", "revert", "chore"):
        require(tasks and designs and acs, "实现提交必须包含 Design、Task 和 AC")
    covered = set()
    linked_designs = set()
    linked_acs = set()
    for key in tasks:
        t = o.get(key, {})
        require(
            t.get("type") == "task" and refs.intersection(t["requirements"]),
            f"任务不匹配 {key}",
        )
        covered.update(t["requirements"])
        linked_designs.update(t.get("designs", []))
        linked_acs.update(t.get("criteria", []))
        if implementation:
            gaps = Assessment(c).task_gaps(key)
            require(not gaps, f"{key} 未就绪 {gaps}")
            require(
                set(t["criteria"]) & acs and set(t["designs"]) & designs,
                f"{key} 未关联设计和 AC",
            )
    if implementation:
        require(
            refs <= covered and designs <= linked_designs and acs <= linked_acs,
            "需求、任务、设计与 AC 不一致",
        )
    return f


def check_completion(c, task, parent):
    record = task["completion"]
    sha = record["commit"]
    require(re.fullmatch(r"[a-f0-9]{40}", sha), "完成记录需要完整提交哈希")
    # A completion introduced by a merge can live on a non-first parent.
    parents = [parent] if isinstance(parent, str) else parent
    require(
        any(
            subprocess.run(
                ["git", "merge-base", "--is-ancestor", sha, p], check=False
            ).returncode
            == 0
            for p in parents
        ),
        "实现提交不是当前历史的祖先",
    )
    _, links = fields(git("show", "-s", "--format=%B", sha))
    require(
        task["id"] in links.get("Task", set())
        and set(task["requirements"]) <= links["Refs"]
        and set(task["criteria"]) <= links.get("AC", set())
        and set(task["designs"]) <= links.get("Design", set()),
        "完成记录与实现提交不匹配",
    )
    path = (c.root / record["report"]).resolve()
    require(
        path.is_relative_to(c.root.resolve() / "specs/reports") and path.is_file(),
        "完成报告不存在",
    )
    text = path.read_text()
    require(sha in text and task["id"] in text, "完成报告缺少任务或提交")


def pure_merge(tree, parent, others):
    """Only a two-parent integration with no additional changes qualifies."""
    return (
        len(others) == 1
        and parent != others[0]
        and git("rev-parse", tree + "^{tree}") == git("rev-parse", others[0] + "^{tree}")
        and subprocess.run(
            ["git", "merge-base", "--is-ancestor", parent, others[0]], check=False
        ).returncode == 0
    )


def check_tree(tree, parent, message=None, other_parents=()):
    paths = set(git("diff", "--no-renames", "--name-only", parent, tree).splitlines())
    stats = git(
        "diff", "--numstat", parent, tree, "--", ".", ":(exclude)specs/generated"
    ).splitlines()
    changes = sum(
        int(val) for line in stats for val in line.split("\t")[:2] if val.isdigit()
    )
    if len(paths) > 20 or changes > 800:
        print(
            f"请复核提交范围，涉及 {len(paths)} 个文件，排除生成报告后增删 {changes} 行",
            file=sys.stderr,
        )
    with snapshot(tree) as c:
        for task in c.objects.values():
            if task["type"] == "task" and task["status"] == "DONE":
                check_completion(c, task, [parent, *other_parents])
        if message is not None:
            # Keep validating IDs, ancestors and completion records. Implementation
            # trailers already belong to the original commits checked by --range.
            if fields(message)[0] == "merge" and pure_merge(tree, parent, other_parents):
                paths_for_message = set()
            else:
                paths_for_message = paths
            validate_message(c, message, paths_for_message, parent)
        return len(paths)


def run(args):
    if args.range:
        require(
            args.range.count("..") == 1 and "..." not in args.range, "需要 base..head"
        )
        left, right = map(resolve, args.range.split(".."))
        history = git(
            "rev-list", "--reverse", right, "^" + left, "^" + resolve(BASE)
        ).splitlines()
        for sha in history:
            try:
                parents = git("show", "-s", "--format=%P", sha).split()
                require(parents, "没有可追溯的父提交")
                check_tree(
                    sha, parents[0], git("show", "-s", "--format=%B", sha), parents[1:]
                )
            except ValueError as e:
                raise ValueError(f"{sha} {e}") from e
        return {"checked": len(history)}
    tree = git("write-tree")
    message = args.message_file.read_text() if args.message_file else None
    merge = Path(git("rev-parse", "--git-path", "MERGE_HEAD"))
    heads = (
        [resolve(ref) for ref in merge.read_text().splitlines()]
        if merge.is_file()
        else []
    )
    count = check_tree(tree, resolve("HEAD"), message, heads)
    return {"staged": count}
