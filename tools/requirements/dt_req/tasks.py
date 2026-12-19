"""Explicit task transitions and report checks. Git records persisted changes."""

from collections import Counter
from pathlib import Path
from tempfile import NamedTemporaryFile

import yaml

from .catalog import require
from .commits import check_completion, resolve
from .status import Assessment

TRANSITIONS = {
    "ready": ({"TODO"}, "READY"),
    "start": ({"TODO", "READY"}, "IN_PROGRESS"),
    "review": ({"IN_PROGRESS"}, "IN_REVIEW"),
    "rework": ({"IN_REVIEW"}, "IN_PROGRESS"),
    "complete": ({"IN_REVIEW"}, "DONE"),
}


def progress(c, stage):
    require(stage in c.milestones["stages"], "无效阶段")
    tasks = [
        x
        for x in c.objects.values()
        if x["type"] == "task" and x.get("milestone") == stage
    ]
    return {
        "milestone": stage,
        "total": len(tasks),
        "states": dict(Counter(t["status"] for t in tasks)),
        "blocked": {t["id"]: t["blockReason"] for t in tasks if t.get("blocked")},
    }


def completion(c, task, args):
    require(
        all([args.commit, args.report, args.expected, args.actual]),
        "完成需要 commit、report、expected、actual",
    )
    sha = resolve(args.commit)
    path = (c.root / args.report).resolve()
    record = {
        "commit": sha,
        "report": str(path.relative_to(c.root.resolve())),
        "expected": args.expected,
        "actual": args.actual,
    }
    check_completion(c, {**task, "completion": record}, "HEAD")
    return record


def update(c, args):
    key = args.id
    require(c.objects.get(key, {}).get("type") == "task", "未知任务")
    task = c.objects[key].copy()
    before = task["status"]
    require(before not in ("CANCELLED", "DONE"), "任务已终结")
    if args.action == "block":
        require(
            args.reason and args.reason.strip() and not task.get("blocked"),
            "需要阻断原因且不能重复阻断",
        )
        task.update(blocked=True, blockReason=args.reason)
    elif args.action == "unblock":
        require(task.get("blocked"), "任务未阻断")
        task.pop("blocked")
        task.pop("blockReason")
    else:
        allowed, status = TRANSITIONS[args.action]
        require(before in allowed, f"{before} 不能执行 {args.action}")
        gaps = Assessment(c).task_gaps(key)
        require(not gaps, ", ".join(gaps))
        if args.action == "complete":
            task["completion"] = completion(c, task, args)
        task["status"] = status
    c.check("task", task)
    path = c.root / c.paths[key]
    content = (
        "---\n"
        + yaml.safe_dump(task, sort_keys=False, allow_unicode=True, width=120)
        + "---\n"
        + c.bodies[key]
    )
    with NamedTemporaryFile("w", dir=path.parent, delete=False) as f:
        f.write(content)
    temp = Path(f.name)
    try:
        temp.chmod(path.stat().st_mode & 0o777)
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)
    return {
        "task": key,
        "from": before,
        "to": task["status"],
        "blocked": task.get("blocked", False),
    }
