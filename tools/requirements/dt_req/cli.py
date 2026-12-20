"""CLI entrypoint. Non-zero exits distinguish invalid data from unmet gates."""

import argparse
import json
import subprocess
from pathlib import Path

import yaml

from . import commits, tasks
from .catalog import FOLDERS, REQ, TYPES, Catalog, require
from .reports import changed, generate, trace
from .status import Assessment


def parser():
    p = argparse.ArgumentParser(prog="dt-req")
    sub = p.add_subparsers(dest="cmd", required=True)
    for cmd in [
        "commit-check",
        "progress",
        "task",
        "validate",
        "list",
        "show",
        "ready",
        "next",
        "verify",
        "coverage",
        "trace",
        "impact",
        "release-check",
        "generate",
        "new",
    ]:
        arg = sub.add_parser(cmd)
        arg.add_argument(
            "--format",
            choices=["json", "text"] + (["md", "csv"] if cmd == "generate" else []),
            default="md" if cmd == "generate" else "text",
        )
        if cmd in ("show", "trace", "ready", "verify"):
            arg.add_argument("id")
        if cmd in ("list", "next", "coverage", "generate"):
            arg.add_argument("--version")
        if cmd in ("list", "next"):
            arg.add_argument("--milestone")
            arg.add_argument("--domain")
        if cmd == "list":
            arg.add_argument("--status")
            arg.add_argument("--type")
        if cmd == "impact":
            group = arg.add_mutually_exclusive_group(required=True)
            group.add_argument("id", nargs="?")
            group.add_argument("--changed", action="store_true")
        if cmd == "release-check":
            arg.add_argument("version")
        if cmd == "generate":
            arg.add_argument(
                "report",
                choices=[
                    "index",
                    "matrix",
                    "roadmap",
                    "coverage",
                    "report",
                    "all",
                    "decisions",
                    "packages",
                    "baseline",
                ],
            )
        if cmd == "validate":
            arg.add_argument("--quality", action="store_true")
        if cmd == "commit-check":
            group = arg.add_mutually_exclusive_group(required=True)
            group.add_argument("--staged", action="store_true")
            group.add_argument("--message-file", type=Path)
            group.add_argument("--range")
        if cmd == "progress":
            arg.add_argument("--milestone", required=True)
        if cmd == "task":
            arg.add_argument("action", choices=[*tasks.TRANSITIONS, "block", "unblock"])
            arg.add_argument("id")
            for key in ("reason", "commit", "report", "expected", "actual"):
                arg.add_argument("--" + key)
        if cmd == "new":
            arg.add_argument(
                "kind",
                choices=["fr", "nfr", "tr", "design", "task", "test", "bug", "change"],
            )
            arg.add_argument("--domain")
            arg.add_argument("--title")
            arg.add_argument("--requirement")
            arg.add_argument("--source", action="append")
            arg.add_argument("--version")
            arg.add_argument("--work-package")
    return p


def create(c, args):
    prefix = {"design": "TDS", "test": "TC", "change": "CR"}.get(
        args.kind, args.kind.upper()
    )
    typ = TYPES[prefix]
    parent = c.objects.get(args.requirement)
    require(
        not args.requirement or parent and parent["type"] in REQ, "必须指定存在的需求"
    )
    domain = args.domain or (parent and parent["domain"])
    require(domain in c.domains, "需要登记过的 --domain 或 --requirement")
    require(typ in REQ or parent, "此类型需要 --requirement")
    version = args.version or (parent and parent.get("targetVersion"))
    require(not version or version in c.releases, "版本未登记")
    stem = f"{prefix}-{domain}-"
    seq = (
        max([int(i.split("-")[-1]) for i in c.objects if i.startswith(stem)], default=0)
        + 1
    )
    ident = stem + f"{seq:03}"
    title = args.title or (parent and parent["title"]) or ident
    require(title.strip() and "\n" not in title, "标题格式错误")
    obj = {
        "schemaVersion": "1.0",
        "id": ident,
        "type": typ,
        "title": title,
        "domain": domain,
        "revision": 1,
    }
    if version:
        obj["targetVersion"] = version
    if typ in REQ:
        refs = args.source or ["PROPOSAL"]
        require(
            all(
                k in c.sources or c.objects.get(k, {}).get("type") in ("bug", "change")
                for k in refs
            ),
            "来源未登记",
        )
        obj.update(
            feature="FEAT-" + domain,
            approvalStatus="DRAFT",
            priority="P2",
            origin="NEW",
            sources=refs,
        )
    else:
        obj["status"] = "DRAFT"
        key = args.requirement
        if typ == "design":
            obj.update(requirements=[key])
        elif typ == "task":
            obj.update(
                status="TODO",
                size="M",
                requirements=[key],
                designs=c.children(key, "design"),
                criteria=c.children(key, "criterion"),
                dependsOn=[],
            )
            if args.work_package:
                require(args.work_package in c.milestones["packages"], "未知工作包")
                obj.update(
                    workPackage=args.work_package,
                    milestone=args.work_package.split(".")[0],
                )
        elif typ == "bug":
            obj.update(status="OPEN", severity="MEDIUM", affectedRequirements=[key])
        elif typ == "change":
            obj.update(level="L2", affects=[key])
        elif typ == "test":
            ac = c.children(key, "criterion")
            require(ac, "先定义需求 AC")
            obj.update(
                verifies=ac[:1],
                method=c.objects[ac[0]]["verification"][0],
                environments=c.objects[ac[0]]["environments"],
            )
    c.check("requirement" if typ in REQ else typ, obj)
    dest = FOLDERS.get(typ, "requirements/" + typ)
    part = c.domains[domain]["path"]
    if typ == "task":
        part = (version or "backlog") + "/" + obj.get("milestone", "unassigned")
    path = c.specs / dest / part / (ident + ".md")
    body = (c.specs / "templates" / (typ + ".md")).read_text().replace("{{id}}", ident)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x") as f:
        f.write(
            "---\n"
            + yaml.safe_dump(obj, allow_unicode=True, sort_keys=False)
            + "---\n\n# "
            + ident
            + " · "
            + title
            + "\n\n"
            + body
        )
    return str(path.relative_to(c.root))


def command(c, args):
    a = Assessment(c)
    cmd = args.cmd
    if c.errors:
        return 2, {"errors": c.errors}
    if getattr(args, "version", None):
        require(args.version in c.releases, "未知版本")
    if cmd == "progress":
        return 0, tasks.progress(c, args.milestone)
    if cmd == "task":
        return 0, tasks.update(c, args)
    if cmd == "new":
        return 0, create(c, args)
    if cmd == "validate":
        errors = []
        if args.quality:
            for k, x in c.objects.items():
                if x["type"] == "task" and x["status"] in (
                    "READY",
                    "IN_PROGRESS",
                    "IN_REVIEW",
                    "DONE",
                ):
                    errors.extend(k + " " + gap for gap in a.task_gaps(k, quality=True))
                    if x["status"] == "DONE" and not a.done(k):
                        errors.append(k + " 缺少完成记录")
                if x.get("approvalStatus") == "APPROVED":
                    errors.extend(k + " " + gap for gap in a.req_gaps(k))
        return (2 if errors else 0), {
            "deferred": sorted(k for k in c.objects if a.deferred(k)),
            "objects": len(c.objects),
            "evidence": len(c.evidence),
            "errors": errors,
        }
    if cmd == "trace":
        return 0, trace(c, args.id)
    if cmd == "impact":
        return 0, changed(c) if args.changed else trace(c, args.id, True)
    if cmd in ("ready", "show", "verify"):
        key = args.id
        if cmd == "verify" and key in c.sources:
            results = [a.assess(i) for i in a.ids() if key in c.objects[i]["sources"]]
            return (0 if results and all(not r["blockers"] for r in results) else 3), {
                "source": key,
                "requirements": results,
            }
        if cmd == "show" and key in c.sources:
            return 0, c.sources[key]
        require(key in c.objects, f"未知规格 {key}，使用 trace 查看来源或工作包")
        obj = c.objects[key]
        if cmd == "show":
            return 0, {
                "metadata": obj,
                "path": c.paths[key],
                "body": c.bodies.get(key, c.bodies.get(obj.get("parent"))),
                "incoming": sorted(c.back[key]),
            }
        if cmd == "ready":
            require(obj["type"] in (*REQ, "task"), "仅支持需求或任务")
            gaps = a.task_gaps(key) if obj["type"] == "task" else a.req_gaps(key)
            return (3 if gaps else 0), {"id": key, "ready": not gaps, "gaps": gaps}
        info = a.assess(key)
        return (3 if info["blockers"] else 0), info
    if cmd == "coverage":
        return 0, a.coverage(args.version)
    if cmd == "release-check":
        result = a.release(args.version)
        return (3 if result["blockers"] else 0), result
    if cmd == "generate":
        if args.report == "baseline":
            require(args.version, "基线需要 --version")
            dest = c.specs / "generated" / ("baseline-" + args.version + ".json")
            dest.parent.mkdir(exist_ok=True)
            dest.write_text(json.dumps(c.baseline(args.version), indent=2) + "\n")
            return 0, str(dest.relative_to(c.root))
        return 0, generate(
            a, args.report, args.version, "md" if args.format == "text" else args.format
        )
    items = []
    for key, obj in sorted(c.objects.items()):
        if (
            args.version
            and obj.get("targetVersion") != args.version
            or args.domain
            and obj["domain"] != args.domain
            or args.milestone
            and obj.get("milestone") != args.milestone
        ):
            continue
        if cmd == "next":
            if (
                obj["type"] != "task"
                or obj["status"] not in ("TODO", "READY")
                or a.task_gaps(key)
            ):
                continue
        elif args.type and args.type not in (obj["type"], key.split("-")[0]):
            continue
        status = (
            a.assess(key)["status"]
            if obj["type"] in REQ
            else obj.get("status", "EMBEDDED")
        )
        if (
            cmd == "list"
            and args.status
            and args.status not in (status, obj.get("approvalStatus"))
        ):
            continue
        items.append(
            {
                "id": key,
                "title": obj["title"],
                "status": status,
                "approval": obj.get("approvalStatus"),
            }
        )
    return 0, items


def main():
    args = parser().parse_args()
    try:
        code, result = (
            (0, commits.run(args))
            if args.cmd == "commit-check"
            else command(Catalog(Path.cwd()), args)
        )
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        yaml.YAMLError,
        subprocess.CalledProcessError,
    ) as exc:
        code, result = 2, {"error": str(exc)}
    if args.format == "json":
        print(json.dumps(result, ensure_ascii=False, indent=2))
    elif isinstance(result, str):
        print(result)
    else:
        print(
            yaml.safe_dump(
                result, sort_keys=False, allow_unicode=True, width=120
            ).strip()
        )
    return code
