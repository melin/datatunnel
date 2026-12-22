"""Build reports from forward declarations. No edits to authoritative objects."""

import csv
import io
import json
import os
from subprocess import check_output

from .catalog import REQ, require


def nodes(c):
    return (
        set(c.objects) | set(c.sources) | set(c.edges) | set(c.back) | set(c.evidence)
    )


def trace(c, ident, impact=False):
    require(ident in nodes(c), "未知编号 " + ident)

    # Never expand a sibling through a shared source (Q, package, feature).
    def walk(seed, graph):
        seen = set()
        todo = list(seed)
        while todo:
            key = todo.pop()
            if key not in seen:
                seen.add(key)
                todo.extend(graph.get(key, ()))
        return seen

    found = walk([ident], c.back)
    if not impact:
        found |= walk([ident], c.edges)
        # Task → acceptance → tests, and design → requirements → evidence.
        for key in list(found):
            if c.objects.get(key, {}).get("type") in REQ:
                found |= walk([key], c.back)
            if c.objects.get(key, {}).get("type") == "criterion":
                found |= walk([key], c.back)
        found |= {k for i in found for k in c.edges.get(i, ())}
    return {
        k: {
            "title": c.objects.get(k, c.sources.get(k, {})).get("title", k),
            "path": c.paths.get(k, c.sources.get(k, {}).get("reference")),
            "references": sorted(c.edges.get(k, set()) & found),
        }
        for k in sorted(found)
    }


def changed(c):
    def git(*args):
        return set(
            filter(
                None,
                check_output(["git", *args, "-z"], cwd=c.root).decode().split("\0"),
            )
        )

    files = git("diff", "--name-only", "HEAD") | git(
        "ls-files", "--others", "--exclude-standard"
    )

    def matches(o):
        return any(
            f == p or f.startswith(p.rstrip("/") + "/")
            for f in files
            for p in o.get("components", []) + o.get("references", [])
        )

    seeds = {i for i, o in c.objects.items() if c.paths[i] in files or matches(o)}
    seeds.update(
        k for k, v in c.sources.items() if v["reference"].split("#")[0] in files
    )
    seeds.update(
        k
        for k, e in c.evidence.items()
        if any(f.endswith("/" + k + ".json") for f in files)
    )
    return {
        "files": sorted(files),
        "direct": sorted(seeds),
        "impact": sorted({v for k in seeds for v in trace(c, k, True)}),
    }


def matrix(a, version):
    c = a.c
    for key in a.ids(version):
        req = c.objects[key]
        designs = c.children(key, "design")
        info = a.assess(key)
        acs = c.children(key, "criterion") or ["—"]
        for ac in acs:
            checks = [x for x in info["checks"] if x["ac"] == ac]
            cases = c.children(ac, "test")
            records = sorted(
                {
                    i
                    for tc in cases
                    for i in c.back[tc]
                    if i in c.evidence and ac in c.evidence[i]["criteria"]
                }
            )
            yield [
                key,
                req.get("targetVersion", "—"),
                " ".join(req["sources"]),
                " ".join(designs),
                " ".join(
                    t for t in a.tasks(key) if ac in c.objects[t].get("criteria", [])
                ),
                ac,
                " ".join(cases),
                " ".join(records),
                f"{sum(x['passed'] for x in checks)}/{len(checks)}"
                if checks
                else "N/A",
                info["status"],
            ]


def generate(a, report, version, fmt):
    c = a.c
    require(not version or version in c.releases, "未知版本")
    out = c.specs / "generated"
    out.mkdir(exist_ok=True)
    jobs = (
        ["index", "matrix", "coverage", "roadmap", "report", "decisions", "packages"]
        if report == "all"
        else [report]
    )
    paths = []

    def link(val):
        if val in c.paths:
            p = os.path.relpath(c.root / c.paths[val], out)
        elif val in c.sources:
            p = "../../" + c.sources[val]["reference"]
        else:
            return val
        return f"[{val}]({p})"

    for name in jobs:
        title, headers, rows = "", [], []
        if name == "matrix":
            title = "需求追溯矩阵"
            headers = [
                "需求",
                "版本",
                "来源",
                "设计",
                "关联任务",
                "AC",
                "测试",
                "历史证据",
                "有效通过",
                "交付状态",
            ]
            rows = list(matrix(a, version))
        elif name == "index":
            title = "需求索引"
            headers = ["需求", "标题", "版本", "来源类型", "审批状态", "交付状态"]
            rows = [
                [
                    k,
                    c.objects[k]["title"],
                    c.objects[k].get("targetVersion", "—"),
                    c.objects[k]["origin"],
                    c.objects[k]["approvalStatus"],
                    a.assess(k)["status"],
                ]
                for k in a.ids(version)
            ]
        elif name == "roadmap":
            title = "版本计划"
            headers = ["版本", "需求数", "满足就绪", "已验证"]
            for v in sorted(c.releases):
                if not version or v == version:
                    metrics = a.coverage(v)
                    rows.append(
                        [
                            v,
                            len(a.ids(v)),
                            metrics["ready"]["done"],
                            metrics["verified"]["done"],
                        ]
                    )
        elif name == "decisions":
            title = "历史决策、风险和场景"
            headers = ["来源", "分类", "原文摘要", "关联需求"]
            for k, o in c.sources.items():
                targets = sorted(c.back[k] & set(a.ids(version)))
                rows.append(
                    [k, o["kind"], o["title"], " ".join(targets) or "保留原约束或决策"]
                )
        elif name == "packages":
            title = "工作包与任务"
            headers = ["工作包", "描述", "任务"]
            rows = [
                [
                    k,
                    v,
                    " ".join(
                        t
                        for t in c.children(k, "task")
                        if not version or c.objects[t].get("targetVersion") == version
                    ),
                ]
                for k, v in c.milestones["packages"].items()
            ]
        elif name == "coverage":
            title = "规格和验证覆盖率"
            headers = ["指标", "已满足", "总数", "百分比"]
            rows = [
                [
                    k,
                    m["done"],
                    m["total"],
                    m["percent"] if m["percent"] is not None else "N/A",
                ]
                for k, m in a.coverage(version).items()
            ]
        elif name == "report":
            title = "发布准备度"
            headers = ["版本", "状态", "需求或发行项", "阻断项"]
            for v in [version] if version else sorted(c.releases):
                result = a.release(v)
                if not result["blockers"]:
                    rows.append([v, "READY", "—", "—"])
                for key in a.ids(v):
                    gaps = a.assess(key)["blockers"]
                    if gaps:
                        rows.append([v, "BLOCKED", key, "、".join(gaps)])
                for gap in result["blockers"]:
                    if gap.split()[0] not in c.objects:
                        rows.append([v, "BLOCKED", "发行物", gap])
        where = out / (name + ("-" + version if version else "") + "." + fmt)
        if fmt == "json":
            text = json.dumps(
                [dict(zip(headers, row)) for row in rows], ensure_ascii=False, indent=2
            )
        elif fmt == "csv":
            buf = io.StringIO()
            csv.writer(buf, lineterminator="\n").writerows([headers, *rows])
            text = buf.getvalue().rstrip()
        else:

            def cell(val):
                return (
                    " ".join(link(k) for k in str(val).replace("|", r"\|").split())
                    or "—"
                )

            text = f"# {title} · {version or '全部版本'}\n\n[使用说明](../README.md) · 自动生成。用例关联不代表测试通过，历史证据不一定适用于当前构件。\n\n"
            text += "| " + " | ".join(headers) + " |\n|" + "---|" * len(headers)
            for row in rows:
                text += "\n| " + " | ".join(map(cell, row)) + " |"
        where.write_text(text + "\n")
        paths.append(str(where.relative_to(c.root)))
    # Refresh existing per-release coverage alongside the aggregate. Baselines
    # are snapshots and must only be generated by an explicit request.
    if report == "all" and version is None:
        for release in sorted(c.releases):
            if (out / f"coverage-{release}.{fmt}").is_file():
                paths.extend(generate(a, "coverage", release, fmt))
    return paths
