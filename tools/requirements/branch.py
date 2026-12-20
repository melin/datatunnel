"""Read-only policy checks. No remote writes or implied authorization."""

import argparse
import json
from pathlib import Path
import re
import subprocess

from dt_req.commits import fields, git, resolve


def require(condition, message):
    if not condition:
        raise ValueError(message)


def cleanup(name, tip, target, *, clean, integrated, green, dependent):
    require(re.fullmatch(r"(codex|fix|hotfix)/[A-Za-z0-9._-]+", name), "非临时分支")
    require(clean and integrated and green and not dependent, "未满足归档清理条件")
    require(
        subprocess.run(["git", "merge-base", "--is-ancestor", tip, target]).returncode
        == 0,
        "含独有提交",
    )
    return {"branch": name, "expectedTip": tip, "target": target}


def backport(source, picked):
    origin = fields(git("show", "-s", "--format=%B", source))[1]
    message = git("show", "-s", "--format=%B", picked)
    require(
        f"(cherry picked from commit {source})" in message.splitlines(), "缺少原提交"
    )
    require(origin["Refs"] <= fields(message)[1]["Refs"], "遗漏原需求")
    for sha in (source, picked):
        require(
            len(git("show", "-s", "--format=%P", sha).split()) == 1,
            "回移仅允许单亲修复",
        )


def support(current, major):
    require(current >= major >= 5, "历史版本须单独登记")
    return ("Active", "Maintenance", "Security Only", "EOL")[min(3, current - major)]


def tag_check(version, tag, *, annotated, existing):
    require(
        re.fullmatch(r"(?:0|[1-9]\d*)(?:\.(?:0|[1-9]\d*)){2}", version),
        "需要正式产品版本",
    )
    require(
        re.fullmatch("tag-" + re.escape(version) + r"(-(alpha|beta|rc)[1-9]\d*)?", tag),
        "标签与版本不符",
    )
    require(annotated and not existing, "禁止轻量标签或复用标签")


def promotion(version, rc, ga):
    tag_check(version, "tag-" + version, annotated=True, existing=False)
    require(
        rc == ga and re.fullmatch("[a-f0-9]{40}", rc["commit"]), "候选提交或锁已改变"
    )
    require(set(rc["artifacts"]) == {"3.5", "4.1"}, "需要两条构建线")
    for item in rc["artifacts"].values():
        require(
            set(item) == {"index", "buildLog"}
            and all(re.fullmatch("[a-f0-9]{64}", v) for v in item.values()),
            "摘要缺失",
        )


def load_build(path, version):
    import sys

    sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dev/release"))
    from collect import collect

    lock = json.loads((path / "lock.json").read_text())
    for line in ("3.5", "4.1"):
        manifest = json.loads((path / line / "dist/release.json").read_text())
        require(manifest["version"] == version, "实际版本与声明不符")
    require(lock == collect(path, lock["commit"]), "构件复验失败")
    return lock


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    sub = cli.add_subparsers(dest="cmd", required=True)
    clean = sub.add_parser("cleanup")
    clean.add_argument("branch")
    clean.add_argument("target", help="已核实的目标提交")
    clean.add_argument(
        "--integrated", action="store_true", help="已核实 PR 合并或汇总归档"
    )
    clean.add_argument(
        "--green", action="store_true", help="已核实目标提交检查全部通过"
    )
    clean.add_argument("--no-dependents", action="store_true", help="已核实无依赖 PR")
    pick = sub.add_parser("backport")
    pick.add_argument("source")
    pick.add_argument("picked")
    tag = sub.add_parser("tag")
    tag.add_argument("version")
    tag.add_argument("name")
    tag.add_argument("--annotated", action="store_true")
    promote = sub.add_parser("promote")
    promote.add_argument("version")
    promote.add_argument("rc", type=Path)
    promote.add_argument("ga", type=Path)
    args = cli.parse_args()
    if args.cmd == "cleanup":
        ref = "refs/heads/" + args.branch
        require(
            "branch " + ref not in git("worktree", "list", "--porcelain").splitlines(),
            "分支仍检出",
        )
        print(
            json.dumps(
                cleanup(
                    args.branch,
                    resolve(ref),
                    resolve(args.target),
                    clean=not git("status", "--porcelain"),
                    integrated=args.integrated,
                    green=args.green,
                    dependent=not args.no_dependents,
                )
            )
        )
    elif args.cmd == "backport":
        backport(resolve(args.source), resolve(args.picked))
    elif args.cmd == "tag":
        tag_check(
            args.version,
            args.name,
            annotated=args.annotated,
            existing=args.name in git("tag", "--list").splitlines(),
        )
    else:
        promotion(
            args.version,
            load_build(args.rc, args.version),
            load_build(args.ga, args.version),
        )


if __name__ == "__main__":
    main()
