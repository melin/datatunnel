"""Read authoritative specs. Reverse edges are rebuilt, never edited by hand."""

import hashlib
import json
import re
from collections import defaultdict
from datetime import datetime
from graphlib import CycleError, TopologicalSorter
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator, FormatChecker
from markdown_it import MarkdownIt

SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"
REQ = ("functional", "non-functional", "technical")
TYPES = dict(
    zip(
        ["FR", "NFR", "TR", "TDS", "TASK", "TC", "BUG", "CR"],
        (*REQ, "design", "task", "test", "bug", "change"),
    )
)
FOLDERS = {
    "design": "designs",
    "task": "tasks",
    "test": "tests",
    "bug": "bugs",
    "change": "changes",
}
EDGES = (
    "sources",
    "requirements",
    "constraints",
    "relatedTo",
    "dependsOn",
    "designs",
    "criteria",
    "verifies",
    "affectedRequirements",
    "reproducedBy",
    "affects",
)
MARKDOWN = MarkdownIt()


class StrictLoader(getattr(yaml, "CSafeLoader", yaml.SafeLoader)):
    def construct_mapping(self, node, deep=False):
        result = super().construct_mapping(node, deep)
        if len(result) != len(node.value):
            raise ValueError("重复 YAML 键")
        return result


def parse(raw):
    return yaml.load(raw, Loader=StrictLoader)


def require(ok, message):
    if not ok:
        raise ValueError(message)


def unique(pairs):
    obj = dict(pairs)
    require(len(obj) == len(pairs), "重复 JSON 键")
    return obj


def criteria(body):
    """Only real H3 headings and their immediately following YAML fence count."""
    tokens = MARKDOWN.parse(body)
    for n, token in enumerate(tokens):
        if token.type != "heading_open" or token.tag != "h3":
            continue
        text = tokens[n + 1].content
        if not text.startswith("AC-"):
            continue
        ident = text.split()[0]
        fence = tokens[n + 3] if n + 3 < len(tokens) else None
        require(
            fence and fence.type == "fence" and fence.info == "yaml",
            f"{ident} 缺少 YAML",
        )
        paragraphs = []
        for t in tokens[n + 4 :]:
            if t.type == "heading_open" and t.tag in ("h1", "h2", "h3"):
                break
            if t.type == "inline":
                paragraphs.append(t.content)
        for label in ("Given", "When", "Then"):
            require(
                any(re.match(r"\*\*" + label + r"\*\*\s+\S", p) for p in paragraphs),
                f"{ident} 缺少 {label}",
            )
        yield ident, text, parse(fence.content)


class Catalog:
    def __init__(self, root):
        self.root = Path(root)
        self.specs = self.root / "specs"
        self.objects, self.paths, self.bodies = {}, {}, {}
        self.edges, self.back = defaultdict(set), defaultdict(set)
        self.releases, self.evidence = {}, {}
        self.errors = []
        self.validators = {
            p.name.split(".")[0]: Draft202012Validator(
                json.loads(p.read_text()), format_checker=FormatChecker()
            )
            for p in SCHEMAS.glob("*.schema.json")
        }
        self.load()

    def check(self, typ, obj):
        err = next(self.validators[typ].iter_errors(obj), None)
        if err:
            raise ValueError(f"{err.json_path} {err.message}")

    def add(self, ident, obj, path):
        require(ident not in self.objects, f"重复 ID {ident}")
        self.objects[ident] = obj
        self.paths[ident] = str(path.relative_to(self.root))
        if ident.startswith("AC-"):
            self.link(ident, obj["parent"])
        for name in EDGES:
            for dest in obj.get(name, []):
                self.link(ident, dest)
        for key in ("workPackage", "feature"):
            if obj.get(key):
                self.link(ident, obj[key])

    def link(self, start, end):
        self.edges[start].add(end)
        self.back[end].add(start)

    def load(self):
        def registry(name):
            return parse((self.specs / "registry" / (name + ".yaml")).read_text())

        self.domains = registry("domains")
        self.sources = registry("sources")
        self.milestones = registry("milestones")
        self.features = registry("features")
        self.envs = {
            name for group in registry("environments").values() for name in group
        }
        for key, source in self.sources.items():
            filename, number = source["reference"].split("#L")
            lines = (self.root / filename).read_text().splitlines()
            require(
                0 < int(number) <= len(lines)
                and lines[int(number) - 1].startswith("| " + key + " "),
                f"{key} 规划引用已移动，核对 sources.yaml",
            )
        self.sources["PROPOSAL"] = {
            "kind": "提案",
            "title": "未归入既有决策的新提案",
            "reference": "specs/README.md",
        }
        for feature, meta in self.features["features"].items():
            require(meta["epic"] in self.features["epics"], f"{feature} 未知 Epic")
            self.link(feature, meta["epic"])
        for key, stage in self.milestones["stages"].items():
            require(
                all(x in self.milestones["stages"] for x in stage),
                f"{key} 前置阶段未登记",
            )
        for wp in self.milestones["packages"]:
            self.link(wp, wp.split(".")[0])
        for folder in ("requirements", *FOLDERS.values()):
            for path in sorted((self.specs / folder).rglob("*.md")):
                if path.name == "README.md":
                    continue
                try:
                    self.document(path, folder)
                except (ValueError, KeyError, TypeError, yaml.YAMLError) as exc:
                    self.errors.append(f"{path}: {exc}")
        for p in sorted((self.specs / "releases").glob("*/scope.yaml")):
            item = parse(p.read_text())
            self.check("release", item)
            require(item["version"] == p.parent.name, f"版本目录不匹配 {p}")
            require(set(item["artifacts"]) <= self.envs, f"环境未知 {p}")
            self.releases[item["version"]] = item
        if self.errors:
            return
        self.validate_edges()
        for path in sorted((self.specs / "evidence").rglob("*.json")):
            if "local" in path.relative_to(self.specs / "evidence").parts:
                continue
            try:
                self.read_evidence(path)
            except (ValueError, KeyError, TypeError) as exc:
                self.errors.append(f"{path}: {exc}")

    def baseline(self, version):
        require(version in self.releases, "版本未登记")
        result = {}
        for k, obj in sorted(self.objects.items()):
            if obj.get("targetVersion") != version:
                continue
            body = (self.root / self.paths[k]).read_bytes()
            result[k] = {
                "revision": obj["revision"],
                "digest": hashlib.sha256(body).hexdigest(),
            }
        return {"version": version, "objects": result}

    def document(self, path, folder):
        raw = path.read_text()
        require(raw.startswith("---\n"), "缺少 YAML Front Matter")
        header, body = raw[4:].split("\n---\n", 1)
        obj = parse(header)
        typ = obj["type"]
        self.check("requirement" if typ in REQ else typ, obj)
        ident = obj["id"]
        prefix, code, _ = ident.split("-")
        require(
            path.stem == ident and TYPES[prefix] == typ, f"{ident} 类型或文件名不匹配"
        )
        require(code == obj["domain"] and code in self.domains, "未注册或不匹配的领域")
        require(folder == FOLDERS.get(typ, "requirements"), "目录类型不匹配")
        require(body.strip(), "缺少正文")
        self.add(ident, obj, path)
        self.bodies[ident] = body
        if typ in REQ:
            for ac, title, attrs in criteria(body):
                require(re.fullmatch(f"AC-{ident}-[0-9]{{2,}}", ac), f"非法 AC {ac}")
                self.check("criterion", attrs)
                self.add(
                    ac,
                    dict(attrs, id=ac, type="criterion", parent=ident, title=title),
                    path,
                )

    def validate_edges(self):
        stage = self.milestones["stages"]
        packages = self.milestones["packages"]
        for ident, obj in self.objects.items():
            typ = obj["type"]

            def check(ok, why, ident=ident):
                if not ok:
                    self.errors.append(f"{ident}: {why}")

            for key in obj.get("sources", []):
                check(
                    key in self.sources
                    or self.objects.get(key, {}).get("type") in ("bug", "change"),
                    f"未知来源 {key}",
                )
            for field, kinds in {
                "requirements": (*REQ, "bug", "change") if typ == "task" else REQ,
                "dependsOn": ("task",) if typ == "task" else REQ,
                "designs": ("design",),
                "verifies": ("criterion",),
                "constraints": ("non-functional",),
                "criteria": ("criterion",),
                "reproducedBy": ("test",),
                "affectedRequirements": REQ,
                "affects": (*REQ, "design"),
                "relatedTo": REQ,
            }.items():
                for ref in obj.get(field, []):
                    check(
                        self.objects.get(ref, {}).get("type") in kinds,
                        f"{field} 无效引用 {ref}",
                    )
            if typ in REQ:
                check(obj["feature"] in self.features["features"], "未知 Feature")
                if obj["approvalStatus"] == "APPROVED":
                    check(
                        bool(
                            obj.get("targetVersion")
                            and any(
                                self.objects[a]["required"]
                                for a in self.children(ident, "criterion")
                            )
                        ),
                        "已批准需求缺版本或必要 AC",
                    )
            if "targetVersion" in obj:
                check(obj["targetVersion"] in self.releases, "未登记目标版本")
            if obj.get("blocked"):
                check(obj.get("blockReason"), "阻断原因缺失")
            if obj.get("workPackage"):
                wp = obj["workPackage"]
                check(
                    wp in packages and obj.get("milestone") == wp.split(".")[0],
                    "无效工作包或阶段",
                )
            if "milestone" in obj:
                check(obj["milestone"] in stage, "无效阶段")
            if "environments" in obj:
                check(set(obj["environments"]) <= self.envs, "不支持的验证环境")
            if typ == "task":
                if obj["status"] == "DONE":
                    check(obj.get("completion"), "DONE 缺少提交与验证记录")
                for ac in obj.get("criteria", []):
                    related = set(obj["requirements"])
                    for ref in obj["requirements"]:
                        source = self.objects.get(ref, {})
                        related.update(source.get("affectedRequirements", []))
                        related.update(source.get("affects", []))
                    check(
                        self.objects.get(ac, {}).get("parent") in related,
                        f"越界 AC {ac}",
                    )
                for design in obj.get("designs", []):
                    check(
                        set(self.objects.get(design, {}).get("requirements", []))
                        & set(obj["requirements"])
                        or any(
                            k.startswith(("BUG-", "CR-")) for k in obj["requirements"]
                        ),
                        f"设计与任务无共同需求 {design}",
                    )
            if typ == "test":
                for key in obj["verifies"]:
                    ac = self.objects.get(key, {})
                    check(
                        obj["method"] in ac.get("verification", []), f"{key} 方法不匹配"
                    )
                    check(
                        set(obj["environments"]) <= set(ac.get("environments", [])),
                        f"{key} 环境越界",
                    )
            for ref in obj.get("references", []):
                check((self.root / ref).is_file(), f"缺少设计来源 {ref}")
        for graph in (
            stage,
            {k: o.get("dependsOn", []) for k, o in self.objects.items()},
            # Waiting for an entire earlier milestone is also a prerequisite.
            {
                k: list(o.get("dependsOn", []))
                + [
                    other
                    for other, candidate in self.objects.items()
                    if candidate.get("milestone") in stage.get(o.get("milestone"), [])
                    and candidate.get("status") != "CANCELLED"
                ]
                for k, o in self.objects.items()
                if o["type"] == "task"
            },
        ):
            try:
                tuple(TopologicalSorter(graph).static_order())
            except CycleError as exc:
                self.errors.append(f"循环依赖 {exc}")

    def children(self, ident, typ):
        return sorted(
            i for i in self.back[ident] if self.objects.get(i, {}).get("type") == typ
        )

    def read_evidence(self, path):
        record = json.loads(path.read_text(), object_pairs_hook=unique)
        self.check("evidence", record)
        key = record["evidenceId"]
        require(path.stem == key, f"证据文件名不匹配 {key}")
        require(key not in self.evidence, f"重复证据 {key}")
        tc = self.objects[record["testCaseId"]]
        require(
            tc["type"] == "test" and record["version"] in self.releases,
            "用例或版本不匹配",
        )
        require(record["environment"] in self.envs, "未知环境")
        if tc["revision"] == record["testRevision"]:
            require(
                set(record["criteria"]) <= set(tc["verifies"])
                and record["method"] == tc["method"]
                and record["environment"] in tc["environments"],
                "证据超出用例的 AC、验证方法或环境范围",
            )
        parents = {self.objects[a]["parent"] for a in record["criteria"]}
        require(parents == set(record["requirements"]), "证据需求与 AC 不一致")
        record["time"] = datetime.fromisoformat(record["executedAt"]).timestamp()
        self.evidence[key] = record
        self.paths[key] = str(path.relative_to(self.root))
        self.link(key, tc["id"])
