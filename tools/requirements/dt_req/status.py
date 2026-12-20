"""Delivery is derived from scoped relations and evidence, never a checkbox."""

import json
from itertools import product

from .catalog import REQ, require


def ratio(done, total):
    return {
        "done": done,
        "total": total,
        "percent": round(done * 100 / total, 2) if total else None,
    }


class Assessment:
    def __init__(self, cat):
        self.c = cat
        self.o = cat.objects

    def ids(self, version=None):
        return sorted(
            k
            for k, x in self.o.items()
            if x["type"] in REQ
            and x["approvalStatus"] not in ("CANCELLED", "RETIRED")
            and (not version or x.get("targetVersion") == version)
        )

    def tasks(self, key):
        return [
            t
            for t in self.c.children(key, "task")
            if key in self.o[t]["requirements"] and self.o[t]["status"] != "CANCELLED"
        ]

    def designs(self, key):
        return [
            t
            for t in self.c.children(key, "design")
            if self.o[t]["status"] == "APPROVED" and not self.o[t].get("blocked")
        ]

    def cases(self, ac, method, env):
        return [
            tc
            for tc in self.c.children(ac, "test")
            if self.o[tc]["status"] == "ACTIVE"
            and not self.o[tc].get("blocked")
            and self.o[tc]["method"] == method
            and env in self.o[tc]["environments"]
        ]

    def effective(self, tc, ac, method, env, version):
        artifact = self.c.releases.get(version, {}).get("artifacts", {}).get(env)
        valid = []
        for record in self.c.evidence.values():
            if (
                record["testCaseId"] != tc
                or record["method"] != method
                or record["environment"] != env
                or record["version"] != version
                or ac not in record["criteria"]
                or record["testRevision"] != self.o[tc]["revision"]
                or any(
                    self.o[k]["revision"] != rev
                    for k, rev in record["requirements"].items()
                )
                or not artifact
                or record["artifactDigest"] != artifact["digest"]
                or record["gitCommit"] != artifact["gitCommit"]
            ):
                continue
            valid.append(record)
        if not valid:
            return "NOT_RUN"
        last = max(x["time"] for x in valid)
        results = {x["result"] for x in valid if x["time"] == last}
        return results.pop() if len(results) == 1 else "BLOCKED"

    def checks(self, key):
        out = []
        for ac in self.c.children(key, "criterion"):
            item = self.o[ac]
            if not item["required"]:
                continue
            for method, env in product(item["verification"], item["environments"]):
                cases = self.cases(ac, method, env)
                results = {
                    tc: self.effective(
                        tc, ac, method, env, self.o[key].get("targetVersion")
                    )
                    for tc in cases
                }
                out.append(
                    {
                        "ac": ac,
                        "method": method,
                        "environment": env,
                        "results": results,
                        "passed": bool(cases)
                        and all(r == "PASSED" for r in results.values()),
                    }
                )
        return out

    def req_gaps(self, key):
        req = self.o[key]
        gaps = []
        if req["approvalStatus"] != "APPROVED":
            gaps.append("需求未批准")
        if "PROPOSAL" in req["sources"]:
            gaps.append("提案缺少正式来源")
        if req.get("blocked") or not req.get("targetVersion"):
            gaps.append("已阻断或未排期")
        if not self.designs(key):
            gaps.append("缺少已批准设计")
        if not self.tasks(key):
            gaps.append("缺少必要任务")
        acs = {a for a in self.c.children(key, "criterion") if self.o[a]["required"]}
        if not acs:
            gaps.append("无必要验收标准")
        task_acs = {a for t in self.tasks(key) for a in self.o[t].get("criteria", [])}
        if acs - task_acs:
            gaps.append("AC 未分派 " + ",".join(sorted(acs - task_acs)))
        for dep in req.get("dependsOn", []) + req.get("constraints", []):
            if self.o[dep]["approvalStatus"] != "APPROVED" or self.o[dep].get(
                "blocked"
            ):
                gaps.append(f"前置条件未批准或阻断 {dep}")
        return gaps

    def done(self, t):
        task = self.o[t]
        return (
            task["status"] == "DONE"
            and bool(task.get("completion"))
            and not task.get("blocked")
        )

    def deferred(self, task):
        # Product decision in dev-decisions.md, scoped to these two integrations.
        if task not in ("TASK-FILE-002", "TASK-OLAP-001"):
            return False
        item = self.o[task]
        record = self.c.milestones.get("developmentDeferrals", {}).get(task, {})
        if not isinstance(record, dict):
            return False
        req = "FR-" + task[5:]
        report = self.c.specs / "reports" / "5.0.0" / "M5" / (task + ".md")
        if not (
            item["status"] == "IN_PROGRESS"
            and item.get("blocked") is True
            and item.get("milestone") == "M5"
            and item.get("workPackage") == "M5.3"
            and item.get("requirements") == [req]
            and item.get("targetVersion") == record.get("targetVersion") == "5.0.0"
            and record.get("decision") == "APPROVED"
            and isinstance(record.get("resume"), str) and record["resume"].strip()
            and item.get("blockReason") and report.is_file()
        ):
            return False
        body = report.read_text(encoding="utf-8")
        return all(value in body for value in (task, req, item["blockReason"]))

    def task_gaps(self, task, *, development=True, quality=False):
        o = self.o[task]
        gaps = []
        if o["status"] == "CANCELLED" or (
            o.get("blocked") and not (quality and self.deferred(task))
        ):
            gaps.append("任务阻断或取消")
        for k in ("criteria", "designs", "components", "verification", "targetVersion"):
            if not o.get(k):
                gaps.append("缺少 " + k)
        for req in o["requirements"]:
            if self.o[req]["type"] in REQ:
                gaps.extend(self.req_gaps(req))
                if not set(self.designs(req)).intersection(o.get("designs", [])):
                    gaps.append("任务设计未覆盖 " + req)
            elif self.o[req].get("status") not in ("APPROVED", "CONFIRMED"):
                gaps.append("工作来源未批准或确认 " + req)
        for design in o.get("designs", []):
            if self.o[design]["status"] != "APPROVED":
                gaps.append("设计未批准 " + design)
        for dep in o.get("dependsOn", []):
            if not self.done(dep):
                gaps.append("未完成 " + dep)
        stages = self.c.milestones["stages"].get(o.get("milestone"), [])
        for stage in stages:
            group = [
                i
                for i, t in self.o.items()
                if t.get("milestone") == stage
                and t["status"] != "CANCELLED"
                and t.get("targetVersion") == o.get("targetVersion")
            ]
            allow = development and stage == "M5" and o.get("milestone") == "M6"
            if not group or not all(
                self.done(i) or (allow and self.deferred(i)) for i in group
            ):
                gaps.append("前置里程碑未完成 " + stage)
        return sorted(set(gaps))

    def assess(self, key):
        req = self.o[key]
        require(req["type"] in REQ, "仅可验收需求")
        tasks = self.tasks(key)
        checks = self.checks(key)
        acs = sorted({c["ac"] for c in checks})
        covered = [a for a in acs if all(c["results"] for c in checks if c["ac"] == a)]
        passed = [a for a in acs if all(c["passed"] for c in checks if c["ac"] == a)]
        ready = self.req_gaps(key)
        gaps = ready.copy()
        done = sum(map(self.done, tasks))
        for t in tasks:
            if not self.done(t):
                gaps.append("任务未完成 " + t)
            else:
                gaps.extend(self.task_gaps(t, development=False))
        if len(covered) != len(acs):
            gaps.append("用例或环境覆盖缺失")
        if len(passed) != len(acs):
            gaps.append("缺少匹配的通过证据")
        for bug in self.c.children(key, "bug"):
            if self.o[bug]["severity"] == "BLOCKER" and self.o[bug]["status"] not in (
                "CLOSED",
                "REJECTED",
            ):
                gaps.append("阻断缺陷 " + bug)
        for cr in self.c.children(key, "change"):
            if self.o[cr]["level"] == "L3" and self.o[cr]["status"] not in (
                "CANCELLED",
                "IMPLEMENTED",
            ):
                gaps.append("未决变更 " + cr)
        state = "NOT_READY" if ready else "READY"
        if any(
            self.o[t]["status"] in ("IN_PROGRESS", "IN_REVIEW", "DONE") for t in tasks
        ):
            state = "IN_PROGRESS"
        if tasks and done == len(tasks):
            state = "IMPLEMENTED"
        if not gaps:
            state = "VERIFIED"
            if self.c.releases[req["targetVersion"]]["status"] == "RELEASED":
                state = "RELEASED"
        return {
            "id": key,
            "approval": req["approvalStatus"],
            "status": state,
            "ready": not ready,
            "readinessGaps": ready,
            "blockers": sorted(set(gaps)),
            "checks": checks,
            "tasks": ratio(done, len(tasks)),
            "criteria": ratio(len(passed), len(acs)),
            "cases": ratio(len(covered), len(acs)),
            "environments": ratio(sum(c["passed"] for c in checks), len(checks)),
        }

    def coverage(self, version=None):
        ids = self.ids(version)
        rows = [self.assess(i) for i in ids]
        metrics = {
            k: ratio(sum(r[k]["done"] for r in rows), sum(r[k]["total"] for r in rows))
            for k in ("tasks", "criteria", "cases", "environments")
        }
        tasks = {t for key in ids for t in self.tasks(key)}
        metrics["tasks"] = ratio(sum(self.done(t) for t in tasks), len(tasks))
        for k, test in {
            "approved": lambda r: r["approval"] == "APPROVED",
            "designDraft": lambda r: self.c.children(r["id"], "design"),
            "designApproved": lambda r: self.designs(r["id"]),
            "taskAssignment": lambda r: r["tasks"]["total"],
            "hasAC": lambda r: r["criteria"]["total"],
            "ready": lambda r: r["ready"],
            "verified": lambda r: r["status"] in ("VERIFIED", "RELEASED"),
        }.items():
            metrics[k] = ratio(sum(bool(test(r)) for r in rows), len(ids))
        return metrics

    def release(self, version):
        require(version in self.c.releases, "未知版本")
        scope = self.c.releases[version]
        ids = self.ids(version)
        blockers = ["未满足发布条件 " + k for k, v in scope["gates"].items() if not v]
        if not ids:
            blockers.append("版本没有有效需求")
        frozen = self.c.specs / "releases" / version / "baseline.json"
        if not frozen.exists() or json.loads(frozen.read_text()) != self.c.baseline(
            version
        ):
            blockers.append("尚未冻结或规格已偏离基线")
        missing = set(self.c.envs) - set(scope["artifacts"])
        if missing:
            blockers.append("缺少候选构件 " + ",".join(sorted(missing)))
        for k in ids:
            blockers.extend(f"{k} {x}" for x in self.assess(k)["blockers"])
        for k, o in self.o.items():
            if o.get("targetVersion") != version:
                continue
            if (
                o["type"] == "bug"
                and o["severity"] == "BLOCKER"
                and o["status"] not in ("CLOSED", "REJECTED")
            ):
                blockers.append("未关闭阻断缺陷 " + k)
            if o["type"] == "task" and o["status"] != "CANCELLED" and not self.done(k):
                blockers.append("任务未交付 " + k)
            if (
                o["type"] == "change"
                and o["level"] == "L3"
                and o["status"] not in ("CANCELLED", "IMPLEMENTED")
            ):
                blockers.append("重大变更尚未处理 " + k)
        return {
            "version": version,
            "status": "BLOCKED" if blockers else "READY",
            "blockers": blockers,
            "coverage": self.coverage(version),
        }
