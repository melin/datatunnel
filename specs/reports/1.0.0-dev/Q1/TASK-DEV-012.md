# TASK-DEV-012 研发治理与 5.0 发布缺口

实现提交 d8ee846feca4da62b5a111a8b0b500c58db9ffe5。TR-DEV-005，TDS-DEV-001，AC-TR-DEV-005-01。

分版覆盖报告在 generate all 后曾保留旧计数。新增回归先失败，修复后重新生成已有分版报告。复核生成范围限于对应格式的现存 coverage 文件，未修改基线或候选绑定。执行 tools/requirements/ci.sh quality（38 项）、dt-req validate --quality、impact --changed、generate all。检查生成差异及历史交付引用。手册使用 manual.lock 指定检出，dev/docs 的 generate.py、check.py 及 16 项单测通过，覆盖 104 页、1164 链接、38 服务、86 SQL。dev/compat 五项测试通过。治理与测试工具无新增用户操作。

## D3 实际验证归档

沿用 [D3 本机测试](../../5.0.0/D3/TASK-DOC-012.md)，以下为历史远程验收补充，本轮未重新调用令牌。

- [产品测试 PR 21](https://github.com/melin/datatunnel/pull/21) 在 eb1afe6c8d8f84789135eb4fa9376d2fbc276503 制造差异，[漂移检查失败](https://github.com/melin/datatunnel/actions/runs/50933365323)。[首次同步](https://github.com/melin/datatunnel/actions/runs/50933494386) 生成[网站草稿 2](https://github.com/melin/datatunnel-website/pull/2)，15cbaf145088e3790fd23ceb224cc03635350ac1 的 docs/connectors/mysql.md、docs/sql/source.md 和 versions.json 与预期逐字节一致。[网站验证](https://github.com/melin/datatunnel-website/actions/runs/50933887499) 未部署草稿。
- [同提交重试](https://github.com/melin/datatunnel/actions/runs/50934044906) 复用草稿。cba90ffa0f02308d058b4ac91f24bf3639f95b13 恢复后[检查通过](https://github.com/melin/datatunnel/actions/runs/50934698376)，[空差异](https://github.com/melin/datatunnel/actions/runs/50934761007) 无新增。两份测试 PR 关闭未合并，临时分支已清理。
- [主站部署](https://github.com/melin/datatunnel-website/actions/runs/50929828579) 对应 39afe1b89e6a78d6845328531ad83c30ce9dfc31，公网、中文搜索与七种宽度导航已验证。

## 发布审查

以 [分版统计](../../../generated/coverage-5.0.0.md) 和 [逐项阻断清单](../../../generated/report.md) 为准。5.0 的 87 项需求均已批准并关联已批准设计、任务和验收标准，163 条标准均有用例。计划交付与有效证据分开计算。[Q1 回归](../../5.0.0/Q1/TASK-OBS-004.md) 有 14 次运行和 28 份用例环境记录，不能替换既有发行候选。dt-req release-check 5.0.0 预期保持 BLOCKED。

1. TASK-FILE-002 需分别验证 OSS 和 MinIO。TASK-OLAP-001 需分别验证 Doris 和 StarRocks 导入、读取和失败隔离。两项阻塞，M5 前置未满足。未重启已取消的环境工作。
2. FR-KAFKA-001 的 4.1 插件缺失，需先决策适配。D2 A20 的四组真实 YARN 提交、查询、取消和掉线对账仍缺隔离集群。替身测试无效于真实验收。
3. 重新构建统一候选后逐环境补齐匹配提交、摘要及修订的证据。documentation、compatibility、performance、installation、migration、baseline 尚未全部签署，基线需独立审查。CR-RELEASE-001 实现完成不代表迁移窗口结束。
4. [Q2 专项](../../../../docs/planning/q2-integration-review.md) 只送审，不变更发布范围或门禁。
