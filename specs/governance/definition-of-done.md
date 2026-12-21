# Definition of Done · 什么时候算完成

| 层级 | 最少交付物 | 不能替代的证据 |
|---|---|---|
| Task | 实现或工程产物、适用自动化测试、兼容检查、相关文档与变更引用 | DONE 要有 completion，包含 commit、report、expected、actual。任务声明不替代需求验收 |
| Requirement | 任务已完成、设计已批准、必要 AC 全部按目标环境验证、质量约束和产品文档复核 | 未解决阻断缺陷、重大变更、缺失或失效的必要结果均阻止验收 |
| Release | 版本范围与基线、双 Spark 核心结果、插件 TCK、实际包安装、历史兼容、性能调查、回退和发布说明 | 同一候选包的可定位证据和正式发布批准 |

## 审查要点

- 需求完成要求的真实行为不能由数量替代。实际交付检查包括约束符合性、代码评审、用例正确性以及原始报告复核。
- 每个版本的 scope.yaml 默认未通过所有人工检查。documentation、compatibility、performance、installation、migration 和 baseline 分别对应文档、兼容、性能、安装、迁移与基线审核。只有具备真实记录时才能确认。证据文档和例外说明随版本评审归档。
- 发布范围以目标版本下的有效需求为准。上游插件缺口需经过明确范围调整，不允许为了清除阻断而手改通过状态。核心双版本不能按插件延期规则豁免。
- `release-check` 的 READY 代表当前记录满足机器检查，不能授予发布权限。仓库内工具不自动推送代码、发包或通知外部系统。

## 用户文档同步

用户可见的命令、SQL、连接器、参数、依赖、构建和部署变更须同步产品 README、examples 和独立仓库 melin/datatunnel-website 的开发版手册。产品 docs 仅保留 planning。按 dev/docs/README.md 在独立网站工作区执行生成同步，核对差异并更新 dev/docs/manual.lock，禁止直接覆盖历史版或发布。每个 SPI 服务保留独立页面，核对读写方向、默认值、示例、风险和运行线差异。修改权威源码或示例后运行 `python3.11 -B dev/docs/generate.py`、`python3.11 -B dev/docs/check.py` 和 `python3.11 -B -m unittest discover dev/docs`，评审生成差异与手写说明。执行语义变更需按适用运行线回放示例。记录实际验证层级和未验证组合，不能仅更新时间或把语法通过当成集成通过。无用户影响时在评审中说明原因。
