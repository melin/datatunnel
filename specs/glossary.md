# 对象与关联方向

| 对象 | 所有者和引用 |
|---|---|
| Epic / Feature | 产品主题和能力组由 registry/features.yaml 维护。主题可跨版本 |
| FR / NFR / TR | 用户可验收行为、质量约束、工程需求。引用 feature、来源 sources、前置 dependsOn、约束 constraints、相关项 relatedTo |
| FRS | 功能规格集合。每条 FR 独立维护，参数约束写在业务规则和 AC 中 |
| TDS | 一个设计覆盖一个或多个需求。requirements 指向需求，references 指向仓库内总体设计 |
| TASK | 工作来源 requirements 指向需求、BUG 或已批准 CR。designs 引用技术设计，criteria 分配 AC，dependsOn 指向前置任务 |
| AC | 需求内的 H3 标题和 YAML 属性块，编号为 AC 加完整父 ID 和至少两位序号。继承父需求审批与修订 |
| TC | verifies 引用一个或多个 AC，记录方法、适用环境和独立断言。ACTIVE 表示可用定义 |
| BUG / CR | 复现缺陷指向受影响需求和用例。变更请求以 affects 关联变更对象 |
| EV | 唯一执行摘要，关联用例修订、需求修订、标准、环境、构件和报告 |
| RTM | 从上述正向引用生成的反向索引和逐 AC 追溯矩阵 |
| Q、R、F、M | 原规划的产品决策、风险、故障场景、研发里程碑与工作包。F04 是场景组，不能直接充当通过记录 |

文件名等于稳定 ID。编号不含版本号，取消和退役保留文件。父需求与 AC 在同一文件中，RTM 的 AC 链接打开父文件。Task 与 TC 通过 AC 相连。不要手填反向清单。
