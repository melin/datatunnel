# D2 用户发行与使用计划

目标版本为 5.0.0-SNAPSHOT。[104 项产品决定](distribution-decisions.md)已采纳。实施前评审[兼容变更单](../../specs/changes/release/CR-RELEASE-001.md)、需求和设计。下表描述目标，执行状态以任务及其验证报告为准。

## 用户边界

用户可在 Linux 或 macOS 上用 Bash、JDK 和 Maven Wrapper 构建。默认 3.5，也可显式选择 4.1。已配好外置 Spark 的用户校验 tar.gz 后解压，依次执行 doctor、SQL 文件和 H2 示例。H2 另备合规驱动。安装目录可只读，日志、临时文件和外置连接器目录可分别配置。源码构建、安装、诊断与运行的任何子进程均不得调用 Python。FRS、开发钩子、文档生成、旧协议夹具和审计可以使用 Python 3.11，不能成为用户步骤。

现有 assembly/src/main/bin/datatunnel 使用 Python。dev/release/install.py 处理旧安装。两者的历史语义由隔离夹具记录。新包由 Maven 生成，Bash 只负责定位 Java 并转发参数。CLI 与 SDK 面向 Java 11，Core 通过版本适配器调用 Spark。轻命令不启动会话，重命令经外置 spark-submit 运行。校验驱动与插件后才允许作业写入。调度接口保留 JSON、摘要、错误类别和退出码。

## 交付顺序

| 阶段 | 研发顺序 | 合并前必须核对 |
| --- | --- | --- |
| D2-A | 标准包后可分别开展离线与切线、外置 Spark。再完成 Java CLI、本地 SQL、H2、基础配置、入门文档与无 Python CI | 两条线的包均可独立解压，在四个 JDK 组合回放入门步骤。历史命令通过差分，旧候选检查保持有效 |
| D2-B | 先交付离线安装和依赖隔离，再完成配置、脚本与交互 | 双端插件一致，切换失败保留旧版，脚本首错停止，交互取消后可继续 |
| D2-C | 并行验证集群和性能，集群后演练回退、复核 38 页，最后核对发行证据 | 集群实测与参考配置分列，告警与阻断分列，兼容性与回退证据绑定产物 |

每个阶段从上一阶段合并且检查通过的最新 master 开短分支。提交关联需求，独立任务先做就绪检查，再实施、评审、提交和单独记录完成。三个草稿 PR 顺序推进。远程检查包括原有 Spark、候选和当期发行门禁。合并另行授权，候选包不发布。缺环境、跳过和取消均不得写成通过。

## 验收矩阵

场景编号跨阶段稳定。A06 分隔离执行与证据校验，A16 分基础脱敏与分层配置，A18 分首跑与全量手册。每行有独立验收标准与用例。P0、P1、P2 表示优先级，已列入任务的必需验收不因优先级降低而免除。

| 场景 | 优先级 | 阶段 | 工作包 | 需求 | 设计 | 任务 | 验收标准 | 用例 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A01 默认构建 | P0 | A | D2.1 | [TR-BUILD-004](../../specs/requirements/technical/build/TR-BUILD-004.md) | [TDS-BUILD-003](../../specs/designs/build/TDS-BUILD-003.md) | [TASK-BUILD-005](../../specs/tasks/5.0.0/D2/TASK-BUILD-005.md) | AC-TR-BUILD-004-01 | [TC-BUILD-007](../../specs/tests/build/TC-BUILD-007.md) |
| A02 显式构建 | P0 | A | D2.1 | [TR-BUILD-004](../../specs/requirements/technical/build/TR-BUILD-004.md) | [TDS-BUILD-003](../../specs/designs/build/TDS-BUILD-003.md) | [TASK-BUILD-005](../../specs/tasks/5.0.0/D2/TASK-BUILD-005.md) | AC-TR-BUILD-004-02 | [TC-BUILD-008](../../specs/tests/build/TC-BUILD-008.md) |
| A03 跳测打包 | P0 | A | D2.1 | [TR-BUILD-005](../../specs/requirements/technical/build/TR-BUILD-005.md) | [TDS-BUILD-004](../../specs/designs/build/TDS-BUILD-004.md) | [TASK-BUILD-006](../../specs/tasks/5.0.0/D2/TASK-BUILD-006.md) | AC-TR-BUILD-005-01 | [TC-BUILD-009](../../specs/tests/build/TC-BUILD-009.md) |
| A04 离线 | P0 | A | D2.1 | [TR-BUILD-005](../../specs/requirements/technical/build/TR-BUILD-005.md) | [TDS-BUILD-004](../../specs/designs/build/TDS-BUILD-004.md) | [TASK-BUILD-006](../../specs/tasks/5.0.0/D2/TASK-BUILD-006.md) | AC-TR-BUILD-005-02 | [TC-BUILD-010](../../specs/tests/build/TC-BUILD-010.md) |
| A05 原地切换 | P0 | A | D2.1 | [TR-BUILD-005](../../specs/requirements/technical/build/TR-BUILD-005.md) | [TDS-BUILD-004](../../specs/designs/build/TDS-BUILD-004.md) | [TASK-BUILD-006](../../specs/tasks/5.0.0/D2/TASK-BUILD-006.md) | AC-TR-BUILD-005-03 | [TC-BUILD-011](../../specs/tests/build/TC-BUILD-011.md) |
| A06 无 Python 解压 | P0 | A | D2.8 | [TR-TEST-004](../../specs/requirements/technical/test/TR-TEST-004.md) | [TDS-TEST-002](../../specs/designs/test/TDS-TEST-002.md) | [TASK-TEST-004](../../specs/tasks/5.0.0/D2/TASK-TEST-004.md) | AC-TR-TEST-004-01 | [TC-TEST-007](../../specs/tests/test/TC-TEST-007.md) |
| A06 证据完整性 | P0 | C | D2.8 | [TR-TEST-005](../../specs/requirements/technical/test/TR-TEST-005.md) | [TDS-TEST-003](../../specs/designs/test/TDS-TEST-003.md) | [TASK-TEST-005](../../specs/tasks/5.0.0/D2/TASK-TEST-005.md) | AC-TR-TEST-005-01 | [TC-TEST-008](../../specs/tests/test/TC-TEST-008.md) |
| A07 运行线预检 | P0 | A | D2.3 | [TR-SPARK-005](../../specs/requirements/technical/spark/TR-SPARK-005.md) | [TDS-SPARK-003](../../specs/designs/spark/TDS-SPARK-003.md) | [TASK-SPARK-006](../../specs/tasks/5.0.0/D2/TASK-SPARK-006.md) | AC-TR-SPARK-005-01 | [TC-SPARK-011](../../specs/tests/spark/TC-SPARK-011.md) |
| A08 调度差分 | P0 | A | D2.2 | [FR-CLI-006](../../specs/requirements/functional/cli/FR-CLI-006.md) | [TDS-CLI-006](../../specs/designs/cli/TDS-CLI-006.md) | [TASK-CLI-007](../../specs/tasks/5.0.0/D2/TASK-CLI-007.md) | AC-FR-CLI-006-01 | [TC-CLI-007](../../specs/tests/cli/TC-CLI-007.md) |
| A09 文件首跑 | P0 | A | D2.6 | [FR-CLI-007](../../specs/requirements/functional/cli/FR-CLI-007.md) | [TDS-CLI-007](../../specs/designs/cli/TDS-CLI-007.md) | [TASK-CLI-008](../../specs/tasks/5.0.0/D2/TASK-CLI-008.md) | AC-FR-CLI-007-01 | [TC-CLI-008](../../specs/tests/cli/TC-CLI-008.md) |
| A10 多语句 | P0 | B | D2.5 | [FR-SQL-006](../../specs/requirements/functional/sql/FR-SQL-006.md) | [TDS-SQL-004](../../specs/designs/sql/TDS-SQL-004.md) | [TASK-SQL-005](../../specs/tasks/5.0.0/D2/TASK-SQL-005.md) | AC-FR-SQL-006-01 | [TC-SQL-009](../../specs/tests/sql/TC-SQL-009.md) |
| A11 交互控制 | P0 | B | D2.5 | [FR-CLI-009](../../specs/requirements/functional/cli/FR-CLI-009.md) | [TDS-CLI-009](../../specs/designs/cli/TDS-CLI-009.md) | [TASK-CLI-010](../../specs/tasks/5.0.0/D2/TASK-CLI-010.md) | AC-FR-CLI-009-01 | [TC-CLI-013](../../specs/tests/cli/TC-CLI-013.md) |
| A12 插件生命周期 | P0 | B | D2.4 | [FR-CONN-004](../../specs/requirements/functional/connector/FR-CONN-004.md) | [TDS-CONN-003](../../specs/designs/connector/TDS-CONN-003.md) | [TASK-CONN-005](../../specs/tasks/5.0.0/D2/TASK-CONN-005.md) | AC-FR-CONN-004-01 | [TC-CONN-009](../../specs/tests/connector/TC-CONN-009.md) |
| A13 类冲突 | P0 | B | D2.4 | [TR-CONN-003](../../specs/requirements/technical/connector/TR-CONN-003.md) | [TDS-CONN-004](../../specs/designs/connector/TDS-CONN-004.md) | [TASK-CONN-006](../../specs/tasks/5.0.0/D2/TASK-CONN-006.md) | AC-TR-CONN-003-01 | [TC-CONN-010](../../specs/tests/connector/TC-CONN-010.md) |
| A14 驱动诊断 | P0 | A | D2.6 | [FR-CLI-007](../../specs/requirements/functional/cli/FR-CLI-007.md) | [TDS-CLI-007](../../specs/designs/cli/TDS-CLI-007.md) | [TASK-CLI-008](../../specs/tasks/5.0.0/D2/TASK-CLI-008.md) | AC-FR-CLI-007-02 | [TC-CLI-009](../../specs/tests/cli/TC-CLI-009.md) |
| A15 本地同步 | P0 | A | D2.6 | [FR-CLI-007](../../specs/requirements/functional/cli/FR-CLI-007.md) | [TDS-CLI-007](../../specs/designs/cli/TDS-CLI-007.md) | [TASK-CLI-008](../../specs/tasks/5.0.0/D2/TASK-CLI-008.md) | AC-FR-CLI-007-03 | [TC-CLI-010](../../specs/tests/cli/TC-CLI-010.md) |
| A16 分层配置 | P0 | B | D2.6 | [FR-CLI-008](../../specs/requirements/functional/cli/FR-CLI-008.md) | [TDS-CLI-008](../../specs/designs/cli/TDS-CLI-008.md) | [TASK-CLI-009](../../specs/tasks/5.0.0/D2/TASK-CLI-009.md) | AC-FR-CLI-008-01 | [TC-CLI-012](../../specs/tests/cli/TC-CLI-012.md) |
| A16 基础脱敏 | P0 | A | D2.6 | [FR-CLI-007](../../specs/requirements/functional/cli/FR-CLI-007.md) | [TDS-CLI-007](../../specs/designs/cli/TDS-CLI-007.md) | [TASK-CLI-008](../../specs/tasks/5.0.0/D2/TASK-CLI-008.md) | AC-FR-CLI-007-04 | [TC-CLI-011](../../specs/tests/cli/TC-CLI-011.md) |
| A17 迁移回退 | P0 | C | D2.9 | [TR-DOC-010](../../specs/requirements/technical/documentation/TR-DOC-010.md) | [TDS-DOC-010](../../specs/designs/documentation/TDS-DOC-010.md) | [TASK-DOC-010](../../specs/tasks/5.0.0/D2/TASK-DOC-010.md) | AC-TR-DOC-010-01 | [TC-DOC-010](../../specs/tests/documentation/TC-DOC-010.md) |
| A18 用户手册 | P0 | C | D2.9 | [TR-DOC-010](../../specs/requirements/technical/documentation/TR-DOC-010.md) | [TDS-DOC-010](../../specs/designs/documentation/TDS-DOC-010.md) | [TASK-DOC-010](../../specs/tasks/5.0.0/D2/TASK-DOC-010.md) | AC-TR-DOC-010-02 | [TC-DOC-011](../../specs/tests/documentation/TC-DOC-011.md) |
| A18 首次使用 | P0 | A | D2.9 | [TR-DOC-009](../../specs/requirements/technical/documentation/TR-DOC-009.md) | [TDS-DOC-009](../../specs/designs/documentation/TDS-DOC-009.md) | [TASK-DOC-009](../../specs/tasks/5.0.0/D2/TASK-DOC-009.md) | AC-TR-DOC-009-01 | [TC-DOC-009](../../specs/tests/documentation/TC-DOC-009.md) |
| A19 Standalone | P1 | C | D2.7 | [FR-SPARK-001](../../specs/requirements/functional/spark/FR-SPARK-001.md) | [TDS-SPARK-004](../../specs/designs/spark/TDS-SPARK-004.md) | [TASK-SPARK-007](../../specs/tasks/5.0.0/D2/TASK-SPARK-007.md) | AC-FR-SPARK-001-01 | [TC-SPARK-012](../../specs/tests/spark/TC-SPARK-012.md) |
| A20 YARN | P1 | C | D2.7 | [FR-SPARK-001](../../specs/requirements/functional/spark/FR-SPARK-001.md) | [TDS-SPARK-004](../../specs/designs/spark/TDS-SPARK-004.md) | [TASK-SPARK-007](../../specs/tasks/5.0.0/D2/TASK-SPARK-007.md) | AC-FR-SPARK-001-02 | [TC-SPARK-013](../../specs/tests/spark/TC-SPARK-013.md) |
| A21 Kubernetes | P2 | C | D2.7 | [FR-SPARK-001](../../specs/requirements/functional/spark/FR-SPARK-001.md) | [TDS-SPARK-004](../../specs/designs/spark/TDS-SPARK-004.md) | [TASK-SPARK-007](../../specs/tasks/5.0.0/D2/TASK-SPARK-007.md) | AC-FR-SPARK-001-03 | [TC-SPARK-014](../../specs/tests/spark/TC-SPARK-014.md) |
| A22 启动和构建性能 | P1 | C | D2.8 | [NFR-PERF-004](../../specs/requirements/non-functional/perf/NFR-PERF-004.md) | [TDS-PERF-002](../../specs/designs/perf/TDS-PERF-002.md) | [TASK-PERF-003](../../specs/tasks/5.0.0/D2/TASK-PERF-003.md) | AC-NFR-PERF-004-01 | [TC-PERF-005](../../specs/tests/perf/TC-PERF-005.md) |
