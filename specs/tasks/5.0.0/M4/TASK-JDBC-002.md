---
schemaVersion: '1.0'
id: TASK-JDBC-002
type: task
title: JDBC 查询与范围分片
domain: JDBC
revision: 1
status: DONE
size: M
targetVersion: 5.0.0
milestone: M4
workPackage: M4.2
requirements:
- FR-JDBC-002
designs:
- TDS-JDBC-001
dependsOn:
- TASK-JDBC-003
criteria:
- AC-FR-JDBC-002-01
- AC-FR-JDBC-002-02
components:
- connectors/jdbc
- common
verification:
- integration
completion:
  commit: 467733649b09dac71ff25b7e0d42ff9677d70869
  report: specs/reports/5.0.0/M4/TASK-JDBC-002.md
  expected: 执行带条件的并行读取并与单连接比较，核对记录集合无遗漏和重复，业务谓词独立生效。改用自定义 query 且未配置分片，核对单连接正确读取投影和过滤结果
  actual: RangeChecks 用两个 H2 数据库对比单分区、四分区与自定义查询，三次实际均写入 8 行，含分片列 NULL 和上下界之外的值，主键与金额完全一致。非法范围、超限和查询分片组合被拒绝
---

# TASK-JDBC-002 · JDBC 查询与范围分片

## 交付目标

扩展插件。落实JDBC 查询与范围分片，起始检查范围为 `connectors/jdbc`。隔离驱动和私有依赖，共享 DataFrame 类型，方言提供引用、类型和批写策略。

## 实施边界

在隔离环境准备包含断层、边界和 NULL 的整型分片列。覆盖以下两个行为，补充对应回归代码或可重放核对脚本。提交前拒绝二进制冲突，关闭连接后释放驱动资源。不改变无关通路的兼容语义。

## 验收与交付

1. 执行带条件的并行读取并与单连接比较，核对记录集合无遗漏和重复，业务谓词独立生效。
2. 改用自定义 query 且未配置分片，核对单连接正确读取投影和过滤结果。
3. 按所列 AC 的环境矩阵提交变更引用、输入、预期、实测结果及报告位置。未执行的组合保留缺口。
