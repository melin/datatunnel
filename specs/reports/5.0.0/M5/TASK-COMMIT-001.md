# TASK-COMMIT-001 · FR-COMMIT-002

实现提交 `8518e23c8bfed8aa9559ed2a31ae4b47b968b0b0`，设计 TDS-COMMIT-001。

## 预期

在新数据首分片后中断，核对旧表内容与依赖保留，或不安全路径已在首次写前拒绝。要求无法提供的安全模式，核对明确拒绝且不回退普通覆盖。

## 实测

PostgreSQL 首分区两行有效，第二分区触发目标检查约束，旧键 1 到 10000、视图及约束保持。三种不支持的请求全部拒绝，后续事务成功发布 10001 和 10002。

按 dev/risks/README.md 在 PostgreSQL 16 临时 schema 运行 Overwrite，Spark 3.5.8 JDK11/17 与 4.1.2 JDK17/21 全通过。仅 PostgreSQL truncate=true 和支持的标量类型，驱动端流式暂存会持锁，未验证大规模及跨重启恢复。其他方言覆盖、批写清表与显式 SAFE_OVERWRITE 拒绝。
