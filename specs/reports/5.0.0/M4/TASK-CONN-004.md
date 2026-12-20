# TASK-CONN-004 · TR-CONN-002

实现提交 `82f05d2e0c8e659b44c7f6ee53ace3a8d3ac7cbc`，设计 TDS-CONN-001。

## 预期

用目标 Scala 重新构建并加载，核对历史标识正确分方向解析。旧插件没有声明提交能力，核对不自动赋予原子提交保证。

## 实测

PluginChecks 通过 H2 主键元数据生成含 ID 的计划，执行后仅有一行 new。版本不符、移除主键后预检和旧计划执行均拒绝。两条 Scala 线的 Hive 与 Spark 命中同一 Bee 源，Log 仅有 WRITE，未授予原子提交。

macOS arm64 本地 Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。使用隔离目录编译并优先加载变更类，完整构件可用 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境执行 M4。 使用参考 UpsertSink，实际数据库能力由实现负责探测。
