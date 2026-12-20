# TASK-CONN-002 · FR-CONN-001

实现提交 `9f1825c1ad18f49d5fd05b70681e45e8915e6736`，设计 TDS-CONN-001。

## 预期

用主名称和别名分别执行 HELP 与读取，核对两次解析同一提供者且不需修改 Core。另一实现声明相同别名，核对拒绝并报告双方来源。

## 实测

PluginChecks 使用独立 sample.jar，sample 与 demo-read 命中同一实例，HELP 返回 columns，Log 两次收到 41 和 42。重复别名报告两个类及来源并拒绝注册。

macOS arm64 本地 Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。使用隔离目录编译并优先加载变更类，完整构件可用 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境执行 M4。
