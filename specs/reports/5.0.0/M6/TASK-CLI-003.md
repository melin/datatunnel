# TASK-CLI-003 · FR-CLI-002

实现提交 `417ea6040fe695f7c8b5c7c6a705cb223118f39c`，设计 TDS-CLI-002。

## 预期

列出 JDK、Spark、Scala、目录权限及插件依赖检查，全部满足时退出零。另需移除依赖或混入另一 Scala 二进制，确认指出失败项、期望版本和修复动作，退出非零且不发起作业。

## 实测

四组 version 和 doctor 成功。缺失或交换清单、混入异线 Scala、移除 MySQL 驱动均非零退出且给出诊断。

见 eb6595fb 的初次系统 Python 3.9 摘要失败。用 e06170690580397b6b65bb578d32f84624d43ac5 完成修复和检查脚本，按 dev/release/build.sh 构建后执行 python3.11 -B dev/release/diagnose.py BUILD OTHER。仅验证隔离本地包，不代表插件认证。
