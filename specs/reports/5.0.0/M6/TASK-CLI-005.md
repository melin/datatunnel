# TASK-CLI-005 · FR-CLI-004

实现提交 `417ea6040fe695f7c8b5c7c6a705cb223118f39c`，设计 TDS-CLI-004。

## 预期

输出产品版本、提交、Spark 和 Scala 版本以及当前 Java 版本，与清单一致。另需移除清单或交换两条线的清单，确认返回非零并指出缺失或冲突，不猜测构建身份。

## 实测

四组 version 和 doctor 成功。缺失或交换清单、混入异线 Scala、移除 MySQL 驱动均非零退出且给出诊断。

见 eb6595fb 的初次系统 Python 3.9 摘要失败。用 e06170690580397b6b65bb578d32f84624d43ac5 完成修复和检查脚本，按 dev/release/build.sh 构建后执行 python3.11 -B dev/release/diagnose.py BUILD OTHER。仅验证隔离本地包，不代表插件认证。
