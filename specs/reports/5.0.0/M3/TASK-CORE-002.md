# TASK-CORE-002 · FR-CORE-002

实现提交 `66ddafd1214f1a729182edd0ab756e7e2a891d8c`，设计 TDS-SQL-002。

## 预期

绑定类型化窗口并查看报告，核对来源可定位且无凭据明文或二次替换。引用不存在的参数，核对停止并报告参数路径。

## 实测

BindingChecks 用 H2 核对 [4,9) 仅写入 4=3.45，重复凭据引用只解析一次，含嵌套占位符的随机密码未展开且不进入报告。缺失参数报告 source.options.windowStart 与 param.absent，SDK 六测通过。

本地 macOS arm64，Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。可通过 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境运行 M3。 本次基于已构建包优先加载更新的核心类与 SDK。凭据由受信连接提供方配置，未接外部密钥服务。
