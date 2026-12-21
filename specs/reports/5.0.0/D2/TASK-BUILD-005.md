# TASK-BUILD-005 · 交付双线标准包与独立校验清单

需求 TR-BUILD-004，设计 TDS-BUILD-003，验收 AC-TR-BUILD-004-01, AC-TR-BUILD-004-02。

实现提交 bcafdfe58e47bd8686550ec9c67969fffd0648ee

预期双线各产生一份标准包，拒绝混合 Profile 和不支持的 Maven。

实测 JDK 17 默认全量 package、显式 3.5 跳测打包、独立检出 4.1 的 Wrapper 与系统 Maven 打包通过，反例均被拒绝。

- 在已预热镜像执行 `./mvnw -o clean package`，另以 `-pl assembly -am -Pspark-3.5 -DskipTests` 复测。4.1 用相同参数分别运行 mvn 和 Wrapper。用 `bash dev/distribution/check-package.sh 3.5` 或 4.1 核对归档、清单、驱动排除与权限。4.1 首次验证后另复查更新的暂存树。
- `-N -Pspark-3.5,spark-4.1 validate` 报冲突，Maven 3.8.4 被 Enforcer 拒绝。文档生成、检查与 8 个单测通过。
- 评审发现旧 JSch 重复入包，已排除 0.x。用户包与内部协议夹具隔离。任务只交付包结构和构建入口。Java CLI、外置运行时、H2 与远端工作流由后续任务验证。第三方分发许可仍需发布审计。
