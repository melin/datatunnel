# TASK-CONN-006 · 隔离插件私有依赖并核对双端来源

需求 TR-CONN-003，设计 TDS-CONN-004，验收 AC-TR-CONN-003-01。

实现提交 6833cefd3b4cc5ccbcb9220106721fc62848b29a

预期插件私有类按模块隔离，共享 API 和原生冲突拒绝，Driver 与 Executor 来源一致。

四组 local[2] 探针均返回 [hive, log]，CLI 单测通过，Spark 4.1/JDK 17 激活 Hive 后 quick-start 返回 1 和 10.20。

执行 ./mvnw -o -pl cli -am package，bash dev/distribution/isolation.sh <解压目录>（本地增量编译，Spark 3.5.8/JDK 11、17 与 4.1.2/JDK 17、21），bin/datatunnel sql -f examples/quick-start.sql。评审覆盖共享包校验、分发文件摘要、服务查找和任务退出释放。部署指南同步安装限制。

完整构建首次因沙箱禁止 Spark 监听而中断，另行重跑。未验证多机调度、外部数据库或任意第三方插件。隔离不是恶意代码沙箱。
