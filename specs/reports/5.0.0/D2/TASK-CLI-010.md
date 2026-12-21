# TASK-CLI-010 · 提供同会话交互终端与安全历史

需求 FR-CLI-009，设计 TDS-CLI-009，验收 AC-FR-CLI-009-01。

实现提交 bc4d65a24084e04e8074b240d914e21204b3e7b6

预期仅 TTY 启用交互，取消查询后仍可继续，默认不落盘，持久化只保留最近千条过滤后历史。

四组本地伪终端回放通过，取消后同会话查询仍返回 817。非交互无横幅，1005 条有效历史保留最后 1000 条，敏感输入与符号链接反例通过。

使用本地 Maven 缓存的 JLine 和 JNA，执行 ./mvnw -o -pl cli,core -am -Pspark-3.5 package（补充本地缓存仓库 ID），python3.11 -B dev/distribution/terminal_test.py <bin/datatunnel>（开发测试工具，用户运行无此依赖）。增量包使用 Spark 3.5.8/JDK 11、17 和 4.1.2/JDK 17、21。覆盖 HELP、SHOW CONNECTORS、CLEAR、HISTORY、SOURCE、多行、Tab、Ctrl+C、Ctrl+D、QUIT。4.1/JDK 17 重定向空输入退出 2，sql -e 查询 23 返回 JSON。评审检查 EXIT 共用 QUIT 分支、会话关闭、历史权限和文档。

早期回放暴露基础终端回退及中断传到子进程，加入原生终端与按键处理后通过。未验证 Windows 终端或分布式任务取消，取消不能回滚写入。
