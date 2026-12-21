# TASK-CLI-009 · 分层加载配置并拒绝重复键与明文凭据

需求 FR-CLI-008，设计 TDS-CLI-008，验收 AC-FR-CLI-008-01。

实现提交 7b82dc331f22a4a770c2b409bffb618b593cd5b2

预期按层覆盖，拒绝重复和缺失引用，替换端点不继承密码，诊断不输出值。

CLI 单测通过。Spark 4.1/JDK 17 增量包 doctor 显示 spark.master 来自 defaults，敏感参数以 2 退出且未回显哨兵。

执行 ./mvnw -o -pl cli -am package、bin/datatunnel doctor --conf-dir examples/conf、run --config examples/json/orders.json --bindings examples/conf/bindings.json 加敏感键反例。评审检查 Properties.put 重复拦截、JSON 严格解析、命名空间、命令行优先级、环境引用及安装目录只读。README、配置页面和样例已同步。

env.sh 属于可信可执行文件。未验证外部数据库、集群日志与 UI 或第三方组件的脱敏。
