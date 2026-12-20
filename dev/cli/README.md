# 本地批处理 CLI

使用 Python 3.11 和匹配的 JDK。安装包的 bin 与运行库放在同一根目录下，外部 Spark 发行目录由 `SPARK_HOME` 指定。开发回归包也可直接使用包内 spark 目录。入口调用 SparkSubmit 的 Java 主类，当前按 local[2] 运行 SDK 支持的单目标 JDBC 全量追加，不提交到远端集群。不在该入口透传任意 Spark SQL。

```sh
bin/datatunnel validate --sql-file orders.sql --bindings connections.json
bin/datatunnel explain --config orders.json --bindings connections.json
bin/datatunnel run --config orders.json --bindings connections.json --param biz_date=2026-12-19
```

`--sql-file` 和 `--config` 二选一，后者为 JobSpec JSON。只从受信任的本地配置读取连接，URL 不含口令或初始化语句。驱动需已安装。示例绑定如下，环境变量由运行方注入。

```json
{
  "crm": {
    "type": "postgresql",
    "url": "jdbc:postgresql://localhost:5432/crm",
    "user": "${env.CRM_USER}",
    "password": "${env.CRM_PASSWORD}"
  }
}
```

预检和解释复用 SDK 计划与 JDBC 元数据检查，不提交写作业。权限 UNKNOWN 和列差异需调用方复核。输入摘要绑定本次定义、参数和连接引用，不保存解析后的口令。标准输出只写一条 JSON，诊断写到标准错误，原始 Spark 输出可能包含连接明细，不向调用方转发。

| 返回值 | 状态 | 处理 |
| --- | --- | --- |
| 0 | SUCCEEDED | 核对命令和报告。未知提交行数不代表零行。 |
| 2 | INVALID | 修正参数、定义或绑定 |
| 3 | FAILED | 检查环境和写入结果，禁止盲目重放 |
| 4 | PARTIAL | 隔离目标并核对已提交范围 |
| 5 | CANCELLED | 确认外部副作用后再决定恢复 |

使用 `python3.11 dev/cli/check.py BUNDLE` 校验含 H2 的隔离开发包。包内需含 bin/datatunnel、lib 和 spark，测试在临时目录分别读取 SQL 和 JSON、核对目标行集，并删除测试源表模拟执行失败。

调度器参考入口为 `python3.11 dev/cli/scheduler.py bin/datatunnel run --config orders.json --bindings connections.json`。只在退出码、命令和报告状态均符合成功协议时返回零。标准输出混入日志、重复对象或字段、缺少执行身份时返回 PROTOCOL_ERROR。计数明确不一致时返回 PARTIAL。两种情况均暂停人工核对，不自动重试。
