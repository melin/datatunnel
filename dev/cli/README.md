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

## 独立环境

显式使用 `--profile test --bindings conf/common.json` 时，公共文件和同目录的 test.json 都采用下面的分层格式。只读取所选文件，dev、test 和 prod 互不继承。重复键、未知环境和缺失引用退出 2。未选择环境时仍按原连接映射解析。

```json
{
  "connections": {"crm": {"type": "postgresql", "url": "jdbc:postgresql://localhost:5432/test"}},
  "param": {"table": "orders"},
  "conf": {"target": "orders_stage"}
}
```

同名连接整体替换，避免混用账号和端点。param 与 conf 分别按键覆盖。`--param table=orders_new` 仅覆盖 param，不能作为分环境连接名。报告 configOrigins 标记键来自 common、环境名或 cli。`python3.11 dev/cli/profiles.py BUNDLE` 检查覆盖顺序、跨环境隔离、异常拒绝和唯一目标行。

## 本地插件检查

`bin/datatunnel plugins list` 调用 ConnectorRegistry，列出包中 SPI 服务。按方向输出来源 JAR、Maven 版本和发现状态。插件未携带版本时显示 UNKNOWN。MISSING_DRIVER 表示缺少已知 JDBC 驱动，DISCOVERED 只表示发现服务。无匹配认证记录时统一标记 UNVERIFIED。别名冲突会拒绝整份清单，避免静默覆盖。仅安装可信插件。

`python3.11 dev/cli/plugins.py BUNDLE` 使用隔离目录创建样例插件、移除 MySQL 驱动链接并注入同名服务。

## 安装身份与诊断

在安装完成的目录执行 `bin/datatunnel version` 或 `bin/datatunnel doctor`。两者均离线验证 release.json、安装文件和外部依赖摘要、实际 Java 版本、运行库及目录权限。doctor 还列出逐项检查和修复提示。未安装、缺清单、跨线混用或依赖损坏时退出 3，禁止据此推断发行身份。安装后请取消额外的 SPARK_HOME 设置，以使用已锁定的运行库。

在同一次构建的两个输出目录上运行 `python3.11 -B dev/release/diagnose.py BUILD OTHER`，核对版本、诊断及四种异常。
