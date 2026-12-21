# 连接与配置覆盖

[DataTunnel](../../README.md) › [手册](../README.md) › 连接与配置覆盖

配置目录依次选择 `--conf-dir DIR`、`DATATUNNEL_CONF_DIR`、安装目录下的 conf。把所需模板复制到独立目录并去掉 .template。只使用可信目录，启动脚本会执行其中的 env.sh。log4j2.properties 用于 CLI 日志。保持安装目录只读，日志和临时文件使用独立可写目录。

```bash
bin/datatunnel doctor --conf-dir examples/conf
bin/datatunnel sql --properties-file examples/conf/datatunnel-defaults.conf --master 'local[1]' -f examples/sql/quick-start.sql
```

UTF-8 Java Properties 按命令行、指定属性文件、datatunnel-defaults.conf、内置值依次取最高优先级。同层重复键报错。支持 spark.master、spark.app.name、spark.sql.shuffle.partitions 等提交参数。datatunnel.connectors.dir 和 datatunnel.drivers.dir 优先于 DATATUNNEL_CONNECTORS_DIR 和 DATATUNNEL_DRIVERS_DIR。doctor 的 propertySources 只显示属性名与来源。不要把凭据放入启动参数、属性或 SQL。

validate、explain、run 默认从配置目录读取 connections.json，可用 --bindings 指定路径。普通绑定文件以 datasource 名为键。URL 只放地址和必要连接选项，禁止嵌入口令和初始化脚本。凭据由运行环境注入。

```json

{"crm":{"type":"postgresql","url":"jdbc:postgresql://db.invalid:5432/demo","user":"${env.CRM_USER}","password":"${env.CRM_PASSWORD}"}}

```

使用 `--profile test --bindings conf/common.json` 时，将映射放在 connections 下，另可定义 param 和 conf 对象。同目录 test.json 覆盖公共文件，同名连接整项替换，参数按键替换。dev、test、prod 互不继承。CLI --param 最后覆盖 param。缺失引用与重复键应先修复。通过 configOrigins 核实来源。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
