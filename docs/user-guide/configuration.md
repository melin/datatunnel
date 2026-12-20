# 连接与配置覆盖

[DataTunnel](../../README.md) › [手册](../README.md) › 连接与配置覆盖

普通绑定文件以 datasource 名为键。URL 只放地址和必要连接选项，禁止嵌入口令和初始化脚本。凭据由运行环境注入。

```json

{"crm":{"type":"postgresql","url":"jdbc:postgresql://db.invalid:5432/demo","user":"${env.CRM_USER}","password":"${env.CRM_PASSWORD}"}}

```

使用 `--profile test --bindings conf/common.json` 时，将映射放在 connections 下，另可定义 param 和 conf 对象。同目录 test.json 覆盖公共文件，同名连接整项替换，参数按键替换。dev、test、prod 互不继承。CLI --param 最后覆盖 param。缺失引用与重复键应先修复。通过 configOrigins 核实来源。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
