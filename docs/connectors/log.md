# Log

[DataTunnel](../../README.md) › [手册](../README.md) › Log

## 简介

只展示结果。numRows 限制行数，truncate 限制列宽，vertical 改变布局。只使用脱敏小样本。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · WRITE (DISCOVERED)

Spark 4.1 / Scala 2.13 · WRITE (DISCOVERED)

## 方向

sink
<!-- GENERATED:service:END -->

## 安装

服务名 `log`，模块 [log](../../connectors/log/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

外部运行库按模块 POM 和安装清单核对。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

此服务未注册该方向。

## Sink

校验列取自字段注解，初值取自声明。

### SINK · log

[LogDataTunnelSinkOption](../../connectors/log/src/main/java/com/superior/datatunnel/plugin/log/LogDataTunnelSinkOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `numRows` | `int` | 按场景 | `10` | 展示行数 |
| `truncate` | `int` | 按场景 | `20` | 每列截断字符数 |
| `vertical` | `boolean` | 按场景 | `false` | 是否逐行纵向展示 |
<!-- GENERATED:options:END -->

## 类型

核对原始列的类型。格式化输出可能截断文本，不能用于反推字段类型。

## 示例

使用 [Connector SQL](../sql/connector-sql.md)。下列语句已解析，外部资源需自行配置。先在隔离环境替换占位符，禁止记录展开后的密钥。

### [写入示例](../../examples/sql/log/sink.sql)

<!-- GENERATED:examples/sql/log/sink.sql:BEGIN -->
```sql
WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*']
)

SINK('log') OPTIONS (numRows = 10)
```
<!-- GENERATED:examples/sql/log/sink.sql:END -->

## 性能

控制 numRows 和 truncate，避免将大量结果拉到 Driver。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

看不到结果时检查 JobServerLogEvent 的 STDOUT 监听器。截断可能掩盖差异，日志不能充当提交凭证。

先在隔离环境核对输出。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。先用隔离样本核对行数、空值和关键字段，再扩大范围。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
