# Log

[DataTunnel](../../README.md) › [手册](../README.md) › Log

只展示结果。numRows 限制行数，truncate 限制列宽，vertical 改变布局。只使用脱敏小样本。

## 安装与能力

服务名 `log`，模块 [log](../../connectors/log/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。外部运行库按模块 POM 和安装清单核对。

## 最小示例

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

## 数据核对与常见问题

看不到结果时检查 JobServerLogEvent 的 STDOUT 监听器。截断可能掩盖差异，日志不能充当提交凭证。

先在隔离环境核对输出。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　WRITE (DISCOVERED)

**4.1**　WRITE (DISCOVERED)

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

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
