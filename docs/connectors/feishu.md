# 飞书

[DataTunnel](../../README.md) › [手册](../README.md) › 飞书

http 模块在 SINK 文件中登记了 Source 类，当前不提供可执行读写示例。请勿向此组合注入应用凭据。

## 安装与能力

服务名 `feishu`，模块 [http](../../connectors/http/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。模块声明的依赖包括 `com.larksuite.oapi:oapi-sdk:2.7.2`、`com.aliyun:dingtalk:2.2.53`。

## 最小示例

当前阻塞。仅运行 `bin/datatunnel plugins list` 核实安装状态。

## 数据核对与常见问题

下列字段只用于定位源码。恢复前需修正注册方向、核实表格权限并验证分页和限流。

先在隔离环境核对输出。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 方向与参数

以下为[包发现快照与字段约定](README.md)，校验列反映字段注解，初值取自声明。

<!-- GENERATED:options:BEGIN -->
**3.5**　—

**4.1**　—

### SINK · http

[FeiShuDataTunnelSourceOption](../../connectors/http/src/main/java/com/superior/datatunnel/plugin/http/feishu/FeiShuDataTunnelSourceOption.java)

| 参数 | 类型 | 校验 | 初值 | 取值与用途 |
| --- | --- | --- | --- | --- |
| `sourceTempView` | `String` | 按场景 | `—` | 供 TRANSFORM 查询的临时视图，如 raw_orders |
| `columns` | `String[]` | 非空 | `new String[] {"*"}` | 有序列名数组，例如 ['id','amount']。星号选择全部列 |
| `properties` | `Map<String, String>` | 按场景 | `Maps.newHashMap()` | properties. 前缀的扩展配置，按驱动核实 |
| `appId` | `String` | 按场景 | `—` | 应用标识引用 |
| `appSecret` | `String` | 按场景 | `—` | 应用密钥引用 |
| `spreadsheetToken` | `String` | 按场景 | `—` | 真实的表格 Token |
| `sheetId` | `String` | 按场景 | `—` | 工作表 ID |
<!-- GENERATED:options:END -->

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
