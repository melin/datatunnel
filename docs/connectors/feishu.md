# 飞书

[DataTunnel](../../README.md) › [手册](../README.md) › 飞书

## 简介

http 模块在 SINK 文件中登记了 Source 类，当前不提供可执行读写示例。请勿向此组合注入应用凭据。

<!-- GENERATED:service:BEGIN -->
## 版本

Spark 3.5 / Scala 2.12 · —

Spark 4.1 / Scala 2.13 · —

## 方向

注册异常
<!-- GENERATED:service:END -->

## 安装

服务名 `feishu`，模块 [http](../../connectors/http/pom.xml)。先按[插件安装](../deployment/connector-installation.md)核对运行线与方向。

## 依赖

模块声明的依赖包括 `com.larksuite.oapi:oapi-sdk:2.7.2`、`com.aliyun:dingtalk:2.2.53`。

## 驱动

检查插件私有依赖。缺类时先核对模块版本，避免向 Spark 全局目录复制依赖。

<!-- GENERATED:options:BEGIN -->
## Source

注册异常，当前阻塞。

## Sink

注册异常，当前阻塞。
<!-- GENERATED:options:END -->

## 类型

注册异常修复前暂停实测。

## 示例

当前阻塞。仅运行 `bin/datatunnel plugins list` 核实安装状态。

## 性能

注册异常修复前暂停实测。

## 安全

只授予所需方向的最小权限。使用凭据引用，日志和样本结果须脱敏。

## FAQ

下列字段只用于定位源码。恢复前需修正注册方向、核实表格权限并验证分页和限流。

先在隔离环境核对输出。 找不到服务时按[矩阵](README.md)检查方向和依赖。

## 验证

对照[连接器矩阵](README.md)和本机 `bin/datatunnel plugins list` 的方向及状态。上方版本信息来自构件发现快照，未实测的版本与环境组合均未认证。当前注册阻塞，禁止提交。

---

[连接器](README.md) · [故障排查](../user-guide/troubleshooting.md)
