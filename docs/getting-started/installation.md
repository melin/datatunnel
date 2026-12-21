# 安装并验证

[DataTunnel](../../README.md) › [手册](../README.md) › 安装并验证

准备与[标准包](build.md)匹配的 JDK 和外置 Apache Spark。将 JAVA_HOME、SPARK_HOME 设为绝对路径。以下命令从只含一条运行线的归档目录开始。Linux 可将 shasum 命令替换为 `sha256sum -c`。

```bash
test -x "$JAVA_HOME/bin/java"
test -x "$SPARK_HOME/bin/spark-submit"
shasum -a 256 -c datatunnel-*.tar.gz.sha256
INSTALL=$(mktemp -d)
tar -xzf datatunnel-*.tar.gz -C "$INSTALL"
export DATATUNNEL_HOME="$(cd "$INSTALL"/datatunnel-* && pwd -P)"
export DT_HOME="$DATATUNNEL_HOME"
cd "$DATATUNNEL_HOME"
shasum -a 256 -c SHA256SUMS
bin/datatunnel version
bin/datatunnel doctor
bin/datatunnel plugins list
```

先确认版本和文件摘要，再检查需要的读写方向和[外部依赖](../deployment/dependencies.md)。默认 compatible 模式允许同一 Spark 运行线、相同 Scala 二进制版本且 API 检查通过的补丁版本，并对未认证组合告警。生产环境推荐 `bin/datatunnel doctor --compatibility strict`，要求精确版本。

目录可以只读，Java 临时目录需可写。升级时并排解压，保留旧目录和配置。暂停调度，核对在途提交及目标表，再切换路径。提交结果未知时停止写入，先核对数据再决定是否回退。

[运行第一个作业](quick-start.md) · [插件安装](../deployment/connector-installation.md)
