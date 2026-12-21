# 安装并验证

[DataTunnel](../../README.md) › [手册](../README.md) › 安装并验证

沿用[构建](build.md)的 OUT，选择一条运行线和匹配 JDK。以下演练使用本机同一次受信任构建的 bundle 提供外部依赖。独立安装请替换为[离线依赖目录](../deployment/dependencies.md)。

```bash
BUILD="$OUT/3.5"
export INSTALL="$(mktemp -d)"
(cd "$BUILD/dist" && shasum -a 256 -c SHA256SUMS)
tar -xzf "$BUILD"/dist/*.tar.gz -C "$INSTALL"
export DT_HOME="$(cd "$INSTALL"/datatunnel-* && pwd)"
unset SPARK_HOME
(
  cd "$DT_HOME"
  python3.11 install.py "$BUILD"/dist/*-connectors.zip "$BUILD/bundle"
  python3.11 install.py --verify
  bin/datatunnel version
  bin/datatunnel doctor
  bin/datatunnel plugins list
)
```

确认校验无失败、版本对应、doctor 成功，检查所需方向和驱动。安装失败保留现场，在新空目录重试。升级时并行安装并记录新旧摘要，先停调度并核对在途提交，再切换路径。回滚程序前也要核对目标数据。

---

[运行第一个作业](quick-start.md) · [插件安装](../deployment/connector-installation.md)
