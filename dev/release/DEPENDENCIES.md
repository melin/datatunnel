# 验证包依赖

DataTunnel 自有代码使用根目录 LICENSE 中的 Apache License 2.0。第三方代码保留原有许可和声明。release.json 的 external 按 lib、spark 两个目录列出运行库、外部驱动和本地测试依赖的完整文件名与 SHA-256。它们由使用方依照各自的许可另行准备，不包含在本验证包中。该清单不授予任何第三方分发权。

先从可信构建取得 SHA256SUMS，逐项校验，再解压 Runtime 到全新目录。使用 Python 3.11 运行 `python3.11 install.py CONNECTOR_ZIP OFFLINE_DEPS`，OFFLINE_DEPS 下的相对路径必须与清单一致。缺文件或摘要、二进制范围不匹配时停止。中断后保留故障现场，在另一空目录重新安装。使用 `python3.11 install.py --verify` 复验。

SDK 在 maven 目录按坐标存放，依赖见同目录 POM。未发布至 Maven 仓库。试跑包不得替代第三方许可审查和最终发行裁决。
