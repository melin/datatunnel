---
name: dt-release
description: 核对 DataTunnel 指定产品版本的发布就绪度、范围基线、双版本认证和阻断项。
---

在仓库根使用 `tools/requirements/dt-req`，命令说明见 `specs/README.md`。

运行 validate --quality、coverage --version 和 release-check 版本号。逐项复查 specs/releases 下候选清单、原始报告、TCK、安装回退、历史语料与性能例外。区分核心门槛及单独延期的插件，未批准不得删减版本范围。按需求、构件和环境汇总阻断原因。READY 仅说明可评审，真正发布或推送必须另有明确授权。
