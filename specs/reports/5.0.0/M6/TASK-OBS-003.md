# TASK-OBS-003 · FR-OBS-002

实现提交 `ad0d9f4ade2c6d59363a5e557788743173b2c68e`，设计 TDS-OBS-001。

## 预期

每类返回稳定错误码、阶段和中文指南索引，保持原退出码。另需注入带敏感参数的异常或未分类异常，确认输出脱敏通用错误，结果未知时明确禁止自动重试。

## 实测

四组均正确识别错误输入、缺 Spark、源表缺失和重复主键写入，未知提交不重试且目标未变。未知异常字段被过滤。

双线 clean verify 和 python3.11 -B dev/cli/check.py BUNDLE，使用文件 H2。另用 runpy 调用 classify_error 注入未知错误码及敏感标记，返回 DT-UNKNOWN 且无原文。未验证多节点远程服务。
