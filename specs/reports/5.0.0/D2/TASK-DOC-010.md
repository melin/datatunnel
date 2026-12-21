# TASK-DOC-010 交付评审

TR-DOC-010 · TDS-DOC-010 · AC-TR-DOC-010-01, AC-TR-DOC-010-02

实现提交 `e0be5c58215248280ca0eb5ca658c2b5eecf36d0`

预期逐页核对方向与示例并阻止未知批次回退。

实际38 页结构、链接和示例检查通过，双包切换与回退演练通过。

## 命令与结果

- `python3.11 -B dev/docs/generate.py`、`python3.11 -B dev/docs/check.py`、`python3.11 -B -m unittest discover dev/docs` 通过。104 页、1103 条本地链接、38 个服务、86 个 SQL 文件、11 项测试。按 SPI 核对方向、示例文件与字段，按开发包快照展示差异。SQL 未改执行语义。
- `bash dev/distribution/rollback.sh OLD.tar.gz NEW.tar.gz` 在 macOS、JDK 17、Spark 3.5.8 使用两个实际包及临时目录。version 依次返回 24ab6180、8b83cc5b 和 24ab6180。模拟单批目标写入后丢失响应，确认被拒绝切换，对账后旧配置及旧包清单一致，目标仅保留一批。

## 评审边界

未连接外部服务，不把快照或单文件目标演练当作生产验证。其他运行线、调度器与实际目标端回退未实测。飞书注册异常仍阻塞。切换依赖同盘原子替换，不能回滚业务数据。
