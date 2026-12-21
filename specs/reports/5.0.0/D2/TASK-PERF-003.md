# TASK-PERF-003 交付评审

NFR-PERF-004 · TDS-PERF-002 · AC-NFR-PERF-004-01

实现提交 `bc9674b0b5c16b748baddfe0c434416d47a0f07d`

预期记录体积、原始耗时、分组 P95 与告警，拒绝禁用依赖。

实际两线包检查通过，3.5 JDK 11 首测两项冷启动告警，完整可比基线阻塞。

## 评审结果

- `python3.11 -B -m unittest discover dev/release -p test_baseline.py` 两项通过，覆盖 P95、最少样本、回退边界和禁用内容。目录级 discover 还会导入需要独立 M6 构件路径的 test_audit.py，未提供该历史构件，不能作为全套通过证据。
- `bash dev/distribution/check-package.sh LINE OUTPUT` 两线实际包通过。CLI 私有库 8403239 字节，3.5 和 4.1 标准包分别 14627679、14845680 字节。
- `python3.11 -B dev/release/baseline.py ARCHIVE RESULT --resources "2 cpu, tier1" --samples 20` 在本机 3.5 / JDK 11 完成 200 个计时样本，原始毫秒数见 [首测](startup-35-11.json)。冷组 version 1165 ms、plugins list 2027 ms 超过 1000 和 2000 ms。暖组未超限。并行构建干扰可能影响结果，需独占环境复测，不能用于判定版本回退。
- 4.1 / JDK 17 仅启动抽样。构建抽样首次缺 HOME，已修正传递并启动复测。两线六类构建及其余启动组合尚无完整可比基线，A22 保留阻塞。开发包使用提交前工作树，不能视为发布包。仅调整研发工具，用户命令不变。
