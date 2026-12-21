# TASK-DOC-011 独立手册与质量门禁

实现提交 `9409122a23c4db072abeb2ef28afc634a78c2ce8`。对应 TR-DOC-001、TR-DOC-007、TR-DOC-008 各自的第 01 项验收，设计为 TDS-DOC-001、TDS-DOC-007、TDS-DOC-008。

## 范围与评审

主仓库入口导航至开发版，保留 docs/planning 及所有可执行示例。网站锁定 [3353927](https://github.com/melin/datatunnel-website/commit/335392730e975c859c476e1696bc8c1a2d17b45a)，引用产品源码 4f07b24aa15ff070546bda3cedbc3118adfb6b86。复核 135 文件变更，103 项删除与入口和门禁一起切换，防止产生依赖缺失的中间提交。对照主干和网站，未发现丢页。只读 CI 不发布，不修改连接器、SQL、平台或写入语义。

## 主机回归

- 在临时目录用上述网站提交的 scripts/import.mjs 和 versions.json 重建迁移前的用户页，对照网站 docs，排除主题与 public 资源，预期全部相同。实际 103 页无差异，主仓库 22 份规划保留。
- `python3.11 -B dev/docs/generate.py --check`、`python3.11 -B dev/docs/check.py` 在相邻仓库和隔离检出均通过。103 页及 README 共 104 页，1164 个链接，38 个 SPI 服务加 JDBC 指南，86 个 SQL 文件。模拟改坏 MySQL 生成块，锁定检查拒绝脏副本，显式 --sync 恢复后 git diff 为空。
- `python3.11 -B -m unittest discover dev/docs` 13 项、`python3.11 -B -m unittest discover dev/compat` 5 项及 `tools/requirements/ci.sh quality` 37 项通过。校验错误版本、失效链接和锚点、方向、敏感值、生成漂移、完整矩阵触发与失败传播。已运行 validate、impact --changed、generate all 和提交范围检查。

## 边界

本记录覆盖主机验证。远程矩阵以 PR 对应提交的 GitHub Actions 为准。未在本机重新执行双 Spark 发行回放、真实外部数据源或网站部署。产品锁保证检出可复现，网站部署版本需独立核对。既有需求证据缺口和发行变更不由本任务关闭。
