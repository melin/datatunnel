# TASK-DOC-012 · TR-DOC-011 独立手册工程化

TDS-DOC-011，TC-DOC-012，AC-TR-DOC-011-01 至 AC-TR-DOC-011-06。产品实现 ac23f6f05e62290828e66b49d2bd626eeaea2980。网站实现 2d80bcc97ebe1e23184205e0c97931b23f452db4。

## 预期和实测

- 网站 PR 只读，构建两版并校验导航。npm test、npm run build:versions、python3 scripts/links.py、npm run test:site 在主机通过。212 个 HTML 文件，14564 条内部引用。Chromium 验证中文检索、版本切换及缺页回退和七种屏宽。旧导入脚本已移除。网站 [Manual 工作流](https://github.com/melin/datatunnel-website/actions/runs/50836447166) 成功。
- 产品生成应无漂移。python3.11 -B dev/docs/generate.py 和 python3.11 -B dev/docs/check.py 通过，104 页、1164 条本地链接、38 个服务、86 个 SQL 文件。python3.11 -B -m unittest discover dev/docs 通过 16 项，同命令 dev/compat 通过 5 项，tools/requirements/ci.sh quality 通过 37 项。
- 预期只改引用变化输入的页面。隔离副本修改 MySQL 读取 SQL 后，连接器页、SQL Source 页和 versions.json 变化，重复执行无差异。模拟 GitHub 接口验证空差异、创建草稿、去重、路径及版本限制。网站在临时副本测试归档和历史保护。

## 评审与边界

无产品运行时、SQL 语义或用户操作变化，两条 Spark 线共用手册工具，无需改写 README 和用户示例。产品 PR 的远端结果以最新检查为准。未配置跨仓库令牌，未实际运行带写权限的工作流、冻结正式版本、部署 Pages 或线上回滚。批准启用前需独立验证环境权限和构件。网站锁依赖上述提交长期可检出，合并时保留提交或重新锁定后验证。撤回可分别关闭草稿，合并后需在短分支回退两端并重新校验锁。
