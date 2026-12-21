---
schemaVersion: '1.0'
id: TDS-DOC-011
type: design
title: 独立手册工程化
domain: DOC
revision: 1
targetVersion: 5.0.0
status: APPROVED
requirements:
- TR-DOC-011
references:
- docs/planning/documentation-engineering.md
---

# TDS-DOC-011 · 独立手册工程化

## 工作流与边界

- AC-TR-DOC-011-01、02、03。网站检出后用 npm ci 和 VitePress 按清单逐版本构建。检查生成 HTML 的站内路径及锚点，Chromium 回放搜索、窄屏目录和版本导航。PR 只读。部署任务仅限已启用的 main，交付同一已验证产物，失败保留旧站。撤回时从已审查的回退提交重建。旧全量导入下线。
- AC-TR-DOC-011-04、05。产品先提交输入，基于固定产品 SHA 与网站 main 在隔离副本计算生成段差异。未变化不写文件，变更页更新来源。生成阶段不持有写令牌，写入阶段仅允许开发版 Markdown 及版本清单，使用可去重的分支和草稿。网站验证后按原有流程回填 manual.lock。缺少权限或引用失效时停止，保留可检查的差异，不自动合并。
- AC-TR-DOC-011-06。归档只新增 history 下尚不存在的版本目录，保留来源提交；检查既有历史与清单不被改写。推荐版独立调整。先在临时副本做正反例，真实冻结另行授权。

两条 Spark 线共用该流程。部署环境权限、跨仓库写入及线上回滚需要单独实测，主机检查不可代替。
