# TR-DOC-011 跨仓库验证记录

本文件仅用于测试草稿，不合并。关联 TASK-DOC-012 和 AC-TR-DOC-011-04、AC-TR-DOC-011-05。

- 产品输入 eb1afe6c8d8f84789135eb4fa9376d2fbc276503 只调整 MySQL 读取示例的换行。
- [首次运行](https://github.com/melin/datatunnel/actions/runs/50933494386) 在审批后创建[网站草稿](https://github.com/melin/datatunnel-website/pull/2)。网站提交 15cbaf145088e3790fd23ceb224cc03635350ac1 的 MySQL、SQL Source 和版本清单与本地生成结果完全一致。[网站检查](https://github.com/melin/datatunnel-website/actions/runs/50933887499)通过，未部署。
- [重复运行](https://github.com/melin/datatunnel/actions/runs/50934044906) 返回同一草稿。
- 恢复原始示例后仅保留本记录，用于验证空差异。预期无新网站提交或 PR。两仓库均不合并。
