# 跨仓库维护用户手册

[网站源码](https://github.com/melin/datatunnel-website) 的 `docs/` 是开发版手册的唯一来源，历史版在网站的 `history/`。产品仓库保留入口、规划、可执行示例和生成器。旧规格和验收记录中的手册路径按当时的提交解释。不要在网站重新运行面向迁移前目录的全量导入脚本。

## 复现当前门禁

在产品根目录执行。开发环境使用 Python 3.11。默认读取同级 datatunnel-website，也可把 DT_WEBSITE 指向单独的干净检出目录。CI 按 [manual.lock](manual.lock) 检出网站完整提交，不追踪浮动分支，不运行网站代码。产品检出需要包含网站 versions.json 引用的源码历史。

```bash
export DT_WEBSITE="$(mktemp -d)/website"
git clone --no-checkout https://github.com/melin/datatunnel-website.git "$DT_WEBSITE"
git -C "$DT_WEBSITE" checkout --detach "$(cat dev/docs/manual.lock)"
python3.11 -B dev/docs/generate.py --check
python3.11 -B dev/docs/check.py
python3.11 -B -m unittest discover dev/docs
```

检查失败时先核对两端提交和路径，禁止用最新网站替代缺失的提交。常规生成命令只写产品 README，外部手册漂移会报错。

## 同步一个用户可见改动

1. 先在产品短分支整理并提交代码和 examples。网站另建分支，保留现有手写内容。将 DT_WEBSITE 指向该工作区。更新网站 versions.json 中 main 的 revision，使用包含相关源码与示例的产品完整提交。该提交须能在产品仓库解析，先固定源码再回填网站锁，避免循环依赖。
2. 修改网站对应页面，新增 SPI 服务要补齐独立页和示例。运行 `python3.11 -B dev/docs/generate.py --sync`，仅更新生成块和对应源码链接。检查两端差异及方向、版本、依赖、风险。网站按其说明独立构建和验证，提交后确认远端可检出。
3. 在产品分支执行 `git -C "$DT_WEBSITE" rev-parse HEAD > dev/docs/manual.lock`，运行上面的三项检查及受影响的示例回放。PR 列出对应网站提交和实测结果。网站发布与产品合并分开授权。更新产品锁不会触发网站发布。
