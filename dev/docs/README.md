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

1. 先提交产品短分支的代码、README 和 examples。新增 SPI 服务先在网站独立分支补齐手写页和生成标记。将 DT_WEBSITE 指向网站干净的开发分支副本。
2. 执行 `python3.11 -B dev/docs/sync.py --payload /tmp/manual.json` 预览差异。省略 --payload 会写入副本。核对生成段、方向、默认值、风险和来源链接。versions.json 的 main.revision 记录本次产品提交，pageRevisions 保留未变页的旧来源。手工改动源码引用时也要核对该页的覆盖值。历史版归档遵循网站 README，另行授权。
3. 网站分支通过验证后执行 `git -C "$DT_WEBSITE" rev-parse HEAD > dev/docs/manual.lock`，提交产品锁并重新运行上述检查和受影响示例。确保该网站提交长期可检出。合并、发布分别授权。

## 自动创建草稿

在工作流进入 master 后，由维护者在 master 手动触发 Manual draft，输入同仓、目标为 master 的开放 PR 编号。先审查输入提交。只读作业生成 JSON 构件，独立作业只从 master 读取写入脚本。启用前需单独授权配置 manual-sync 环境，限制到 master，启用审批并设置仅对网站有 Contents 和 Pull requests 写权限的 DT_WEBSITE_TOKEN。审批前检查构件和来源，禁止使用仓库级通用凭据。

空差异不写入。以产品完整 SHA 去重，已有 PR（含已关闭）返回原链接。若中断后只剩分支，重试仅接受相同基线和文件树。网站 main 前移时重新生成。权限不足时检查构件，按上述本地步骤复现。撤回时关闭未合并草稿，已合并改动通过独立回退 PR 恢复，两端重新核对锁。
