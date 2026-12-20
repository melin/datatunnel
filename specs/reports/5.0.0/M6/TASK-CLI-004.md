# TASK-CLI-004 · FR-CLI-003

实现提交 `165edfec5a5a763c677d162c8ef6142bffc7feb6`，设计 TDS-CLI-003。

## 预期

按规范名排序输出别名、版本、来源、读写方向及认证状态。另需安装别名冲突插件或移除可选驱动，确认冲突退出非零，缺依赖的方向明确不可用，不借其他版本的认证。

## 实测

四组各验证单向 sample、log 和 MySQL 方向，缺少驱动显示 MISSING_DRIVER，别名冲突非零退出。

双线 clean verify 后用 dev/spark/pack.py --freeze 提取开发包。执行 python3.11 dev/cli/plugins.py BUNDLE。无匹配认证数据，均为 UNVERIFIED。驱动检查仅覆盖已登记的文件名，不能代替实际连接认证。
