# 并排升级与回退

[手册](../README.md) › 部署

1. 记录当前发行包、Spark、Scala、JDK、驱动和插件版本。为旧配置单独做受限备份，保留密钥引用。新旧安装目录放在同一文件系统，禁止覆盖旧目录。
2. 将新版配置放入新版目录下独立的 settings 目录，从模板逐项迁移。分别设置运行线匹配的插件和驱动目录。调度器从 current 解析一次真实路径，将程序目录和 DATATUNNEL_CONF_DIR 固定到同一版本。先用新版绝对路径执行 version、doctor 和[只读示例](../../examples/sql/quick-start.sql)。
3. 暂停新提交与失败重试，等待在途作业结束。记录作业号、批次、目标分区、行数和提交凭据。若无法确认，保持暂停，按[写入恢复](../user-guide/synchronization.md)对账。
4. 确认没有在途写入后，在 current 的父目录创建临时链接，原子替换 current。以下示例适用于 Linux GNU mv，要求 current 原本是符号链接且 next 不存在。

```bash
test -L current && test -d releases/new/settings &&
  ln -s releases/new next && mv -Tf next current
```

5. 对照实际链接和配置后再跑只读示例。先放行一个可核对的批次，检查没有重复键或遗漏，再恢复调度。

## 切换失败时

重新暂停，核实集群最终状态和目标数据。结果未知时禁止切回、重提或覆盖。确认已写入的批次从下一批继续。核对旧配置与独立备份，必要时从备份恢复到独立目录。按同样方式将链接指回旧目录，复查 version、doctor、读样本与批次记录。切换程序不会回滚业务数据，任何数据修复须单独审批。
