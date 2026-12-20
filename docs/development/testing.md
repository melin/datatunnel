# 验证与贡献

[DataTunnel](../../README.md) › [手册](../README.md) › 验证与贡献

仓库根执行以下命令。生成器仅刷新标记块，新增服务需先建立页面。

```bash
python3.11 -B dev/docs/generate.py
python3.11 -B dev/docs/check.py
python3.11 -B -m unittest discover dev/docs
python3.11 -B -m unittest discover dev/compat
bash dev/docs/run.sh "$OUT/3.5/bundle"
python3.11 -B dev/cli/check.py "$OUT/3.5/bundle"
```

用另一条线重复运行示例。完整回归见[矩阵说明](../../dev/spark/README.md)。区分解析、预检、执行和核对。补充真实服务验证时仅提交脱敏摘要、方向与版本。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
