## 使用场景

说明调用者、现状和可观察结果。非功能要求写明负载、阈值和单位。技术要求写明可重复的环境。

## 规则、异常与非目标

填写边界、兼容约束和明确不支持的行为。

## 验收标准

复制下方示例并去掉外层四反引号，按序补齐异常和边界。草稿示意不计入覆盖率。

````markdown
### AC-{{id}}-01 正常路径

```yaml
required: true
verification: [integration]
environments: [spark-3.5-jdk11, spark-3.5-jdk17, spark-4.1-jdk17, spark-4.1-jdk21]
```

**Given** 写明可复现的初始状态。

**When** 指定动作。

**Then** 列出可独立断言的预期结果。
````
