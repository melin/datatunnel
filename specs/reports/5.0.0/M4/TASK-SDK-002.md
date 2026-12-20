# TASK-SDK-002 · FR-SDK-001

实现提交 `104ff9afb8e899908427ed6f171c9a786baf8430`，设计 TDS-SDK-001。

## 预期

生成 HELP、JSON Schema、中文参数表，核对类型、默认值、约束和方向一致且敏感值不展示。提交非法枚举项，核对校验结果与公开元数据一致。

## 实测

OptionChecks 验证方向、枚举、条件、默认值和敏感默认值隐藏，PluginChecks 对照 SQL HELP 并拒绝非法 mode 或缺少条件 start 的配置。

macOS arm64 本地 Spark 3.5.8 × JDK 11/17、4.1.2 × JDK 17/21。使用隔离目录编译并优先加载变更类，完整构件可用 bash dev/spark/verify.sh LINE BUNDLE 重放。未在 GitHub 或生产环境执行 M4。 旧插件仍沿用注解。首版条件限单字段相等，未验证第三方 UI 渲染。
