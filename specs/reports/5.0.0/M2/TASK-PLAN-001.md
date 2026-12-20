# TASK-PLAN-001 · FR-PLAN-001

实现提交 `f3f1b4e20045b397b7f5eb2ccd7377cd05ad6817`，设计 TDS-CORE-001。

## 预期

请求可满足的读取与写入组合，核对计划说明策略来源、上限和目标保证。请求无法满足的幂等保障，核对列出能力缺口且不静默降级。

## 实测

请求 20 路并发时源 8、资源 6、目标 4 得出上限 4。仅支持 AT_LEAST_ONCE 时明确拒绝 IDEMPOTENT。

./mvnw -pl sdk clean verify 五项通过。能力由调用方提供，未探测外部数据库。
