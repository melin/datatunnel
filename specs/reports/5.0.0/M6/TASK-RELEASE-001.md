# TASK-RELEASE-001 · TR-RELEASE-001

实现提交 `15f0e0935389a893d3bb8204690b3e935e8cb378`，设计 TDS-RELEASE-001。

## 预期

仅使用候选包在干净环境安装与查询，核对指纹、许可证、二进制范围和 SDK 坐标完整。引入另一 Spark 构件，核对安装检查拒绝冲突。

## 实测

四组离线安装和插件查询通过，核对内嵌 Apache-2.0、SDK 坐标和外部依赖摘要。混入异线 ZIP、额外 JAR 和缺依赖均拒绝。

构建提交 f82d2e3c4a79d217330e71ec53eae359d5738660。按 dev/release/README.md 执行 build.sh 和 check.py，3.5 与 4.1 的 SHA256SUMS 摘要为 baad845f63ab47a4610381a91a9ea5d4c7b84f37f51a4de4df41baa91d528777、b1b0f7596f50a73fa3cca012043c2ce6d7d4704b0aeaa2663bd8f57693004ce8。发现 27 和 20 个名称，非认证数量。第三方依赖由外部提供，未发布。
