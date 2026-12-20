# TASK-EXPORT-001 · FR-EXPORT-001

实现提交 `81ba95152305a4eb2ef9d6f2ad7e881d2013f4d8`，设计 TDS-CONN-002。

## 预期

分别执行 CSV、JSON、TXT、XLSX 导出并独立解析，核对各格式行数、字段值和表头符合配置。提供不支持的后缀，核对给出格式错误并保留既有文件。

## 实测

独立解析 CSV、JSON、TXT 和 XLSX 核对逗号、中文和 XML 特殊字符，CSV 与工作簿带表头，文本和 JSON 两条记录，未知后缀保留已有文件。

按 dev/spark/verify.sh 运行 ExportChecks 和 exports.py，Spark 3.5.8 JDK11/17 及 4.1.2 JDK17/21 均通过。本地小表，TXT 为单文本列。无外部 Excel 插件时生成单工作表文本单元格，不能向旧工作簿追加。未测外部 Excel 插件、远程文件系统或超大文件。
