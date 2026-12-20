# JobSpec JSON

[DataTunnel](../../README.md) › [手册](../README.md) › JobSpec JSON

以下是[订单 Job SQL](../sql/job-sql.md)的等价输入。specVersion 是字符串，maxRetries 是数值，sinks 是长度为一的数组。字段名和类型都要匹配。

<!-- GENERATED:examples/json/orders.json:BEGIN -->
```json
{
  "specVersion": "1.0",
  "jobId": "orders",
  "options": {
    "maxRetries": 0
  },
  "source": {
    "type": "h2",
    "options": {
      "datasource": "crm",
      "columns": [
        "id",
        "amount"
      ],
      "tableName": "orders",
      "syncMode": "FULL"
    }
  },
  "sinks": [
    {
      "type": "h2",
      "options": {
        "datasource": "crm",
        "columns": [
          "id",
          "amount"
        ],
        "tableName": "orders_stage",
        "writeMode": "APPEND"
      }
    }
  ]
}
```
<!-- GENERATED:examples/json/orders.json:END -->

执行[CLI 预检](cli.md)，期望 read 为 FULL、write 包含 APPEND。拒绝未知字段、缺失连接和两端列清单不一致。SQL 与 JSON 表示同一个任务，不能对同一目标连续执行。

---

[连接器](../connectors/README.md) · [故障排查](../user-guide/troubleshooting.md)
