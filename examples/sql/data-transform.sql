WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*'],
    sourceTempView = 'raw_orders'
)

TRANSFORM = "SELECT id, amount * 100 AS cents FROM raw_orders"

SINK('log') OPTIONS (numRows = 10)
