WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*']
)

SINK('redis') OPTIONS (
    host = 'redis.invalid',
    table = 'orders_stage',
    keyColumn = 'id',
    valueColumn = 'amount'
)
