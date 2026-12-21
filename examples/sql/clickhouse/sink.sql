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

SINK('clickhouse') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 8123,
    databaseName = 'demo',
    tableName = 'orders_stage'
)
