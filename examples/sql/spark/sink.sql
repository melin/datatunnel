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

SINK('spark') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders_stage',
    writeMode = 'APPEND'
)
