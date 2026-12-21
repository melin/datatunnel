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

SINK('opensearch') OPTIONS (
    nodes = 'os.invalid',
    index = 'orders_stage'
)
