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

SINK('kafka') OPTIONS (
    servers = 'broker.invalid:9092',
    topic = 'demo_out'
)
