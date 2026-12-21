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

SINK('maxcompute') OPTIONS (
    projectName = 'demo',
    tableName = 'orders_stage',
    endpoint = '${DT_ENDPOINT}',
    accessKeyId = '${DT_ACCESS_KEY}',
    secretAccessKey = '${DT_SECRET_KEY}',
    writeMode = 'APPEND'
)
