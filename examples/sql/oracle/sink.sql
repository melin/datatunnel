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

SINK('oracle') OPTIONS (
    jdbcUrl = '${DT_JDBC_URL}',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'DEMO',
    tableName = 'ORDERS_STAGE',
    columns = ['id', 'amount'],
    writeMode = 'APPEND'
)
