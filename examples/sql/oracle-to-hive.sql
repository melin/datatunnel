DATATUNNEL
SOURCE('oracle') OPTIONS (
    jdbcUrl = '${DT_JDBC_URL}',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'DEMO',
    tableName = 'ORDERS',
    columns = ['id', 'amount']
)

SINK('hive') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders_stage',
    writeMode = 'APPEND'
)
