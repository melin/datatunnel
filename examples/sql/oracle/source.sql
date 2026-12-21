DATATUNNEL
SOURCE('oracle') OPTIONS (
    jdbcUrl = '${DT_JDBC_URL}',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'DEMO',
    tableName = 'ORDERS',
    columns = ['id', 'amount']
)

SINK('log') OPTIONS (numRows = 10)
