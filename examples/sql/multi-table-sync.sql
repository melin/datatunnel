DATATUNNEL
SOURCE('mysql') OPTIONS (
    jdbcUrl = '${DT_JDBC_URL}',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    databaseName = 'demo',
    tableName = 'orders,orders_archive',
    columns = ['id', 'amount']
)

SINK('log') OPTIONS (numRows = 10)
