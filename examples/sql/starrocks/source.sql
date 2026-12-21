DATATUNNEL
SOURCE('starrocks') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 9030,
    feEnpoints = 'fe.invalid:8030',
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
