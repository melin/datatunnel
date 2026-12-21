DATATUNNEL
SOURCE('doris') OPTIONS (
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    feEnpoints = 'fe.invalid:8030',
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
