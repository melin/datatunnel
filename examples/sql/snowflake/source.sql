DATATUNNEL
SOURCE('snowflake') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'PUBLIC',
    warehouse = 'DEMO',
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
