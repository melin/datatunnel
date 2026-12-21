DATATUNNEL
SOURCE('spark') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
