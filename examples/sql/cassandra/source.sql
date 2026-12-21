DATATUNNEL
SOURCE('cassandra') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 9042,
    keyspace = 'demo',
    tableName = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
