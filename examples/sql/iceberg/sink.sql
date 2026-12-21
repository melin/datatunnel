DATATUNNEL
SOURCE('kafka') OPTIONS (
    servers = 'broker.invalid:9092',
    subscribe = 'demo',
    format = 'text',
    checkpointLocation = 'hdfs:///demo/checkpoint/'
)

SINK('iceberg') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders'
)
