DATATUNNEL
SOURCE('kafka') OPTIONS (
    servers = 'broker.invalid:9092',
    subscribe = 'demo',
    format = 'text',
    checkpointLocation = 'hdfs:///demo/checkpoint/'
)

SINK('hive') OPTIONS (
    databaseName = 'demo',
    tableName = 'orders_stage',
    writeMode = 'APPEND'
)
