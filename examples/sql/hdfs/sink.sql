WITH orders AS (
    SELECT
        1 AS id,
        10.20 AS amount
)
DATATUNNEL
SOURCE('spark') OPTIONS (
    tableName = 'orders',
    columns = ['*']
)

SINK('hdfs') OPTIONS (
    format = 'PARQUET',
    path = 'hdfs:///demo/new-run/',
    compression = 'ZSTD',
    writeMode = 'APPEND'
)
