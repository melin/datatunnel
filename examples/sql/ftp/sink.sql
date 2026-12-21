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

SINK('ftp') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 22,
    protocol = 'SFTP',
    format = 'PARQUET',
    path = '/demo/new-run/',
    compression = 'ZSTD',
    writeMode = 'APPEND'
)
