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

SINK('redshift') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    schemaName = 'public',
    region = '${DT_REGION}',
    tempdir = 's3a://demo-bucket/temp/',
    accessKeyId = '${DT_ACCESS_KEY}',
    secretAccessKey = '${DT_SECRET_KEY}',
    iamRole = '${DT_ROLE}',
    databaseName = 'demo',
    tableName = 'orders_stage'
)
