DATATUNNEL
SOURCE('maxcompute') OPTIONS (
    projectName = 'demo',
    tableName = 'orders',
    endpoint = '${DT_ENDPOINT}',
    accessKeyId = '${DT_ACCESS_KEY}',
    secretAccessKey = '${DT_SECRET_KEY}'
)

SINK('log') OPTIONS (numRows = 10)
