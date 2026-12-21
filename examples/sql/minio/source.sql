DATATUNNEL
SOURCE('minio') OPTIONS (
    endpoint = '${DT_ENDPOINT}',
    region = '${DT_REGION}',
    accessKey = '${DT_ACCESS_KEY}',
    secretKey = '${DT_SECRET_KEY}',
    sslEnabled = true,
    format = 'PARQUET',
    paths = ['s3a://demo-bucket/demo/orders/']
)

SINK('log') OPTIONS (numRows = 10)
