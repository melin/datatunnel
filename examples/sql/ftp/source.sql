DATATUNNEL
SOURCE('ftp') OPTIONS (
    host = 'db.invalid',
    username = '${DT_USER}',
    password = '${DT_PASSWORD}',
    port = 22,
    protocol = 'SFTP',
    format = 'PARQUET',
    paths = ['/demo/orders/']
)

SINK('log') OPTIONS (numRows = 10)
