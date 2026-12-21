DATATUNNEL
SOURCE('hdfs') OPTIONS (
    format = 'PARQUET',
    paths = ['hdfs:///demo/orders/']
)

SINK('log') OPTIONS (numRows = 10)
