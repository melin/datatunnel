DATATUNNEL
SOURCE('opensearch') OPTIONS (
    nodes = 'os.invalid',
    index = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
