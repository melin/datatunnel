DATATUNNEL
SOURCE('elasticsearch') OPTIONS (
    nodes = 'es.invalid',
    resource = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
