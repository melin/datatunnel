DATATUNNEL
SOURCE('mongodb') OPTIONS (
    connectionUri = 'mongodb://db.invalid:27017/',
    database = 'demo',
    collection = 'orders'
)

SINK('log') OPTIONS (numRows = 10)
