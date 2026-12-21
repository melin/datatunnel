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

SINK('mongodb') OPTIONS (
    connectionUri = 'mongodb://db.invalid:27017/',
    database = 'demo',
    collection = 'orders_stage'
)
