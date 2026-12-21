VALIDATE DATATUNNEL OPTIONS (
    jobId = 'orders',
    maxRetries = 0
)

SOURCE('h2') OPTIONS (
    datasource = 'crm',
    tableName = 'orders',
    syncMode = 'FULL',
    columns = ['id', 'amount']
)

SINK('h2') OPTIONS (
    datasource = 'crm',
    tableName = 'orders_stage',
    writeMode = 'APPEND',
    columns = ['id', 'amount']
);
