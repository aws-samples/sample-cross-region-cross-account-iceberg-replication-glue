-- Source Iceberg table DDL for Amazon Athena (Account A, eu-west-1)
-- Run this in Amazon Athena connected to Account A's AWS Glue Data Catalog

CREATE TABLE IF NOT EXISTS finance.transactions (
    customer_id     STRING   COMMENT 'Unique customer identifier',
    order_amount    BIGINT   COMMENT 'Order value in base currency units',
    category        STRING   COMMENT 'Product category',
    transaction_id  STRING   COMMENT 'Unique transaction reference'
)
LOCATION 's3://iceberg-target-bucket-<ACCOUNT-A>-eu-west-1/finance/transactions/'
TBLPROPERTIES (
    'table_type'        = 'ICEBERG',
    'format'            = 'parquet',
    'write_compression' = 'snappy'
);

-- Sample data (15 records)
-- CUST-001 and CUST-007 appear with multiple transaction IDs
-- to demonstrate MERGE upsert behavior on composite key

INSERT INTO finance.transactions
    (customer_id, order_amount, category, transaction_id)
VALUES
    ('CUST-001',  8500,  'Electronics',   'TXN-20240315-001'),
    ('CUST-002',  15200, 'Apparel',       'TXN-20240315-002'),
    ('CUST-003',  3200,  'Home & Garden', 'TXN-20240315-003'),
    ('CUST-004',  27800, 'Electronics',   'TXN-20240315-004'),
    ('CUST-005',  950,   'Books',         'TXN-20240315-005'),
    ('CUST-006',  62000, 'Jewellery',     'TXN-20240315-006'),
    ('CUST-007',  4100,  'Sports',        'TXN-20240316-001'),
    ('CUST-008',  18900, 'Automotive',    'TXN-20240316-002'),
    ('CUST-009',  7350,  'Electronics',   'TXN-20240316-003'),
    ('CUST-010',  2200,  'Books',         'TXN-20240316-004'),
    ('CUST-011',  33400, 'Home & Garden', 'TXN-20240316-005'),
    ('CUST-012',  11500, 'Apparel',       'TXN-20240316-006'),
    ('CUST-013',  45000, 'Electronics',   'TXN-20240316-007'),
    ('CUST-001',  9200,  'Electronics',   'TXN-20240317-001'),
    ('CUST-007',  5600,  'Sports',        'TXN-20240317-002');
