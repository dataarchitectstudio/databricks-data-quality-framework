"""Column definitions shared by the notebooks."""

# Columns as they arrive from the source system
ORDER_SOURCE_SCHEMA = (
    "order_id STRING, customer_id STRING, order_amount DOUBLE, "
    "order_status STRING, customer_email STRING, order_timestamp TIMESTAMP"
)

# Columns of the bronze and silver tables: the source columns plus the batch id
ORDER_TABLE_SCHEMA = ORDER_SOURCE_SCHEMA + ", batch_id STRING"
