"""Write valid orders to silver and invalid orders to quarantine. Used by batch and streaming."""
from pyspark.sql import functions as F


def write_orders(spark, valid_df, invalid_df, batch_id, target_schema):
    # Valid rows: insert only the order_ids that silver does not have yet,
    # so running the same batch twice does not create duplicates
    valid_df.createOrReplaceTempView("valid_orders")
    spark.sql(f"""
        MERGE INTO {target_schema}.silver_orders AS target
        USING valid_orders AS source
        ON target.order_id = source.order_id
        WHEN NOT MATCHED THEN INSERT *
    """)

    # Invalid rows: remove this batch first, then add it again (safe to re-run)
    spark.sql(f"DELETE FROM {target_schema}.quarantine_orders WHERE batch_id = '{batch_id}'")
    (invalid_df.withColumn("quarantined_at", F.current_timestamp())
     .write.mode("append")
     .saveAsTable(f"{target_schema}.quarantine_orders"))
