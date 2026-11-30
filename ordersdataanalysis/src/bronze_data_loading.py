# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze data loading: raw files → bronze tables
# MAGIC
# MAGIC Loads raw JSON files from the `raw_data` volume into bronze Delta tables, using a different
# MAGIC ingestion method per table:
# MAGIC
# MAGIC | Table | Method | Behaviour |
# MAGIC |---|---|---|
# MAGIC | `customers` | Auto Loader (`cloudFiles`) | Incremental: only new files, tracked in a checkpoint |
# MAGIC | `orders` | `COPY INTO` | Incremental: idempotent, already-loaded files are skipped |
# MAGIC | `products` | `read_files` + `CREATE OR REPLACE TABLE` | Full refresh on every run |
# MAGIC
# MAGIC Every table gets two audit columns: `_source_file` and `_ingested_at`.

# COMMAND ----------

dbutils.widgets.text("catalog", "certification_handson", "Catalog")
dbutils.widgets.text("schema", "bronze", "Schema")
dbutils.widgets.text("source_path_base", "/Volumes/certification_handson/bronze/raw_data", "Raw data path")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_path_base = dbutils.widgets.get("source_path_base").rstrip("/")

# Auto Loader state (inferred schema + processed-file checkpoint) lives next to the raw data folders
checkpoint_base = f"{source_path_base}/_checkpoints"

spark.sql(f"USE CATALOG `{catalog}`")
spark.sql(f"USE SCHEMA `{schema}`")

print(f"Target: {catalog}.{schema} | Source: {source_path_base}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Customers — Auto Loader

# COMMAND ----------

from pyspark.sql import functions as F

customers_source = f"{source_path_base}/customers"
customers_checkpoint = f"{checkpoint_base}/customers"

customers_df = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{customers_checkpoint}/_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(customers_source)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

query = (
    customers_df.writeStream.option("checkpointLocation", customers_checkpoint)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("customers")
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Orders — COPY INTO
# MAGIC
# MAGIC `COPY INTO` needs the target table to exist. `CREATE TABLE IF NOT EXISTS orders` creates an empty,
# MAGIC schemaless Delta table the first time, and `mergeSchema` lets `COPY INTO` set its columns.
# MAGIC Files that were already loaded are skipped on later runs.

# COMMAND ----------

spark.sql("CREATE TABLE IF NOT EXISTS orders")

orders_result = spark.sql(f"""
    COPY INTO orders
    FROM (
      SELECT
        * EXCEPT (order_ts, payment, items, total_amount),
        try_cast(order_ts AS TIMESTAMP) AS order_ts,
        CAST(payment AS STRUCT<method: STRING, card_last4: STRING>) AS payment,
        CAST(items AS ARRAY<STRUCT<product_id: STRING, qty: INT, unit_price: DECIMAL(10,2)>>) AS items,
        try_cast(total_amount AS DECIMAL(12,2)) AS total_amount,
        _metadata.file_path AS _source_file,
        current_timestamp() AS _ingested_at
      FROM '{source_path_base}/orders/'
    )
    FILEFORMAT = JSON
    FORMAT_OPTIONS ('inferSchema' = 'true')
    COPY_OPTIONS ('mergeSchema' = 'true')
""")
display(orders_result)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Products — read_files (full refresh)

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE products AS
    SELECT
      *,
      _metadata.file_path AS _source_file,
      current_timestamp() AS _ingested_at
    FROM read_files(
      '{source_path_base}/products/',
      format => 'json',
      multiLine => true
    )
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

display(
    spark.sql("""
        SELECT 'customers' AS table_name, COUNT(*) AS row_count FROM customers
        UNION ALL
        SELECT 'orders', COUNT(*) FROM orders
        UNION ALL
        SELECT 'products', COUNT(*) FROM products
    """)
)
