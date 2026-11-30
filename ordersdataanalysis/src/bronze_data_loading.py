# Databricks notebook source
# MAGIC %md
# MAGIC # Data loading: raw customers → bronze.customers
# MAGIC
# MAGIC Incrementally loads raw customer files from a Unity Catalog volume into a bronze Delta table
# MAGIC using Auto Loader. Each run picks up only files that have not been loaded before
# MAGIC (tracked in the checkpoint), then stops (`availableNow` trigger).

# COMMAND ----------

dbutils.widgets.text("catalog", "certification_handson", "Catalog")
dbutils.widgets.text("schema", "bronze", "Schema")
dbutils.widgets.text("source_path_base", "/Volumes/certification_handson/bronze/raw_data/", "Source path")
dbutils.widgets.text("file_format", "json", "File format (json / csv / parquet)")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_path_base = dbutils.widgets.get("source_path_base")
file_format = dbutils.widgets.get("file_format")

target_table = f"`{catalog}`.`{schema}`.customers"
# Auto Loader state (inferred schema + processed-file checkpoint) lives next to the raw data, outside the customers folder
checkpoint_path = f"/Volumes/{catalog}/{schema}/raw_data/_checkpoints/customers"

spark.sql(f"USE CATALOG `{catalog}`")
spark.sql(f"USE SCHEMA `{schema}`")


# COMMAND ----------

# MAGIC %md
# MAGIC customers data using Autoloader

# COMMAND ----------

# customers 
from pyspark.sql import functions as F
file_format = 'json'

source_path = source_path_base + "/customers"
target_table = "customers"
checkpoint_path = source_path_base + "/_checkpoints/customers"

print(f"Loading {file_format} files from {source_path} into {target_table}")

reader = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", file_format)
    .option("cloudFiles.schemaLocation", f"{checkpoint_path}/_schema")
    .option("cloudFiles.inferColumnTypes", "true")
)
if file_format == "csv":
    reader = reader.option("header", "true")

customers_df = (
    reader.load(source_path)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

query = (
    customers_df
    .writeStream
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target_table)
)
query.awaitTermination()

# COMMAND ----------

display(spark.sql(f"SELECT COUNT(*) AS row_count FROM {target_table}"))
display(spark.table(target_table).limit(10))

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC COPY INTO orders
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     * EXCEPT (order_ts, payment, items, total_amount),
# MAGIC     try_cast(order_ts AS TIMESTAMP) AS order_ts,
# MAGIC     CAST(payment AS STRUCT<method: STRING, card_last4: STRING>) AS payment,
# MAGIC     CAST(items AS ARRAY<STRUCT<product_id: STRING, qty: INT, unit_price: DECIMAL(10,2)>>) AS items,
# MAGIC     try_cast(total_amount AS DECIMAL(12,2)) AS total_amount
# MAGIC   FROM '/Volumes/certification_handson/bronze/raw_data/orders/'
# MAGIC )
# MAGIC FILEFORMAT = JSON
# MAGIC FORMAT_OPTIONS ('inferSchema' = 'true')
# MAGIC COPY_OPTIONS ('mergeSchema' = 'true', 'overwrite' = 'true');

# COMMAND ----------

# DBTITLE 1,Load products
# MAGIC %sql
# MAGIC INSERT OVERWRITE TABLE products BY NAME
# MAGIC select *, _metadata.file_path AS _source_file, current_timestamp() AS _ingest_ts 
# MAGIC from read_files('/Volumes/certification_handson/bronze/raw_data/products/', format => 'json', multiLine => true);

# COMMAND ----------

# MAGIC %sql
# MAGIC --select * from orders limit 10
# MAGIC --select * from read_files('/Volumes/certification_handson/bronze/raw_data/orders/') limit 5
# MAGIC select * from products;

# COMMAND ----------

