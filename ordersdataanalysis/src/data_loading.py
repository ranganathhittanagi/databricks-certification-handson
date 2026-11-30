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
dbutils.widgets.text("source_path", "/Volumes/certification_handson/bronze/raw_data/customers/", "Source path")
dbutils.widgets.text("file_format", "json", "File format (json / csv / parquet)")

catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")
source_path = dbutils.widgets.get("source_path")
file_format = dbutils.widgets.get("file_format")

target_table = f"`{catalog}`.`{schema}`.customers"
# Auto Loader state (inferred schema + processed-file checkpoint) lives next to the raw data, outside the customers folder
checkpoint_path = f"/Volumes/{catalog}/{schema}/raw_data/_checkpoints/customers"

spark.sql(f"USE CATALOG `{catalog}`")
spark.sql(f"USE SCHEMA `{schema}`")

print(f"Loading {file_format} files from {source_path} into {target_table}")

# COMMAND ----------

from pyspark.sql import functions as F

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
    customers_df.writeStream.option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target_table)
)
query.awaitTermination()

# COMMAND ----------

display(spark.sql(f"SELECT COUNT(*) AS row_count FROM {target_table}"))
display(spark.table(target_table).limit(10))
