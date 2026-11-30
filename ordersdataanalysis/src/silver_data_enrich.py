# Databricks notebook source
# MAGIC %md
# MAGIC # Silver data enrichment: bronze → silver
# MAGIC
# MAGIC Cleans the bronze tables and builds three enriched silver tables (full refresh on every run):
# MAGIC
# MAGIC | Silver table | Grain | Contents |
# MAGIC |---|---|---|
# MAGIC | `orders_enriched` | one row per order line (item) | order + line amount + customer and product attributes |
# MAGIC | `customers_enriched` | one row per customer | customer + order stats (count, total spent, first/last order) |
# MAGIC | `products_enriched` | one row per product | product + sales stats (units sold, revenue, number of orders) |
# MAGIC
# MAGIC Cleaning applied to every bronze table: drop rows with a null key, keep the latest record per key,
# MAGIC trim string columns, drop bronze audit columns.
# MAGIC
# MAGIC **Assumed key columns:** `orders.order_id`, `orders.customer_id`, `customers.customer_id`, `products.product_id`.

# COMMAND ----------

dbutils.widgets.text("catalog", "certification_handson", "Catalog")
dbutils.widgets.text("schema", "bronze", "Bronze (source) schema")
dbutils.widgets.text("silver_schema", "silver", "Silver (target) schema")

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("schema")
silver_schema = dbutils.widgets.get("silver_schema")

bronze = f"`{catalog}`.`{bronze_schema}`"
silver = f"`{catalog}`.`{silver_schema}`"

print(f"Source: {bronze} | Target: {silver}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helpers

# COMMAND ----------

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

BRONZE_AUDIT_COLUMNS = ["_source_file", "_ingested_at", "_rescued_data"]


def clean(df: DataFrame, key: str) -> DataFrame:
    """Drop null keys, keep the latest record per key, trim strings, drop bronze audit columns."""
    order_col = F.col("_ingested_at").desc() if "_ingested_at" in df.columns else F.lit(1)
    latest = Window.partitionBy(key).orderBy(order_col)
    df = (
        df.filter(F.col(key).isNotNull())
        .withColumn("_rn", F.row_number().over(latest))
        .filter("_rn = 1")
        .drop("_rn")
    )
    df = df.select(
        [F.trim(F.col(f.name)).alias(f.name) if isinstance(f.dataType, StringType) else F.col(f.name) for f in df.schema]
    )
    return df.drop(*[c for c in BRONZE_AUDIT_COLUMNS if c in df.columns])


def with_prefix(df: DataFrame, prefix: str, key: str) -> DataFrame:
    """Prefix columns (except the join key) so they don't collide after a join, e.g. name -> customer_name."""
    return df.select([F.col(c).alias(c if c == key or c.startswith(prefix) else f"{prefix}{c}") for c in df.columns])


def write_silver(df: DataFrame, table: str) -> None:
    (
        df.withColumn("_processed_at", F.current_timestamp())
        .write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(f"{silver}.{table}")
    )
    print(f"Wrote {silver}.{table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clean bronze tables

# COMMAND ----------

customers = clean(spark.table(f"{bronze}.customers"), key="customer_id")
products = clean(spark.table(f"{bronze}.products"), key="product_id")
orders = clean(spark.table(f"{bronze}.orders"), key="order_id").withColumn("order_date", F.to_date("order_ts"))

# One row per item in each order
order_lines = (
    orders.select("*", F.posexplode_outer("items").alias("line_number", "item"))
    .select(
        "*",
        F.col("item.product_id").alias("product_id"),
        F.col("item.qty").alias("qty"),
        F.col("item.unit_price").alias("unit_price"),
        (F.col("item.qty") * F.col("item.unit_price")).cast("decimal(12,2)").alias("line_amount"),
    )
    .drop("items", "item")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## orders_enriched

# COMMAND ----------

orders_enriched = order_lines.join(with_prefix(customers, "customer_", "customer_id"), "customer_id", "left").join(
    with_prefix(products, "product_", "product_id"), "product_id", "left"
)

write_silver(orders_enriched, "orders_enriched")

# COMMAND ----------

# MAGIC %md
# MAGIC ## customers_enriched

# COMMAND ----------

customer_order_stats = orders.groupBy("customer_id").agg(
    F.countDistinct("order_id").alias("order_count"),
    F.sum("total_amount").alias("total_spent"),
    F.min("order_ts").alias("first_order_ts"),
    F.max("order_ts").alias("last_order_ts"),
)

customers_enriched = (
    customers.join(customer_order_stats, "customer_id", "left")
    .fillna({"order_count": 0})
    .withColumn("total_spent", F.coalesce("total_spent", F.lit(0).cast("decimal(12,2)")))
)

write_silver(customers_enriched, "customers_enriched")

# COMMAND ----------

# MAGIC %md
# MAGIC ## products_enriched

# COMMAND ----------

product_sales_stats = (
    order_lines.filter(F.col("product_id").isNotNull())
    .groupBy("product_id")
    .agg(
        F.sum("qty").alias("units_sold"),
        F.sum("line_amount").alias("revenue"),
        F.countDistinct("order_id").alias("order_count"),
    )
)

products_enriched = (
    products.join(product_sales_stats, "product_id", "left")
    .fillna({"units_sold": 0, "order_count": 0})
    .withColumn("revenue", F.coalesce("revenue", F.lit(0).cast("decimal(22,2)")))
)

write_silver(products_enriched, "products_enriched")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT 'orders_enriched' AS table_name, COUNT(*) AS row_count FROM {silver}.orders_enriched
        UNION ALL
        SELECT 'customers_enriched', COUNT(*) FROM {silver}.customers_enriched
        UNION ALL
        SELECT 'products_enriched', COUNT(*) FROM {silver}.products_enriched
    """)
)
