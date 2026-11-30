# ordersdataanalysis

Databricks Asset Bundle for the orders data analysis project.

## Contents

* `src/bronze_data_loading.py` – notebook that loads raw JSON files from
  `/Volumes/certification_handson/bronze/raw_data/` into bronze tables:
  * `customers` – Auto Loader (incremental)
  * `orders` – `COPY INTO` (incremental, idempotent)
  * `products` – `read_files` + `CREATE OR REPLACE TABLE` (full refresh)
* `src/silver_data_enrich.py` – notebook that cleans the bronze tables and builds
  `certification_handson.silver.orders_enriched` (order lines + customer + product),
  `customers_enriched` (+ order stats) and `products_enriched` (+ sales stats). Full refresh.
* `resources/data_loading.job.yml` – job that runs bronze loading, then silver enrichment, on serverless compute.
* `databricks.yml` – bundle config (catalog `certification_handson`, schema `bronze`).

## Usage

```bash
cd ordersdataanalysis
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run data_loading_job -t dev
```

Deploy to production with `-t prod` (ideally from CI only).
