# ordersdataanalysis

Databricks Asset Bundle for the orders data analysis project.

## Contents

* `src/data_loading.py` – notebook that loads raw customer files from
  `/Volumes/certification_handson/bronze/raw_data/customers/` into `certification_handson.bronze.customers`
  using Auto Loader (incremental; already-loaded files are skipped).
* `resources/data_loading.job.yml` – job that runs the notebook on serverless compute.
* `databricks.yml` – bundle config (catalog `certification_handson`, schema `bronze`).

## Usage

```bash
cd ordersdataanalysis
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run data_loading_job -t dev
```

Deploy to production with `-t prod` (ideally from CI only).
