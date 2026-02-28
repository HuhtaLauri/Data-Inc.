# dbt Project

This dbt project lives in `dbt/` and uses DuckDB as the warehouse.

Key idea: raw data is file-backed under `data/raw/<env>/...`, so `on-run-start`
creates a small set of `raw.*` views that point at the partitioned CSV files.
Then staging models can use `source('raw', ...)` normally.

## Run Locally

Install dbt with DuckDB support (one-time):

```bash
python3 -m pip install "dbt-duckdb>=1.8,<2"
```

Set dbt to use the repo-local profiles:

```bash
export DBT_PROFILES_DIR=./dbt
```

Optional: override default paths using env vars:

- `DATAINC_RAW_ROOT` (default: `data/raw`)
- `DATAINC_DUCKDB_DEV_PATH` (default: `warehouse/dev.duckdb`)
- `DATAINC_DUCKDB_STAGING_PATH` (default: `warehouse/staging.duckdb`)
- `DATAINC_DUCKDB_PROD_PATH` (default: `warehouse/prod.duckdb`)

Example:

```bash
dbt debug --project-dir dbt --target dev
dbt build --project-dir dbt --target dev

# Build just the revenue mart
dbt build --project-dir dbt --target dev --select fct_mrr_daily
```
