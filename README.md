# Data Incorporations

## Data Practices

### Versioned data models

- Backwards compatibility of data models
- 




### Secure deployments of data changes

- Visibility on changes
- Dev/Staging/Prod flow





## Data assets

# Data Incorporations

Portfolio project focused on modern data practices (dbt + DuckDB): safe dev/staging/prod environments, data validations, and promotion through release pipelines.

This repo starts with a deterministic synthetic data generator for a fictional subscription SaaS (vendor: **Data Incorporations**) that emits production-like raw data:

- Customer accounts/users/subscriptions (daily snapshots)
- High-volume `usage_events` with late-arriving events and optional duplicates/dirty records
- A small plan catalog

## Generate Data

The generator writes partitioned CSV files under `data/raw/<env>/.../dt=YYYY-MM-DD/`.

Examples:

```bash
# Baseline range (90 days)
python3 -m datainc baseline \
  --env dev \
  --out data/raw \
  --anchor-date 2025-01-01 \
  --start-date 2025-01-01 \
  --end-date 2025-03-31 \
  --accounts 200 \
  --seed 42 \
  --badness 0.05

# Single ingestion day (dt partition)
python3 -m datainc day \
  --env dev \
  --out data/raw \
  --anchor-date 2025-01-01 \
  --date 2025-04-01 \
  --accounts 200 \
  --seed 42 \
  --badness 0.0
```

Notes:

- Determinism: keep `--seed`, `--accounts`, and `--anchor-date` stable across environments so dev/staging/prod are reproducible.
- Late arrivals: `usage_events` are partitioned by ingestion day (`dt` == `received_at` date) and may have `occurred_at` up to 2 days earlier.

## Output Layout

- `data/raw/<env>/catalog/plans/plans.csv`
- `data/raw/<env>/app/accounts/dt=YYYY-MM-DD/accounts.csv`
- `data/raw/<env>/app/users/dt=YYYY-MM-DD/users.csv`
- `data/raw/<env>/billing/subscriptions/dt=YYYY-MM-DD/subscriptions.csv`
- `data/raw/<env>/product/usage_events/dt=YYYY-MM-DD/usage_events.csv`

## Dev -> Staging -> Prod Flow

This repo is designed to demonstrate safe warehouse development and promotion using dbt + DuckDB.

dbt is configured with a repo-local profile at `dbt/profiles.yml`. Point dbt at it with:

```bash
export DBT_PROFILES_DIR=./dbt
```

```text
Local Dev (you)                                  GitHub (CI)                              "Prod" (artifact)
================                                  ===========                              =================

1) Generate dev raw data
   data/raw/dev/.../dt=YYYY-MM-DD/*.csv
         |
         v
2) Run dbt locally against dev warehouse
   warehouse/dev.duckdb
   - dbt build (incrementals, tests)
   - iterate on models/tests/macros
         |
         v
3) Commit + push branch  -----------------------> 4) PR pipeline (staging)
   (code only: dbt + generator updates)             - Generate staging raw data (deterministic)
                                                     data/raw/staging/.../dt=...
                                                   - Build staging warehouse
                                                     warehouse/staging.duckdb
                                                   - dbt build + tests + docs artifact
                                                   - FAIL => block merge
                                                   - PASS => allow merge
                                                        |
                                                        v
                                                 5) Merge to main
                                                        |
                                                        v
                                                 6) Release pipeline (prod)
                                                   Option A (recommended, atomic):
                                                   - Generate prod raw (or ingest "daily" partition)
                                                     data/raw/prod/.../dt=...
                                                   - Build into a new file
                                                     warehouse/prod_next.duckdb
                                                   - dbt build + tests
                                                   - Promote by swapping artifact/name
                                                     prod_next -> prod.duckdb

                                                   Option B (simple, in-place):
                                                   - Run dbt build directly on warehouse/prod.duckdb
                                                   - (Harder to roll back cleanly)
```
