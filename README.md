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
