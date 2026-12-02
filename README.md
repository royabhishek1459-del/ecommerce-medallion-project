# ecommerce-medallion-project

A productionized ecommerce medallion architecture built with **Spark Declarative
Pipelines (SDP / Lakeflow)**, packaged as a **Declarative Automation Bundle (DAB)**
with dev/prod environments, data quality tests, and CI/CD.

This README is also the "how it works" notes for the project.

## Architecture

```
Raw JSON files (UC Volume: landing/raw_files)
        │  Auto Loader (incremental, schema-drift rescue)
        ▼
BRONZE  orders_raw · customers_raw · clickstream_raw        (as-ingested + audit cols)
        │  expectations, quarantine, Auto CDC
        ▼
SILVER  orders_clean (SCD1) · customers_scd2 (SCD2) · clickstream_clean · quarantine_orders
        │  star schema, surrogate keys, liquid clustering
        ▼
GOLD    dim_customers · fact_orders · user_activity_summary
```

## Repository layout

```
ecommerce-medallion-project/
├── .github/workflows/cicd.yml              # CI/CD (see below)
└── ecommerce_medallion_sdp/                # the DAB (bundle root)
    ├── databricks.yml                       # bundle config: variables + dev/prod targets
    ├── resources/
    │   ├── ecommerce_medallion_sdp.pipeline.yml   # the SDP pipeline, as code
    │   └── ecommerce_medallion_sdp_tests.job.yml  # data quality test job
    └── src/ecommerce_medallion_sdp/
        ├── transformations/                 # bronze.py, silver.py, gold.py
        └── tests/run_quality_tests.py       # the test suite the job runs
```

## Environments (dev vs prod)

The same code deploys twice, configured differently:

| | dev target | prod target |
|---|---|---|
| Databricks catalog | `ecommerce_dev` | `ecommerce_prod` |
| Landing volume | `/Volumes/ecommerce_dev/landing/raw_files` | `/Volumes/ecommerce_prod/landing/raw_files` |
| Bundle mode | development | production |

**How it works:** no catalog is hardcoded in code.

1. `databricks.yml` defines a `catalog` variable, overridden per target
   (dev → `ecommerce_dev`, prod → `ecommerce_prod`).
2. The pipeline resource uses `catalog: ${var.catalog}`, so all two-part table
   names in code (`silver.orders_clean`, `gold.fact_orders`, ...) resolve against
   the environment's catalog.
3. The pipeline's `configuration` block injects
   `source.landing_path: /Volumes/${var.catalog}/landing/raw_files`, which
   `bronze.py` reads with `spark.conf.get("source.landing_path")`.

So one codebase, two completely isolated data environments.

## Day-to-day development flow

1. Edit code in `src/ecommerce_medallion_sdp/transformations/`.
2. Deploy your personal dev copy:
   `databricks bundle deploy --target dev` (from the bundle root).
   Development mode auto-prefixes resource names with `[dev <you>]` so you
   never collide with others.
3. Run the pipeline (update) in the Databricks UI, or start a dry run from the
   pipeline editor to check the DAG without touching data.
4. Run the tests:
   `databricks bundle run ecommerce_medallion_sdp_tests --target dev`
   It validates bronze row counts, silver quality rules (no invalid rows in
   `orders_clean`, quarantine holds only invalid rows, SCD2 has at most one
   open record per customer) and gold star-schema integrity (unique surrogate
   keys, no null facts). Any violation fails the job.

## CI/CD (GitHub Actions)

`.github/workflows/cicd.yml`:

* **On pull request:** `bundle validate` for dev and prod. Deploys nothing.
* **On push/merge to main:** validate, then `bundle deploy --target prod`.

Required GitHub repo secrets (**Settings → Secrets and variables → Actions**):

* `DATABRICKS_HOST` — your workspace URL, e.g. `https://dbc-08c839ab-7580.cloud.databricks.com`
* `DATABRICKS_TOKEN` — a Databricks access token (workspace **Settings →
  Developer → Access tokens**). Use a token (ideally a service principal's)
  scoped for deployment only.

### Promotion flow

```
feature branch ──PR──▶ CI: validate dev + prod ──merge──▶ main ──▶ CI: validate + deploy prod
```

You never manually copy code to production. Merging a PR *is* the deployment.

## Production schedule

`resources/ecommerce_medallion_sdp_schedule.job.yml` defines a scheduled job
("ecommerce_medallion_sdp weekly refresh") that triggers a pipeline update
on the prod pipeline every **Sunday at 02:00 Asia/Kolkata** (`0 0 2 ? * SUN`).
It's a bundle resource, so changing the day/time is a one-line Git change.
After a weekly refresh you can run the prod tests:
`databricks bundle run ecommerce_medallion_sdp_tests --target prod`

## Cheat sheet (run from `ecommerce_medallion_sdp/`)

```bash
databricks bundle validate --target dev      # check config parses & is consistent
databricks bundle deploy  --target dev      # deploy your dev pipeline + test job
databricks bundle run ecommerce_medallion_sdp_tests --target dev   # run quality tests
databricks bundle validate --target prod     # what CI runs on every PR
databricks bundle deploy  --target prod     # what CI runs on merge to main
```

## Data notes

* Landing data: 3 batches (batch_1/2/3) of orders, customers, clickstream JSON.
* Verified counts (from the raw files, asserted by the test suite):
  bronze orders_raw = 405 (200+105+100), customers_raw = 75, clickstream_raw
  = 2500; silver orders_clean = 350 (SCD1 dedup), quarantine_orders = 10
  invalid rows; clickstream contains the heavy `GUEST_USER` skew in batch 3.
* Batch 3 deliberately introduces schema drift (`promo_code`, `channel`) —
  handled by Auto Loader `schemaEvolutionMode: rescue` into `_rescued_data`.
* Batch 3 also contains heavy `GUEST_USER` clickstream skew — the classic
  data-skew scenario for the join in `gold.user_activity_summary`.

## Bugs the tests caught (why testing matters)

When the data quality suite first ran against dev it failed 4 of 16 checks
and exposed a real, long-standing bug: **bronze only ingested `batch_1`**.
Auto Loader does not recurse into subdirectories, and the original code
loaded only `{landing}/batch_1/<entity>/`, so batches 2 and 3 had never
been ingested anywhere (even the pre-bundle prod tables had 200/50/500
rows instead of 405/75/2500). The fix unions one Auto Loader stream per
batch directory (`_landing_streams` in bronze.py). That is the difference
between "it deployed" and "it is correct" — the entire point of CI tests.
