"""Data quality tests for the ecommerce_medallion_sdp pipeline.

Run as a job task (spark_python_task) after a pipeline update. The target
catalog is passed as the first argument (e.g. ecommerce_dev or ecommerce_prod),
so the same suite validates any environment.

Each check prints PASS or FAIL with details. Any failure exits non-zero,
which fails the job run and therefore blocks CI/CD promotion.
"""
import sys
from pyspark.sql import functions as F

CATALOG = sys.argv[1] if len(sys.argv) > 1 else "ecommerce_dev"


def t(table):
    """Fully-qualified table name in the target catalog."""
    return f"{CATALOG}.{table}"


results = []


def check(name, passed, detail=""):
    results.append((name, bool(passed)))
    status = "PASS" if passed else "FAIL"
    suffix = f" (got: {detail})" if detail != "" else ""
    print(f"[{status}] {name}{suffix}")


# ------------------------------------------------------------------
# BRONZE — raw ingestion completeness (expected totals across 3 batches;
# orders files contain 200+105+100 = 405 raw records, including the
# invalid ones that belong in bronze)
# ------------------------------------------------------------------
check(
    "bronze.orders_raw has 405 rows (200+105+100 across batches 1-3)",
    (n := spark.read.table(t("bronze.orders_raw")).count()) == 405,
    n,
)
check(
    "bronze.customers_raw has 75 rows",
    (n := spark.read.table(t("bronze.customers_raw")).count()) == 75,
    n,
)
check(
    "bronze.clickstream_raw has 2500 rows",
    (n := spark.read.table(t("bronze.clickstream_raw")).count()) == 2500,
    n,
)

# ------------------------------------------------------------------
# SILVER — validation, quarantine, SCD2
# ------------------------------------------------------------------
orders_clean = spark.read.table(t("silver.orders_clean"))

check(
    "silver.orders_clean has no null order_id or customer_id",
    orders_clean.where("order_id IS NULL OR customer_id IS NULL").count() == 0,
)
check(
    "silver.orders_clean has only positive amounts",
    orders_clean.where("amount <= 0").count() == 0,
)

quarantine = spark.read.table(t("silver.quarantine_orders"))
check(
    "silver.quarantine_orders holds ONLY invalid rows",
    quarantine.where(
        "order_id IS NOT NULL AND customer_id IS NOT NULL AND amount > 0"
    ).count() == 0,
)
check(
    "silver.quarantine_orders is populated (bad rows were caught)",
    (n := quarantine.count()) > 0,
    n,
)

scd2 = spark.read.table(t("silver.customers_scd2"))
open_per_customer = scd2.where("__END_AT IS NULL").groupBy("customer_id").count()
check(
    "silver.customers_scd2: at most one open record per customer",
    open_per_customer.where("count > 1").count() == 0,
)
check(
    "silver.customers_scd2 has no null customer_id",
    scd2.where("customer_id IS NULL").count() == 0,
)

clickstream = spark.read.table(t("silver.clickstream_clean"))
check(
    "silver.clickstream_clean: all event_ts_parsed non-null",
    clickstream.where("event_ts_parsed IS NULL").count() == 0,
)
check(
    "silver.clickstream_clean: all event_date non-null",
    clickstream.where("event_date IS NULL").count() == 0,
)

# ------------------------------------------------------------------
# GOLD — star schema integrity
# ------------------------------------------------------------------
dim = spark.read.table(t("gold.dim_customers"))
check(
    "gold.dim_customers: customer_sk is unique",
    dim.select("customer_sk").distinct().count() == dim.count(),
)
check(
    "gold.dim_customers: no null customer_id",
    dim.where("customer_id IS NULL").count() == 0,
)

fact = spark.read.table(t("gold.fact_orders"))
check(
    "gold.fact_orders: no null order_id or order_date",
    fact.where("order_id IS NULL OR order_date IS NULL").count() == 0,
)
check(
    "gold.fact_orders: every row has a customer_sk (-1 only for unknown customers)",
    fact.where("customer_sk IS NULL").count() == 0,
)

activity = spark.read.table(t("gold.user_activity_summary"))
check(
    "gold.user_activity_summary: no null user_id, total_clicks >= 1",
    activity.where("user_id IS NULL OR total_clicks < 1").count() == 0,
)

# ------------------------------------------------------------------
# Summary
# ------------------------------------------------------------------
failed = [name for name, ok in results if not ok]
print("\n" + "=" * 60)
print(f"Data quality tests for catalog '{CATALOG}': "
      f"{len(results) - len(failed)}/{len(results)} passed")
if failed:
    print("FAILED checks:")
    for name in failed:
        print(f"  - {name}")
    sys.exit(1)
print("All checks passed.")
