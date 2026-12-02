# Catalog is NOT hardcoded: two-part names like "silver.orders_clean" resolve
# against the pipeline's default catalog, which the bundle sets per environment
# (dev -> ecommerce_dev, prod -> ecommerce_prod).

from pyspark import pipelines as dp
from pyspark.sql import functions as F


# -------------------------------------------------------------------
# Silver layer
#
# Handles:
# - Invalid orders: route them to a quarantine table.
# - Valid orders: deduplicate to the latest version using SCD Type 1.
# - Customers: retain change history using SCD Type 2.
# - Clickstream: parse event timestamps and derive event dates.
# -------------------------------------------------------------------


# -------------------------------------------------------------------
# 1. ORDERS: QUARANTINE BAD ROWS
# -------------------------------------------------------------------

@dp.table(
    name="silver.quarantine_orders",
    comment=(
        "Orders with missing customer_id or non-positive amount "
        "held for investigation"
    ),
    table_properties={"quality": "silver_quarantine"},
)
def quarantine_orders():
    """Keep invalid orders for investigation instead of silently dropping them."""
    return (
        spark.readStream.table("bronze.orders_raw")
        .filter(
            F.col("customer_id").isNull()
            | F.col("order_id").isNull()
            | (F.col("amount") <= 0)
        )
        .withColumn("_quarantined_at", F.current_timestamp())
    )


# -------------------------------------------------------------------
# 2. ORDERS: VALIDATE AND PREPARE FOR SCD TYPE 1
# -------------------------------------------------------------------

@dp.temporary_view(name="valid_orders_stream")
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("positive_amount", "amount > 0")
def valid_orders_stream():
    """Read valid orders, cast fields, and create pipeline processing columns."""
    return (
        spark.readStream.table("bronze.orders_raw")
        .withColumn("amount", F.col("amount").cast("double"))
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
        .withColumn("_silver_processed_at", F.current_timestamp())
    )


# Create the destination table for the latest state of each order.
dp.create_streaming_table(
    name="silver.orders_clean",
    comment=(
        "Deduplicated current state of orders (SCD Type 1) "
        "sequenced by updated_ts"
    ),
    table_properties={
        "quality": "silver",
        "delta.enableChangeDataFeed": "true",
    },
)

# Apply changes by order_id. SCD Type 1 keeps only the latest version.
dp.create_auto_cdc_flow(
    target="silver.orders_clean",
    source="valid_orders_stream",
    keys=["order_id"],
    sequence_by="updated_ts",
    except_column_list=[
        "updated_at",
        "_source_file",
        "_file_mod_time",
        "_ingested_at",
    ],
    stored_as_scd_type=1,
)


# -------------------------------------------------------------------
# 3. CUSTOMERS: SCD TYPE 2 HISTORY TRACKING
# -------------------------------------------------------------------

@dp.temporary_view(name="customers_cdc_stream")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
def customers_cdc_stream():
    """Read customer changes and parse the source update timestamp."""
    return (
        spark.readStream.table("bronze.customers_raw")
        .withColumn("updated_ts", F.to_timestamp("updated_at"))
    )


# Create the destination table for customer history.
# SCD Type 2 maintains historical versions with __START_AT and __END_AT.
dp.create_streaming_table(
    name="silver.customers_scd2",
    comment=(
        "Customer history (SCD Type 2) tracking city and profile changes "
        "with __START_AT / __END_AT"
    ),
    table_properties={"quality": "silver"},
)

# Apply customer changes by customer_id while retaining historical versions.
dp.create_auto_cdc_flow(
    target="silver.customers_scd2",
    source="customers_cdc_stream",
    keys=["customer_id"],
    sequence_by="updated_ts",
    except_column_list=["updated_at", "_source_file", "_ingested_at"],
    stored_as_scd_type=2,
)


# -------------------------------------------------------------------
# 4. CLICKSTREAM: CLEAN AND TYPE EVENT DATA
# -------------------------------------------------------------------

@dp.table(
    name="silver.clickstream_clean",
    comment="Typed clickstream events with parsed event timestamps",
    table_properties={"quality": "silver"},
)
@dp.expect_or_drop("valid_event_id", "event_id IS NOT NULL")
@dp.expect_or_drop("valid_user_id", "user_id IS NOT NULL")
def clickstream_clean():
    """Parse event timestamps, derive the event date, and remove the raw timestamp."""
    return (
        spark.readStream.table("bronze.clickstream_raw")
        .withColumn("event_ts_parsed", F.to_timestamp("event_ts"))
        .withColumn("event_date", F.to_date("event_ts_parsed"))
        .drop("event_ts")
    )