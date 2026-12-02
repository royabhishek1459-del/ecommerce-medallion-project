# ============================================================
# Part 1: Star Schema & Liquid Clustering (03_gold_layer.py)
#
# In a star schema, dimension tables hold descriptive attributes
# (who/what/where) and fact tables hold measurable business events
# (how much/how many) with foreign keys to dimensions. In Lakehouse /
# SDP, we use cluster_by (Liquid Clustering) instead of rigid date/ID partitions
# + manual ZORDER so file layout adapts automatically as query filters evolve.
#
# Add or update 03_gold_layer.py in your ecommerce_medallion_sdp pipeline:
# ============================================================

# Catalog is NOT hardcoded: two-part names like "gold.fact_orders" resolve
# against the pipeline's default catalog, which the bundle sets per environment
# (dev -> ecommerce_dev, prod -> ecommerce_prod).

from pyspark import pipelines as dp
from pyspark.sql import functions as F


# ------------------------------------------------------------
# 1. DIMENSION: CUSTOMERS (with deterministic surrogate key)
# ------------------------------------------------------------
@dp.materialized_view(
    name="gold.dim_customers",
    comment="Current customer dimension with surrogate key (customer_sk) and natural key (customer_id)",
    cluster_by=["customer_id", "current_city"],
    table_properties={"quality": "gold"}
)
def dim_customers():
    return (
        spark.read.table("silver.customers_scd2")
        .filter(F.col("__END_AT").isNull())
        .withColumn(
            "customer_sk",
            F.xxhash64(F.col("customer_id"), F.col("__START_AT"))
        )
        .select(
            "customer_sk",
            "customer_id",
            "name",
            "email",
            F.col("city").alias("current_city"),
            F.col("__START_AT").alias("valid_from")
        )
    )


# ------------------------------------------------------------
# 2. FACT: ORDERS (linked via customer_sk + order_date)
# ------------------------------------------------------------
@dp.materialized_view(
    name="gold.fact_orders",
    comment="Order fact table joined to customer dimension and clustered by order_date and customer_sk",
    cluster_by=["order_date", "customer_sk"],
    table_properties={"quality": "gold"}
)
def fact_orders():
    orders = (
        spark.read.table("silver.orders_clean")
        .withColumn("order_date", F.to_date("updated_ts"))
    )
    customers = spark.read.table("gold.dim_customers")

    return (
        orders.alias("o")
        .join(
            customers.alias("c"),
            on="customer_id",
            how="left"
        )
        .select(
            "o.order_id",
            F.coalesce(F.col("c.customer_sk"), F.lit(-1)).alias("customer_sk"),
            "o.customer_id",
            "c.current_city",
            "o.amount",
            "o.currency",
            "o.status",
            "o.order_date",
            "o.updated_ts"
        )
    )


# ------------------------------------------------------------
# 3. AGGREGATED MART: USER ACTIVITY (triggers GUEST_USER skew)
# ------------------------------------------------------------
@dp.materialized_view(
    name="gold.user_activity_summary",
    comment="Aggregated clickstream activity per user; exposes Batch 3 GUEST_USER skew",
    cluster_by=["user_id"],
    table_properties={"quality": "gold"}
)
def user_activity_summary():
    clicks = spark.read.table("silver.clickstream_clean")
    customers = spark.read.table("gold.dim_customers")

    return (
        clicks.alias("clk")
        .join(
            customers.alias("cust"),
            F.col("clk.user_id") == F.col("cust.customer_id"),
            how="left"
        )
        .groupBy("clk.user_id", "cust.current_city")
        .agg(
            F.count("clk.event_id").alias("total_clicks"),
            F.countDistinct("clk.page").alias("distinct_pages_visited")
        )
    )


# ============================================================
# Part 2: GUEST_USER Skew & Spark UI / Query Profile Exercise
#
# In Batch 3, 75% of all clickstream events (1,500 out of 2,000) belong to
# a single user ID: "GUEST_USER". While 2,000 rows process instantly, this
# exact same imbalance causes severe bottlenecks at 500M+ rows.
#
# Follow these steps to diagnose and fix data skew like a Senior Data Engineer:
#
# Step 1: Simulate Heavy Load in a Notebook
# - Run a heavy JOIN + GROUP BY on `clickstream_clean`.
# - Tip: Because our sample data is small, multiply the "GUEST_USER" rows
#   (e.g., 50x–100x using cross-join or explode) in a test cell so the slowdown
#   is easy to spot in the UI.
#
# Step 2: Spot the Bottleneck in Spark UI / Query Profile
# - Check the "Stages" Tab: Find a stage right after a Join or Shuffle (Exchange).
#   Look for a massive gap between the Median task time (e.g., 120 ms) and the
#   Max task time (e.g., several minutes), or one task reading a huge amount of
#   Shuffle data compared to the rest.
# - Inspect the "Tasks" Table: Sort tasks by Duration or Shuffle Read Size.
#   You will see one "straggler" task holding up the entire job because it
#   got stuck processing all the "GUEST_USER" records.
# - Watch for Disk Spill: When one partition is too big for RAM, Spark writes
#   overflow data to the hard drive ("Spill (Disk) > 0"). Disk I/O is dramatically
#   slower than memory and will tank performance.
#
# Step 3: How to Fix Data Skew in Production
# - Use Broadcast Joins: If joining a huge fact table with a small dimension
#   table, broadcast the small table to every worker node. This avoids shuffling
#   the massive clickstream data across the network.
# - Enable AQE or Use "Salting":
#     1. Let Spark's Adaptive Query Execution (AQE) automatically split skewed
#        partitions into smaller chunks.
#     2. Manually "salt" the skewed key: append a random number (0 to N) to
#        "GUEST_USER" (e.g., "GUEST_USER_1", "GUEST_USER_2"), run a first-pass
#        aggregation across multiple workers, and then combine the results.
# - Clean Data Modeling: Decide whether to map "GUEST_USER" to a dedicated
#   "UNAUTHENTICATED" dimension row instead of leaving it as NULL (which also
#   causes skew in joins).


## ============================================================
# Part 3: Data Modeling — Where It Is Used & Why (Descriptive Guide)
# ============================================================
# 1. Natural Key vs. Business Key vs. Surrogate Key
# In real data pipelines, identifiers behave very differently depending on
# where they come from and how long they need to stay stable. A Natural Key
# is an attribute that already carries real-world meaning in the source
# system—such as an email address, a PAN number, or a code generated by an
# upstream app. You typically encounter natural keys early in ingestion or
# staging (such as `bronze.py` or `silver.py`) when matching records from
# external feeds or deduplicating incoming events. However, relying on a
# natural key as your main warehouse primary key is risky because people
# change emails, source systems can reuse or reformat IDs inconsistently, and
# sensitive fields like PAN also bring privacy/PII constraints.
#
# A Business Key is the identifier the business uses to represent a specific
# real-world entity across systems—for example, `customer_id = "CUST_0001"`.
# While it often overlaps with a natural key, data engineers treat the
# business key as the standardized entity identifier used for joins, CDC/MERGE
# matching, and business lookups across Silver and Gold tables.
#
# A Surrogate Key is an artificial key created by the warehouse or pipeline
# with no business meaning, such as a generated ID or a hash. You use
# surrogate keys as primary keys on dimension tables and foreign keys on fact
# tables—especially in SCD Type 2 modeling. Imagine `CUST_0001` moves from
# Hyderabad to Delhi NCR: an SCD Type 2 dimension (`customers_scd2`) keeps
# multiple rows for `CUST_0001` across time. A surrogate key (`customer_sk`)
# gives each version its own unique identity so `fact_orders` can point to the
# exact customer record that was active when an order happened, preventing
# historical numbers from silently shifting later. In distributed Spark/Delta
# pipelines, deterministic hashes like `xxhash64` or `sha256` (for example,
# hashing the business key together with the effective start timestamp) are
# often preferred over `MONOTONICALLY_INCREASING_ID()` or `ROW_NUMBER()`
# because they stay repeatable across reruns and avoid single-partition
# bottlenecks.
#
# 2. Fact Table Types
# Choosing the right fact table depends on what kind of business question you
# are answering and how updates arrive. A Transactional Fact stores one row
# per individual atomic event at the finest grain—such as each order line
# item placed or each payment attempt. Engineers use this model when
# detailed event-level analysis is required (like item breakdowns or payment
# retries) because fine grain lets analysts slice and roll up metrics in
# almost any direction later.
#
# A Periodic Snapshot Fact records one row per entity at regular time
# intervals—such as daily inventory counts or end-of-day account balances.
# You use this when raw event streams are noisy or huge, or when reporting
# needs consistent point-in-time rollups across dates. Replaying millions of
# raw events just to answer "what was inventory on October 12?" is slow and
# error-prone, whereas a daily snapshot gives fast, predictable answers.
#
# An Accumulating Snapshot Fact tracks a single business process or lifecycle
# from start to finish using multiple milestone dates—such as
# `order_created_date`, `shipped_date`, `delivered_date`, and
# `returned_date`. Instead of appending a new row for every event or writing
# heavy self-joins and pivots across separate event tables, this table keeps
# one row per order (or shipment) and updates milestone columns in place as
# the record progresses. It is especially useful for fulfillment tracking,
# SLA monitoring, and funnel stage durations.
#
# 3. Dimension Tables & SCD (Slowly Changing Dimension) Types
# Dimension tables hold the descriptive context ("who, what, where, when")
# around facts, and Slowly Changing Dimension (SCD) patterns define how
# changes to those attributes are handled over time. SCD Type 1 overwrites
# old values with new ones (for example, via `MERGE` or
# `create_auto_cdc_flow(..., stored_as_scd_type=1)`). Engineers use Type 1
# when fixing typos, correcting bad data, or tracking fields where historical
# values do not change past analytical meaning—such as a current status
# flag that only matters in its latest state.
#
# SCD Type 2 preserves full historical context by closing out the previous
# row (setting an end date or `valid_to` / `is_current = false`) and
# inserting a new active row (with a new `valid_from` and `is_current = true`)
# whenever tracked attributes change. You use SCD Type 2 when historical
# accuracy matters—for instance, if a customer relocates from Hyderabad to
# Delhi NCR, historical order analytics can still reflect where the customer
# lived at the time of purchase unless a query explicitly filters to the
# current version.
#
# SCD Type 3 adds a column to store the previous value of an attribute (such
# as `previous_city`). In modern lakehouses and warehouses, it is rarely
# preferred because it only remembers one prior step and requires altering the
# table schema if business requirements expand—SCD Type 2 handles arbitrary
# history much more cleanly.
#
# Two specialized dimension patterns often come up in interviews as well. A
# Junk Dimension groups low-cardinality flags and status indicators (such as
# `is_gift`, `payment_method`, and `order_channel`) into one small dimension
# table so the fact table does not get cluttered with many narrow indicator
# columns. A Degenerate Dimension is a dimension-style identifier—like an
# `order_id` or `invoice_number`—that lives directly on the fact table
# because it has no extra descriptive attributes of its own that justify
# creating a separate dimension table.
#
# 4. Star Schema vs. Snowflake Schema vs. One Big Table (OBT)
# At the serving/analytical layer, how you connect facts and dimensions
# shapes both query speed and usability. A Star Schema uses a central fact
# table joined directly to denormalized dimension tables (such as
# `dim_customer` and `dim_product`). Teams favor it in Gold layers because
# fewer joins mean faster BI queries, clearer relationships, and more
# intuitive SQL for analysts.
#
# A Snowflake Schema normalizes dimension tables further into related
# sub-dimensions—for example, splitting customer geography into `customer`,
# `city`, `state`, and `country`. While it can reduce duplicate text storage
# and enforce strict hierarchical normalization, the extra joins add query
# complexity and can slow down analytical reads, so teams generally avoid it
# in serving layers unless strong governance or deep hierarchies call for it.
#
# A One Big Table (OBT) pre-joins fact records and frequently queried
# dimension attributes into a single wide table. Teams often build an OBT on
# top of a Gold Star Schema for specific BI dashboards or self-serve tools
# when avoiding joins altogether maximizes read speed—accepting the trade-off
# of duplicated dimension data across rows and heavier updates/rebuilds when
# dimension attributes change.
# ============================================================
