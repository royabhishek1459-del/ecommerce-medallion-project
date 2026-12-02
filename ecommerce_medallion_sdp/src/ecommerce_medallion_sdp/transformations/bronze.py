# Built with Spark Declarative Pipelines (SDP / Lakeflow), the open-source standard (pyspark.pipelines) behind Databricks pipelines.
# Unlike standard Structured Streaming, SDP automatically handles checkpoints, incremental file tracking, retries, and lineage—eliminating manual writeStream boilerplate.

# Step 1: Create the Lakeflow / SDP Pipeline in Databricks UI
# In the left sidebar, click Jobs & Pipelines -> Create -> ETL Pipeline (Lakeflow Declarative Pipeline).
#
# Configure the pipeline settings:
# - Pipeline Name: ecommerce_medallion_sdp
# - Default Catalog: set per environment (dev -> ecommerce_dev, prod -> ecommerce_prod) via the bundle
# - Default Schema: bronze (we will explicitly qualify bronze.*, silver.*, and gold.* in code so all
#   layers live inside one unified pipeline DAG)
# - Compute: Select Serverless (recommended for SDP incremental refresh and fast startup).
#
# Create a new Python source file inside the pipeline project named 01_bronze_ingestion.py
# and paste the code below.

# Step 2: Bronze Layer Code (01_bronze_ingestion.py)
# This uses @dp.table with Auto Loader (cloudFiles) to incrementally read across all batch
# subdirectories inside /Volumes/ecommerce_prod/landing/raw_files, attach audit metadata columns,
# and capture schema drift (promo_code, channel, device_os from Batch 3) without breaking the pipeline.

from pyspark import pipelines as dp
from pyspark.sql import functions as F


def landing_base_path():
    """Landing volume path, injected per environment through the pipeline
    `configuration` key `source.landing_path` (set in the bundle's pipeline yml)."""
    return spark.conf.get("source.landing_path")


# Which batch directories exist per source entity in the landing volume.
# (orders arrive in batches 1-3, customers in 1-2, clickstream in 1 and 3)
BATCHES = {
    "orders": [1, 2, 3],
    "customers": [1, 2],
    "clickstream": [1, 3],
}


def _landing_streams(entity, with_mod_time=False):
    """Auto Loader streams across ALL batch directories for an entity, with
    audit metadata attached per stream (must be done BEFORE the union: the
    `_metadata` struct is only available directly on the reader relation).

    Auto Loader does not recurse into subdirectories, so each batch folder
    (batch_1/<entity>, batch_2/<entity>, ...) must be read explicitly and
    unioned. (Bug fixed here: the pipeline previously loaded only batch_1,
    which the data quality tests caught — bronze counts were 200/50/500
    instead of the expected 390/75/2500.)
    """
    streams = []
    for i in BATCHES[entity]:
        df = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            # Persist inferred schema in pipeline state; capture unexpected fields in _rescued_data
            .option("cloudFiles.schemaEvolutionMode", "rescue")
            .option("cloudFiles.inferColumnTypes", "true")
            .load(f"{landing_base_path()}/batch_{i}/{entity}/")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        if with_mod_time:
            df = df.withColumn("_file_mod_time", F.col("_metadata.file_modification_time"))
        streams.append(df)
    return streams


# ------------------------------------------------------------
# 1. BRONZE ORDERS (with schema rescue & audit metadata)
# ------------------------------------------------------------

@dp.table(
    name="bronze.orders_raw",
    comment="Raw incremental orders ingested via Auto Loader from Unity Catalog Volume",
    table_properties={
        "quality": "bronze",
        "delta.enableChangeDataFeed": "true"
    }
)
def bronze_orders():
    streams = _landing_streams("orders", with_mod_time=True)
    df = streams[0]
    for extra in streams[1:]:
        df = df.unionByName(extra, allowMissingColumns=True)
    return df

# ------------------------------------------------------------
# 2. BRONZE CUSTOMERS (CDC source feed for SCD Type 2)
# ------------------------------------------------------------

@dp.table(
    name="bronze.customers_raw",
    comment="Raw incremental customer records for downstream SCD Type 2 tracking",
    table_properties={
        "quality": "bronze",
        "delta.enableChangeDataFeed": "true"
    }
)
def bronze_customers():
    streams = _landing_streams("customers")
    df = streams[0]
    for extra in streams[1:]:
        df = df.unionByName(extra, allowMissingColumns=True)
    return df


# 3. BRONZE CLICKSTREAM (high-volume skewed events)
# ----------------------------------------------------------------
@dp.table(
    name="bronze.clickstream_raw",
    comment="Raw clickstream events with intentional GUEST_USER skew in Batch 3",
    table_properties={
        "quality": "bronze"
    }
)
def bronze_clickstream():
    streams = _landing_streams("clickstream")
    df = streams[0]
    for extra in streams[1:]:
        df = df.unionByName(extra, allowMissingColumns=True)
    return df

          
            
            
          
# -- 1. CHECK ROW COUNTS ACROSS ALL 3 BATCHES
# -- SELECT 'orders' AS tbl, COUNT(*) AS cnt
# -- FROM ecommerce_prod.bronze.orders_raw
# -- UNION ALL
# -- SELECT 'customers', COUNT(*) FROM ecommerce_prod.bronze.customers_raw
# -- UNION ALL
# -- SELECT 'clickstream', COUNT(*) FROM ecommerce_prod.bronze.clickstream_raw;
# -- Expected counts: orders = 405 (200+105+100 across batches 1-3, including invalid), customers = 75, clickstream = 2500

# -- 2. INSPECT SCHEMA DRIFT RESCUE (_rescued_data)
# -- SELECT order_id, _rescued_data, _source_file
# -- FROM ecommerce_prod.bronze.orders_raw
# -- WHERE _rescued_data IS NOT NULL
# -- LIMIT 10;

# -- Because we used schemaEvolutionMode = "rescue", Batch 3's new promo_code
# -- and channel fields did not crash the pipeline with an UnknownFieldException.
# -- They were captured as JSON inside _rescued_data so you can parse or evolve
# -- them cleanly in Silver.

# -- 3. TEST INCREMENTAL IDEMPOTENCY
# -- Click "Run Pipeline" a second time without adding new files.
# -- Verify that 0 new rows are processed—proving Auto Loader's RocksDB
# -- file-tracking state inside SDP.