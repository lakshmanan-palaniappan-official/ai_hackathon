# Databricks notebook source
# MAGIC %md
# MAGIC # Utility360 — True Incremental Lakeflow Declarative Pipeline (Auto Loader + Expectations)
# MAGIC
# MAGIC This pipeline demonstrates **true incremental streaming ingestion** using Databricks Auto Loader (`cloudFiles`):
# MAGIC - **Only newly arrived files** under `/Volumes/lakshmanan_palaniappan/mdm/raw_data/` are processed on each run.
# MAGIC - Built-in **schema evolution** (`cloudFiles.schemaEvolutionMode = addNewColumns`) automatically absorbs `service_type` introduced in `BATCH_002`.
# MAGIC - Built-in **Expectations** track data quality metrics natively in the Lakeflow/DLT UI and route invalid records to quarantine streaming tables with **zero silent data loss**.
# MAGIC
# MAGIC Published tables (prefixed `dlt_` so they coexist cleanly alongside the batch reconciliation tables):
# MAGIC - `dlt_bronze_erp_customers` / `dlt_bronze_ops_events`
# MAGIC - `dlt_silver_erp_clean` / `dlt_silver_erp_quarantine`
# MAGIC - `dlt_silver_ops_clean` / `dlt_silver_ops_quarantine`

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

VOLUME_PATH = spark.conf.get(
    "utility360.volume_path",
    "/Volumes/lakshmanan_palaniappan/mdm/raw_data",
)
ERP_LANDING = f"{VOLUME_PATH}/erp"
OPS_LANDING = f"{VOLUME_PATH}/operations"


def _normalize(col_name: str):
    return F.upper(F.regexp_replace(F.trim(F.col(col_name)), r"\s+", " "))


# ---------------------------------------------------------------------------
# 1. INCREMENTAL BRONZE (Auto Loader / cloudFiles)
# ---------------------------------------------------------------------------
@dlt.table(
    name="dlt_bronze_erp_customers",
    comment="Incremental Auto Loader Bronze stream of ERP customer CSV batches with schema evolution",
    table_properties={"quality": "bronze", "pipelines.autoOptimize.managed": "true"},
)
def dlt_bronze_erp_customers():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("header", "true")
        .option("pathGlobFilter", "*.csv")
        .option("recursiveFileLookup", "true")
        .load(ERP_LANDING)
        .withColumn("source_system", F.lit("ERP"))
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("batch_id", F.regexp_extract(F.col("_metadata.file_path"), r"(BATCH_\d+)", 1))
        .withColumn("ingestion_timestamp", F.current_timestamp())
    )


@dlt.table(
    name="dlt_bronze_ops_events",
    comment="Incremental Auto Loader Bronze stream of Operations JSONL event batches with schema evolution",
    table_properties={"quality": "bronze", "pipelines.autoOptimize.managed": "true"},
)
def dlt_bronze_ops_events():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", "*.json")
        .option("recursiveFileLookup", "true")
        .load(OPS_LANDING)
        .withColumn("source_system", F.lit("OPERATIONS"))
        .withColumn("source_file", F.col("_metadata.file_path"))
        .withColumn("batch_id", F.regexp_extract(F.col("_metadata.file_path"), r"(BATCH_\d+)", 1))
        .withColumn("ingestion_timestamp", F.current_timestamp())
    )


# ---------------------------------------------------------------------------
# 2. INCREMENTAL SILVER — ERP (Expectations + Clean/Quarantine Split)
# ---------------------------------------------------------------------------
ERP_VALID_EXPR = (
    "source_record_id IS NOT NULL AND TRIM(source_record_id) != '' "
    "AND customer_id IS NOT NULL AND TRIM(customer_id) != '' "
    "AND meter_id IS NOT NULL AND TRIM(meter_id) != '' "
    "AND UPPER(TRIM(status)) IN ('ACTIVE', 'INACTIVE')"
)


@dlt.table(
    name="dlt_silver_erp_clean",
    comment="Incremental validated & standardized ERP customer records",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop({
    "valid_source_record_id": "source_record_id IS NOT NULL AND TRIM(source_record_id) != ''",
    "valid_customer_id": "customer_id IS NOT NULL AND TRIM(customer_id) != ''",
    "valid_meter_id": "meter_id IS NOT NULL AND TRIM(meter_id) != ''",
    "valid_status": "UPPER(TRIM(status)) IN ('ACTIVE', 'INACTIVE')",
})
def dlt_silver_erp_clean():
    return (
        dlt.read_stream("dlt_bronze_erp_customers")
        .withColumn("customer_name_norm", _normalize("customer_name"))
        .withColumn("meter_id_norm", _normalize("meter_id"))
        .withColumn("address_norm", _normalize("address"))
        .withColumn("status_norm", _normalize("status"))
        .withColumn("record_version_int", F.col("record_version").cast("int"))
        .withColumn("source_updated_ts", F.to_timestamp("source_updated_at"))
    )


@dlt.table(
    name="dlt_silver_erp_quarantine",
    comment="Incremental quarantine stream of invalid ERP records (zero silent data loss)",
    table_properties={"quality": "quarantine"},
)
def dlt_silver_erp_quarantine():
    return (
        dlt.read_stream("dlt_bronze_erp_customers")
        .filter(~F.expr(ERP_VALID_EXPR))
        .withColumn("quarantine_reason", F.lit("FAILED_DLT_ERP_DQ_EXPECTATIONS"))
        .withColumn("quarantined_at", F.current_timestamp())
    )


# ---------------------------------------------------------------------------
# 3. INCREMENTAL SILVER — OPERATIONS (Expectations + Clean/Quarantine Split)
# ---------------------------------------------------------------------------
OPS_VALID_EXPR = (
    "event_id IS NOT NULL AND TRIM(event_id) != '' "
    "AND meter_number IS NOT NULL AND TRIM(meter_number) != '' "
    "AND UPPER(TRIM(meter_number)) != 'INVALID-METER' "
    "AND UPPER(TRIM(event_type)) IN ('METER_REGISTERED', 'CUSTOMER_UPDATED')"
)


@dlt.table(
    name="dlt_silver_ops_clean",
    comment="Incremental validated & standardized Operations meter events",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop({
    "valid_event_id": "event_id IS NOT NULL AND TRIM(event_id) != ''",
    "valid_meter_number": "meter_number IS NOT NULL AND TRIM(meter_number) != '' AND UPPER(TRIM(meter_number)) != 'INVALID-METER'",
    "valid_event_type": "UPPER(TRIM(event_type)) IN ('METER_REGISTERED', 'CUSTOMER_UPDATED')",
})
def dlt_silver_ops_clean():
    return (
        dlt.read_stream("dlt_bronze_ops_events")
        .withColumn("account_name_norm", _normalize("account_name"))
        .withColumn("meter_number_norm", _normalize("meter_number"))
        .withColumn("location_norm", _normalize("location"))
        .withColumn("event_type_norm", _normalize("event_type"))
        .withColumn("event_timestamp_ts", F.to_timestamp("event_timestamp"))
    )


@dlt.table(
    name="dlt_silver_ops_quarantine",
    comment="Incremental quarantine stream of invalid Operations events (zero silent data loss)",
    table_properties={"quality": "quarantine"},
)
def dlt_silver_ops_quarantine():
    return (
        dlt.read_stream("dlt_bronze_ops_events")
        .filter(~F.expr(OPS_VALID_EXPR))
        .withColumn("quarantine_reason", F.lit("FAILED_DLT_OPS_DQ_EXPECTATIONS"))
        .withColumn("quarantined_at", F.current_timestamp())
    )
