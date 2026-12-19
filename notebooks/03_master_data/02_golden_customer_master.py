# Databricks notebook source
# MAGIC %md
# MAGIC # Utility360 — Gold Customer Master & Reconciliation
# MAGIC
# MAGIC **Catalog:** `lakshmanan_palaniappan`
# MAGIC **Schema:** `mdm`
# MAGIC
# MAGIC Applies deterministic survivorship rules across matched ERP and Operations records to publish:
# MAGIC - `gold_customer_master`: Trusted single view of every utility customer with full lineage
# MAGIC - `gold_reconciliation_summary`: End-to-end Bronze → Silver → Gold conservation checks
# MAGIC - `gold_record_lineage`: Sample-level traceability from raw file to golden record
# MAGIC - `silver_review_audit`: Append-only controlled steward approval audit table

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql import Window

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"

# Upstream tables
BRONZE_ERP_TABLE = f"{CATALOG}.{SCHEMA}.bronze_erp_customers"
BRONZE_OPS_TABLE = f"{CATALOG}.{SCHEMA}.bronze_ops_events"
SILVER_ERP_HISTORY = f"{CATALOG}.{SCHEMA}.silver_erp_customer_history"
SILVER_ERP_CURRENT = f"{CATALOG}.{SCHEMA}.silver_erp_customers"
SILVER_OPS_EVENTS = f"{CATALOG}.{SCHEMA}.silver_ops_events"
SILVER_OPS_CURRENT = f"{CATALOG}.{SCHEMA}.silver_ops_accounts_current"
SILVER_QUARANTINE = f"{CATALOG}.{SCHEMA}.silver_quarantine"
SILVER_DUPLICATES = f"{CATALOG}.{SCHEMA}.silver_duplicate_records"
MATCHES_TABLE = f"{CATALOG}.{SCHEMA}.silver_entity_matches"
UNMATCHED_ERP_TABLE = f"{CATALOG}.{SCHEMA}.silver_unmatched_erp"
UNMATCHED_OPS_TABLE = f"{CATALOG}.{SCHEMA}.silver_unmatched_ops"

# Outputs
GOLD_MASTER_TABLE = f"{CATALOG}.{SCHEMA}.gold_customer_master"
GOLD_RECON_TABLE = f"{CATALOG}.{SCHEMA}.gold_reconciliation_summary"
GOLD_LINEAGE_TABLE = f"{CATALOG}.{SCHEMA}.gold_record_lineage"
REVIEW_AUDIT_TABLE = f"{CATALOG}.{SCHEMA}.silver_review_audit"

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")
spark.conf.set("spark.sql.session.timeZone", "UTC")

print("Gold layer initialization complete.")

# COMMAND ----------

required_tables = [
    BRONZE_ERP_TABLE,
    BRONZE_OPS_TABLE,
    SILVER_ERP_CURRENT,
    SILVER_OPS_CURRENT,
    SILVER_QUARANTINE,
    SILVER_DUPLICATES,
    MATCHES_TABLE,
]

for tbl in required_tables:
    if not spark.catalog.tableExists(tbl):
        raise ValueError(f"Missing required upstream table: {tbl}")
    print(f"Found: {tbl}")

# Ensure append-only steward audit table exists
if not spark.catalog.tableExists(REVIEW_AUDIT_TABLE):
    audit_schema = T.StructType([
        T.StructField("audit_id", T.StringType(), False),
        T.StructField("target_type", T.StringType(), False),
        T.StructField("target_key", T.StringType(), False),
        T.StructField("previous_status", T.StringType(), True),
        T.StructField("proposed_action", T.StringType(), False),
        T.StructField("execution_mode", T.StringType(), False),
        T.StructField("reviewer", T.StringType(), False),
        T.StructField("reviewer_notes", T.StringType(), True),
        T.StructField("reviewed_at", T.TimestampType(), False),
    ])
    spark.createDataFrame([], audit_schema).write.format("delta").mode("overwrite").saveAsTable(REVIEW_AUDIT_TABLE)
    print(f"Initialized {REVIEW_AUDIT_TABLE}")

# COMMAND ----------

erp_current = spark.table(SILVER_ERP_CURRENT)
ops_current = spark.table(SILVER_OPS_CURRENT)
matches_df = spark.table(MATCHES_TABLE)
bronze_erp = spark.table(BRONZE_ERP_TABLE)
bronze_ops = spark.table(BRONZE_OPS_TABLE)

# Pick at most one winning Operations link per ERP customer:
# 1) Steward-approved matches first (review_decision = 'APPROVED')
# 2) HIGH_CONFIDENCE_CANDIDATE auto-links (excluding steward-rejected ones)
eligible_matches = matches_df.filter(
    (F.col("review_decision") == "APPROVED")
    | (
        (F.col("match_status") == "HIGH_CONFIDENCE_CANDIDATE")
        & (F.coalesce(F.col("review_decision"), F.lit("PENDING")) != "REJECTED")
    )
)

link_window = Window.partitionBy("erp_customer_id").orderBy(
    F.when(F.col("review_decision") == "APPROVED", F.lit(1)).otherwise(F.lit(2)).asc(),
    F.col("match_score").desc(),
    F.col("ops_meter_norm").asc(),
)

winning_links = (
    eligible_matches
    .withColumn("_link_rank", F.row_number().over(link_window))
    .filter(F.col("_link_rank") == 1)
    .select(
        "erp_customer_id",
        "ops_event_id",
        "ops_meter_norm",
        "ops_account_name",
        "meter_score",
        "name_score",
        "address_score",
        "match_score",
        "match_status",
        "review_decision",
    )
)

# Enrich with latest Operations attributes
ops_enriched = ops_current.select(
    "ops_meter_norm",
    "ops_event_type",
    "ops_service_type",
    "ops_updated_at",
    "ops_batch_id",
)

# Also flag whether any pending review exists for an ERP customer
pending_review_flags = (
    matches_df
    .filter(
        F.col("match_status").isin("REVIEW_REQUIRED", "REVIEW_AMBIGUOUS", "REVIEW_METER_CONFLICT")
        & (F.coalesce(F.col("review_decision"), F.lit("PENDING")) == "PENDING")
    )
    .groupBy("erp_customer_id")
    .agg(F.count("*").alias("pending_review_count"))
)

# Survivorship rules:
# - ERP authoritative for customer_id, customer_name, meter_id, address, status
# - Operations authoritative for latest field event & event timestamp
# - service_type uses COALESCE(ERP, OPS, 'UNSPECIFIED')
gold_customer_master = (
    erp_current.alias("e")
    .join(winning_links.alias("m"), on="erp_customer_id" if "erp_customer_id" in erp_current.columns else (F.col("e.customer_id") == F.col("m.erp_customer_id")), how="left")
    .join(ops_enriched.alias("o"), on="ops_meter_norm", how="left")
    .join(pending_review_flags.alias("p"), on=F.col("e.customer_id") == F.col("p.erp_customer_id"), how="left")
    .select(
        F.concat(F.lit("MDM-"), F.col("e.customer_id")).alias("golden_customer_id"),
        F.col("e.customer_id").alias("erp_customer_id"),
        F.col("e.customer_name").alias("golden_customer_name"),
        F.col("e.customer_name_norm").alias("golden_customer_name_norm"),
        F.col("e.meter_id").alias("golden_meter_id"),
        F.col("e.meter_id_norm").alias("golden_meter_id_norm"),
        F.col("e.address").alias("golden_address"),
        F.col("e.status_norm").alias("golden_status"),
        F.coalesce(
            F.nullif(F.col("e.service_type_norm"), F.lit("")),
            F.nullif(F.col("o.ops_service_type"), F.lit("")),
            F.lit("UNSPECIFIED"),
        ).alias("golden_service_type"),
        F.when(F.col("m.review_decision") == "APPROVED", F.lit("STEWARD_APPROVED_MATCH"))
         .when(F.col("m.match_status") == "HIGH_CONFIDENCE_CANDIDATE", F.lit("AUTO_MATCHED_HIGH_CONFIDENCE"))
         .when(F.coalesce(F.col("p.pending_review_count"), F.lit(0)) > 0, F.lit("PENDING_STEWARD_REVIEW"))
         .otherwise(F.lit("ERP_ONLY_UNMATCHED"))
         .alias("resolution_status"),
        F.col("m.match_score").cast("double").alias("match_score"),
        F.col("m.meter_score").cast("double").alias("meter_score"),
        F.col("m.name_score").cast("double").alias("name_score"),
        F.col("m.address_score").cast("double").alias("address_score"),
        F.col("m.ops_account_name").alias("ops_source_account_name"),
        F.col("e.source_record_id").alias("erp_source_record_id"),
        F.col("e.record_version_int").alias("erp_record_version"),
        F.col("e.source_updated_ts").alias("erp_updated_at"),
        F.col("e.batch_id").alias("erp_batch_id"),
        F.col("m.ops_event_id").alias("ops_event_id"),
        F.col("o.ops_event_type").alias("latest_ops_event_type"),
        F.col("o.ops_updated_at").alias("latest_ops_event_at"),
        F.col("o.ops_batch_id").alias("ops_batch_id"),
        F.coalesce(F.col("e.latest_source_version_rejected"), F.lit(False)).alias("latest_source_version_rejected"),
        F.coalesce(F.col("e.is_eligible_for_matching"), F.lit(True)).alias("is_eligible_for_matching"),
        F.coalesce(F.col("p.pending_review_count"), F.lit(0)).cast("int").alias("pending_review_count"),
        F.lit("ERP_AUTHORITATIVE_OPS_TELEMETRY").alias("survivorship_rule"),
        F.current_timestamp().alias("gold_published_at"),
    )
)

(
    gold_customer_master.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_MASTER_TABLE)
)

print(f"Published {gold_customer_master.count()} golden records to {GOLD_MASTER_TABLE}")
display(spark.table(GOLD_MASTER_TABLE).orderBy("erp_customer_id"))

# COMMAND ----------

# End-to-end record lineage table (Source File -> Bronze Hash -> Silver -> Gold)
bronze_erp_lineage = bronze_erp.select(
    F.col("source_record_id").alias("_b_erp_record_id"),
    F.col("batch_id").alias("_b_erp_batch_id"),
    F.col("source_file").alias("erp_source_file"),
    F.col("record_hash").alias("erp_bronze_hash"),
    F.col("ingestion_timestamp").alias("erp_bronze_ingested_at"),
).dropDuplicates(["_b_erp_record_id", "_b_erp_batch_id"])

bronze_ops_lineage = bronze_ops.select(
    F.col("event_id").alias("_b_ops_event_id"),
    F.col("batch_id").alias("_b_ops_batch_id"),
    F.col("source_file").alias("ops_source_file"),
    F.col("record_hash").alias("ops_bronze_hash"),
    F.col("ingestion_timestamp").alias("ops_bronze_ingested_at"),
).dropDuplicates(["_b_ops_event_id", "_b_ops_batch_id"])

gold_record_lineage = (
    spark.table(GOLD_MASTER_TABLE)
    .join(
        bronze_erp_lineage,
        (F.col("erp_source_record_id") == F.col("_b_erp_record_id"))
        & (F.col("erp_batch_id") == F.col("_b_erp_batch_id")),
        how="left",
    )
    .join(
        bronze_ops_lineage,
        (F.col("ops_event_id") == F.col("_b_ops_event_id"))
        & (F.col("ops_batch_id") == F.col("_b_ops_batch_id")),
        how="left",
    )
    .drop("_b_erp_record_id", "_b_erp_batch_id", "_b_ops_event_id", "_b_ops_batch_id")
)

(
    gold_record_lineage.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_LINEAGE_TABLE)
)

print(f"Published {gold_record_lineage.count()} lineage rows to {GOLD_LINEAGE_TABLE}")

# COMMAND ----------

# End-to-end Bronze -> Silver -> Gold Reconciliation Summary
erp_bronze_cnt = bronze_erp.count()
ops_bronze_cnt = bronze_ops.count()
silver_erp_hist_cnt = spark.table(SILVER_ERP_HISTORY).count()
silver_erp_curr_cnt = erp_current.count()
silver_ops_clean_cnt = spark.table(SILVER_OPS_EVENTS).count()
quarantine_erp_cnt = spark.table(SILVER_QUARANTINE).filter(F.col("source_system") == "ERP").count()
quarantine_ops_cnt = spark.table(SILVER_QUARANTINE).filter(F.col("source_system") == "OPERATIONS").count()
dup_erp_cnt = spark.table(SILVER_DUPLICATES).filter(F.col("source_system") == "ERP").count()
dup_ops_cnt = spark.table(SILVER_DUPLICATES).filter(F.col("source_system") == "OPERATIONS").count()
gold_cnt = spark.table(GOLD_MASTER_TABLE).count()

erp_accounted = silver_erp_hist_cnt + quarantine_erp_cnt + dup_erp_cnt
ops_accounted = silver_ops_clean_cnt + quarantine_ops_cnt + dup_ops_cnt

recon_rows = [
    ("ERP_BRONZE_TO_SILVER", erp_bronze_cnt, erp_accounted, erp_bronze_cnt == erp_accounted, "bronze_erp == history + quarantine + duplicates"),
    ("OPS_BRONZE_TO_SILVER", ops_bronze_cnt, ops_accounted, ops_bronze_cnt == ops_accounted, "bronze_ops == clean_events + quarantine + duplicates"),
    ("ERP_SILVER_TO_GOLD", silver_erp_curr_cnt, gold_cnt, silver_erp_curr_cnt == gold_cnt, "silver_erp_customers == gold_customer_master"),
    ("GOLD_KEY_UNIQUENESS", gold_cnt, spark.table(GOLD_MASTER_TABLE).select("golden_customer_id").distinct().count(), gold_cnt == spark.table(GOLD_MASTER_TABLE).select("golden_customer_id").distinct().count(), "golden_customer_id must be unique"),
]

recon_schema = T.StructType([
    T.StructField("check_name", T.StringType(), False),
    T.StructField("expected_count", T.LongType(), False),
    T.StructField("actual_count", T.LongType(), False),
    T.StructField("passed", T.BooleanType(), False),
    T.StructField("rule_description", T.StringType(), False),
])

recon_df = spark.createDataFrame(recon_rows, recon_schema).withColumn("checked_at", F.current_timestamp())

(
    recon_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_RECON_TABLE)
)

display(recon_df)

failed_checks = recon_df.filter(~F.col("passed")).count()
assert failed_checks == 0, f"{failed_checks} end-to-end reconciliation check(s) failed!"

print("------------------------------------------------")
print("UTILITY360 GOLD LAYER & RECONCILIATION COMPLETED")
print("------------------------------------------------")
