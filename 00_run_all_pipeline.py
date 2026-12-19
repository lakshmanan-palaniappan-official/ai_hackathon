# Databricks notebook source
# MAGIC %md
# MAGIC # Utility360 — One-Click End-to-End Pipeline Runner
# MAGIC
# MAGIC **Just click `Run All` on this single notebook!**
# MAGIC
# MAGIC It automatically executes the entire Utility360 Lakehouse MVP in order with structured logging, timing, and error handling:
# MAGIC 1. Creates `lakshmanan_palaniappan.mdm` schema, `raw_data` volume, and governance tables
# MAGIC 2. Generates synthetic ERP (CSV) & Operations (JSONL) batches (`BATCH_001`..`BATCH_010` with `service_type` schema evolution in `BATCH_002` and controlled fault injection in `BATCH_008`)
# MAGIC 3. Runs idempotent Bronze ingestion **twice** (Run 1 ingests, Run 2 verifies safe `SKIPPED` idempotency)
# MAGIC 4. Runs Silver transformation (normalization, DQ rules, late-arrival flags, deduplication, quarantine, conservation check)
# MAGIC 5. Runs Entity Matching (`meter` 0.50, `name` 0.30, `address` 0.20, mutual-best tie & conflict detection)
# MAGIC 6. Builds Gold Customer Master, end-to-end record lineage & reconciliation assertions
# MAGIC 7. Runs Data Science anomaly detection (z-score + `IsolationForest`) & exception risk scoring + evaluation
# MAGIC 8. Runs Evidence-Grounded AI Incident Assistant (`system.ai.claude-haiku-5-5`, with safe deterministic fallback)

# COMMAND ----------

import time
import json
from datetime import datetime, timezone

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"
TIMEOUT_SECONDS = 900

# Step 1: Ensure Catalog, Schema, Volume, and Governance Tables exist
spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{SCHEMA}` COMMENT 'Utility360 - Master Data Harmonisation'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS `{SCHEMA}`.`raw_data` COMMENT 'Raw synthetic ERP and Operations source files'")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CATALOG}.{SCHEMA}.silver_review_audit (
    audit_id            STRING      NOT NULL,
    target_type         STRING      NOT NULL,
    target_key          STRING      NOT NULL,
    previous_status     STRING,
    proposed_action     STRING      NOT NULL,
    execution_mode      STRING      NOT NULL,
    reviewer            STRING      NOT NULL,
    reviewer_notes      STRING,
    reviewed_at         TIMESTAMP   NOT NULL
)
USING DELTA
COMMENT 'Append-only audit trail for controlled steward approvals and safe actions'
""")

print(f"Environment ready: {CATALOG}.{SCHEMA} (volume: raw_data)")

# COMMAND ----------

# Step 2: Execute pipeline notebooks in exact dependency order
NOTEBOOKS = [
    ("01_source_simulator", "./notebooks/01_ingestion/01_source_simulator"),
    ("02_bronze_ingestion_run1", "./notebooks/01_ingestion/02_bronze_ingestion"),
    ("02_bronze_ingestion_idempotency_rerun", "./notebooks/01_ingestion/02_bronze_ingestion"),
    ("03_silver_transformation", "./notebooks/02_transformation/01_silver_transformation"),
    ("04_entity_matching", "./notebooks/03_master_data/01_entity_matching"),
    ("05_golden_customer_master", "./notebooks/03_master_data/02_golden_customer_master"),
    ("06_ds_anomaly_and_risk", "./notebooks/04_data_science/01_anomaly_and_risk_scoring"),
    ("07_ai_incident_assistant", "./notebooks/06_ai/01_ai_incident_assistant"),
]

run_log = []
overall_start = time.time()

for step_name, nb_path in NOTEBOOKS:
    step_start = time.time()
    print(f"\n>>> STARTING [{step_name}] -> {nb_path}")
    try:
        dbutils.notebook.run(nb_path, TIMEOUT_SECONDS)
        elapsed = round(time.time() - step_start, 2)
        print(f"<<< COMPLETED [{step_name}] in {elapsed}s")
        run_log.append({
            "step_name": step_name,
            "notebook_path": nb_path,
            "status": "SUCCESS",
            "duration_sec": elapsed,
            "error_message": "",
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        })
    except Exception as exc:
        elapsed = round(time.time() - step_start, 2)
        print(f"!!! FAILED [{step_name}] after {elapsed}s: {exc}")
        run_log.append({
            "step_name": step_name,
            "notebook_path": nb_path,
            "status": "FAILED",
            "duration_sec": elapsed,
            "error_message": str(exc)[:500],
            "finished_at_utc": datetime.now(timezone.utc).isoformat(),
        })
        # Persist structured run log before raising
        log_df = spark.createDataFrame(run_log)
        display(log_df)
        raise

total_elapsed = round(time.time() - overall_start, 2)
print(f"\n=== ALL {len(NOTEBOOKS)} PIPELINE STEPS SUCCEEDED IN {total_elapsed}s ===")

log_df = spark.createDataFrame(run_log)
log_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.pipeline_run_history"
)
display(log_df)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create Executive & Lineage Views after all tables exist
# MAGIC USE CATALOG lakshmanan_palaniappan;
# MAGIC USE SCHEMA mdm;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW mdm.vw_executive_kpis AS
# MAGIC SELECT
# MAGIC     (SELECT COUNT(*) FROM mdm.bronze_erp_customers)                     AS bronze_erp_rows,
# MAGIC     (SELECT COUNT(*) FROM mdm.bronze_ops_events)                        AS bronze_ops_rows,
# MAGIC     (SELECT COUNT(*) FROM mdm.silver_erp_customers)                     AS silver_current_customers,
# MAGIC     (SELECT COUNT(*) FROM mdm.silver_quarantine)                        AS quarantined_records,
# MAGIC     (SELECT COUNT(*) FROM mdm.silver_duplicate_records)                 AS duplicate_deliveries,
# MAGIC     (SELECT COUNT(*) FROM mdm.silver_entity_matches
# MAGIC       WHERE match_status = 'HIGH_CONFIDENCE_CANDIDATE')                 AS high_confidence_matches,
# MAGIC     (SELECT COUNT(*) FROM mdm.silver_match_conflicts)                   AS match_conflicts,
# MAGIC     (SELECT COUNT(*) FROM mdm.gold_customer_master)                     AS golden_customers,
# MAGIC     (SELECT COUNT(*) FROM mdm.gold_batch_anomaly_scores
# MAGIC       WHERE is_anomalous = TRUE)                                        AS anomalous_batches;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW mdm.vw_record_lineage AS
# MAGIC SELECT
# MAGIC     g.golden_customer_id,
# MAGIC     g.erp_customer_id,
# MAGIC     g.golden_customer_name,
# MAGIC     g.golden_meter_id,
# MAGIC     g.resolution_status,
# MAGIC     g.match_score,
# MAGIC     g.erp_source_record_id,
# MAGIC     g.erp_batch_id,
# MAGIC     b.source_file           AS erp_source_file,
# MAGIC     b.record_hash           AS erp_bronze_hash,
# MAGIC     b.ingestion_timestamp   AS erp_bronze_ingested_at,
# MAGIC     g.ops_event_id,
# MAGIC     g.ops_batch_id,
# MAGIC     o.source_file           AS ops_source_file,
# MAGIC     o.record_hash           AS ops_bronze_hash,
# MAGIC     g.latest_source_version_rejected
# MAGIC FROM mdm.gold_customer_master g
# MAGIC LEFT JOIN mdm.bronze_erp_customers b
# MAGIC     ON g.erp_source_record_id = b.source_record_id
# MAGIC    AND g.erp_batch_id = b.batch_id
# MAGIC LEFT JOIN mdm.bronze_ops_events o
# MAGIC     ON g.ops_event_id = o.event_id
# MAGIC    AND g.ops_batch_id = o.batch_id;
# MAGIC
# MAGIC CREATE OR REPLACE VIEW mdm.vw_business_impact AS
# MAGIC SELECT
# MAGIC     batch_id,
# MAGIC     COUNT(*)                                                                AS total_exceptions,
# MAGIC     SUM(CASE WHEN quarantine_type = 'DQ_FAILURE' THEN 1 ELSE 0 END)         AS dq_failures,
# MAGIC     SUM(CASE WHEN quarantine_type = 'SOURCE_ID_CONFLICT' THEN 1 ELSE 0 END) AS id_conflicts,
# MAGIC     COLLECT_SET(source_system)                                              AS affected_sources
# MAGIC FROM mdm.silver_quarantine
# MAGIC GROUP BY batch_id;
# MAGIC
# MAGIC SELECT * FROM mdm.vw_executive_kpis;
