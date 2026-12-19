# Databricks notebook source
# MAGIC %md
# MAGIC # Utility360 — Evidence-Grounded AI Incident Assistant
# MAGIC
# MAGIC **Model:** `system.ai.claude-haiku-5-5` (cost-efficient, within $40 budget)
# MAGIC
# MAGIC Summarises actual pipeline evidence (audit logs, DQ metrics, quarantine rows, anomaly scores) to produce:
# MAGIC - Root-cause category (`SOURCE_DATA_ISSUE` | `TRANSIENT_TECHNICAL` | `DOWNSTREAM_DEPENDENCY` | `NORMAL`)
# MAGIC - Concise incident summary grounded strictly in observed counts & keys
# MAGIC - Affected datasets and records
# MAGIC - Recommended safe next action (always `requires_approval = True` for any mutating action!)
# MAGIC
# MAGIC Includes a deterministic fallback if AI endpoint calls are disabled or rate-limited.

# COMMAND ----------

import json
import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"
AI_MODEL = "system.ai.claude-haiku-5-5"
USE_LIVE_AI = True   # Set False for zero-cost offline testing

ANOMALY_TABLE = f"{CATALOG}.{SCHEMA}.gold_batch_anomaly_scores"
QUARANTINE_TABLE = f"{CATALOG}.{SCHEMA}.silver_quarantine"
DUPLICATES_TABLE = f"{CATALOG}.{SCHEMA}.silver_duplicate_records"
AUDIT_TABLE = f"{CATALOG}.{SCHEMA}.bronze_ingestion_audit"
MATCH_CONFLICTS_TABLE = f"{CATALOG}.{SCHEMA}.silver_match_conflicts"
OUTPUT_TABLE = f"{CATALOG}.{SCHEMA}.gold_ai_incident_briefs"

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

# COMMAND ----------

# Collect real evidence for all anomalous batches (plus latest healthy batch for comparison)
anomalous_batches = [
    r["batch_id"]
    for r in spark.table(ANOMALY_TABLE)
    .filter(F.col("is_anomalous") == True)
    .select("batch_id")
    .collect()
]

if not anomalous_batches:
    print("No anomalous batches found; summarizing latest batch.")
    latest = spark.table(ANOMALY_TABLE).orderBy(F.col("batch_id").desc()).first()
    target_batches = [latest["batch_id"]] if latest else []
else:
    target_batches = sorted(anomalous_batches)

print("Target batches for incident briefs:", target_batches)

# COMMAND ----------

def build_evidence_packet(batch_id: str) -> dict:
    anomaly_row = (
        spark.table(ANOMALY_TABLE)
        .filter(F.col("batch_id") == batch_id)
        .first()
    )
    quar_rows = (
        spark.table(QUARANTINE_TABLE)
        .filter(F.col("batch_id") == batch_id)
        .select("source_system", "source_record_key", "quarantine_type", "dq_error_reason")
        .limit(20)
        .collect()
    )
    dup_rows = (
        spark.table(DUPLICATES_TABLE)
        .filter(F.col("batch_id") == batch_id)
        .select("source_system", "source_record_key", "duplicate_reason")
        .limit(20)
        .collect()
    )
    audit_rows = (
        spark.table(AUDIT_TABLE)
        .filter(F.col("batch_id") == batch_id)
        .select("source_system", "expected_record_count", "observed_record_count", "status")
        .limit(10)
        .collect()
    )

    return {
        "batch_id": batch_id,
        "anomaly_metrics": {
            "erp_record_count": int(anomaly_row["erp_record_count"]) if anomaly_row else 0,
            "ops_record_count": int(anomaly_row["ops_record_count"]) if anomaly_row else 0,
            "invalid_record_count": int(anomaly_row["invalid_record_count"]) if anomaly_row else 0,
            "duplicate_record_count": int(anomaly_row["duplicate_record_count"]) if anomaly_row else 0,
            "late_arrival_count": int(anomaly_row["late_arrival_count"]) if anomaly_row else 0,
            "statistical_z_score": float(anomaly_row["statistical_z_score"]) if anomaly_row else 0.0,
            "isolation_forest_score": float(anomaly_row["isolation_forest_score"]) if anomaly_row else 0.0,
            "combined_anomaly_score": float(anomaly_row["combined_anomaly_score"]) if anomaly_row else 0.0,
            "is_anomalous": bool(anomaly_row["is_anomalous"]) if anomaly_row else False,
            "anomaly_reason": str(anomaly_row["anomaly_reason"]) if anomaly_row else "",
        },
        "audit_statuses": [r.asDict() for r in audit_rows],
        "quarantine_samples": [r.asDict() for r in quar_rows],
        "duplicate_samples": [r.asDict() for r in dup_rows],
    }


def deterministic_brief(evidence: dict) -> dict:
    m = evidence["anomaly_metrics"]
    if not m["is_anomalous"]:
        return {
            "severity": "LOW",
            "root_cause_category": "NORMAL",
            "incident_summary": (
                f"Batch {evidence['batch_id']} completed within baseline thresholds "
                f"(ERP={m['erp_record_count']}, OPS={m['ops_record_count']}, invalid=0)."
            ),
            "affected_datasets": "None",
            "recommended_next_action": "No remediation required. Continue automated monitoring.",
            "requires_approval": False,
        }

    affected = sorted({q["source_system"] for q in evidence["quarantine_samples"]} |
                      {d["source_system"] for d in evidence["duplicate_samples"]})
    reasons = sorted({q["dq_error_reason"] for q in evidence["quarantine_samples"]})
    return {
        "severity": "HIGH" if m["combined_anomaly_score"] >= 75 else "MEDIUM",
        "root_cause_category": "SOURCE_DATA_ISSUE",
        "incident_summary": (
            f"Batch {evidence['batch_id']} scored {m['combined_anomaly_score']}/100 anomaly risk "
            f"(z-score={m['statistical_z_score']}, IsolationForest={m['isolation_forest_score']}). "
            f"Detected {m['invalid_record_count']} quarantined record(s), "
            f"{m['duplicate_record_count']} duplicate delivery(s), and "
            f"{m['late_arrival_count']} late-arriving event(s). "
            f"Reasons: {', '.join(reasons) if reasons else m['anomaly_reason']}."
        ),
        "affected_datasets": (
            f"bronze_erp_customers, bronze_ops_events -> silver_quarantine, silver_duplicate_records "
            f"(sources: {', '.join(affected) if affected else 'UNKNOWN'})"
        ),
        "recommended_next_action": (
            "Keep invalid records quarantined in Silver (no data deleted). "
            "Open steward approval queue to inspect affected keys and notify upstream ERP/Operations owners "
            "to submit a corrected immutable batch ID (never overwrite Bronze)."
        ),
        "requires_approval": True,
    }


def call_databricks_ai(evidence: dict) -> tuple[dict, str]:
    prompt = (
        "You are a senior Utilities Data Engineering SRE. "
        "Analyze ONLY the JSON evidence below and return strictly a JSON object with keys: "
        "severity (CRITICAL|HIGH|MEDIUM|LOW), "
        "root_cause_category (SOURCE_DATA_ISSUE|TRANSIENT_TECHNICAL|DOWNSTREAM_DEPENDENCY|NORMAL), "
        "incident_summary (max 3 concise sentences citing exact counts and keys), "
        "affected_datasets (comma-separated table names), "
        "recommended_next_action (safe non-destructive step; require human approval for any data change), "
        "requires_approval (boolean). "
        "Do NOT invent facts not present in the evidence.\n\n"
        f"EVIDENCE:\n{json.dumps(evidence, indent=2)}"
    )
    escaped_prompt = prompt.replace("'", "''")
    try:
        sql = f"SELECT ai_query('{AI_MODEL}', '{escaped_prompt}') AS ai_response"
        raw_text = spark.sql(sql).first()["ai_response"]
        # Strip optional markdown code fences
        cleaned = raw_text.strip()
        if cleaned.startswith("```"):
            cleaned = cleaned.split("\n", 1)[1].rsplit("```", 1)[0].strip()
        parsed = json.loads(cleaned)
        required_keys = {"severity", "root_cause_category", "incident_summary", "affected_datasets", "recommended_next_action", "requires_approval"}
        if required_keys.issubset(parsed.keys()):
            return parsed, "LIVE_AI"
    except Exception as exc:
        print(f"Live AI call fallback triggered for {evidence['batch_id']}: {exc}")

    return deterministic_brief(evidence), "DETERMINISTIC_FALLBACK"

# COMMAND ----------

brief_rows = []
now_ts = datetime.now(timezone.utc).replace(tzinfo=None)

for batch_id in target_batches:
    evidence = build_evidence_packet(batch_id)
    if USE_LIVE_AI:
        result, mode = call_databricks_ai(evidence)
    else:
        result, mode = deterministic_brief(evidence), "DETERMINISTIC_FALLBACK"

    brief_rows.append((
        str(uuid.uuid4()),
        batch_id,
        str(result["severity"]),
        str(result["root_cause_category"]),
        str(result["incident_summary"]),
        str(result["affected_datasets"]),
        json.dumps(evidence),
        str(result["recommended_next_action"]),
        bool(result["requires_approval"]),
        AI_MODEL if mode == "LIVE_AI" else "DETERMINISTIC_RULE_ENGINE",
        mode,
        now_ts,
    ))

brief_schema = T.StructType([
    T.StructField("brief_id", T.StringType(), False),
    T.StructField("batch_id", T.StringType(), False),
    T.StructField("severity", T.StringType(), False),
    T.StructField("root_cause_category", T.StringType(), False),
    T.StructField("incident_summary", T.StringType(), False),
    T.StructField("affected_datasets", T.StringType(), False),
    T.StructField("evidence_json", T.StringType(), False),
    T.StructField("recommended_next_action", T.StringType(), False),
    T.StructField("requires_approval", T.BooleanType(), False),
    T.StructField("model_name", T.StringType(), False),
    T.StructField("generation_mode", T.StringType(), False),
    T.StructField("generated_at", T.TimestampType(), False),
])

briefs_df = spark.createDataFrame(brief_rows, brief_schema)
(
    briefs_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(OUTPUT_TABLE)
)

display(spark.table(OUTPUT_TABLE))
print("--------------------------------------------------------")
print("UTILITY360 AI INCIDENT BRIEFS GENERATED SUCCESSFULLY")
print("--------------------------------------------------------")
