# Databricks notebook source
# MAGIC %md
# MAGIC # Utility360 — Anomaly Detection & Exception Risk Scoring
# MAGIC
# MAGIC **Effort Pillar:** Data Science (15%)
# MAGIC
# MAGIC Two explainable intelligence components:
# MAGIC 1. **Batch-Level Anomaly Detection**: Combines robust statistical z-score (MAD/std across batches) with unsupervised `IsolationForest` (scikit-learn) on batch health rates (`invalid_rate`, `duplicate_rate`, `late_arrival_rate`). Rate features keep a deliberately larger but clean scale batch from looking faulty solely because it contains more rows.
# MAGIC 2. **Record-Level Exception Risk Scoring**: Transparent weighted risk model (0–100) prioritizing quarantine records, duplicates, and match conflicts into `CRITICAL` / `HIGH` / `MEDIUM` / `LOW` tiers for data stewards.
# MAGIC 3. **Simple Evaluation / Validation**: Evaluates batch anomaly detection precision, recall, and F1 against the known injected fault batch (`BATCH_008` `MIXED_FAULT`).

# COMMAND ----------

import math
import json
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

try:
    from sklearn.ensemble import IsolationForest
    from sklearn.preprocessing import StandardScaler
    HAS_SKLEARN = True
except ImportError:
    HAS_SKLEARN = False

CATALOG = "lakshmanan_palaniappan"
SCHEMA = "mdm"
KNOWN_FAULT_BATCH = "BATCH_008"

BRONZE_ERP = f"{CATALOG}.{SCHEMA}.bronze_erp_customers"
BRONZE_OPS = f"{CATALOG}.{SCHEMA}.bronze_ops_events"
SILVER_OPS = f"{CATALOG}.{SCHEMA}.silver_ops_events"
SILVER_QUARANTINE = f"{CATALOG}.{SCHEMA}.silver_quarantine"
SILVER_DUPLICATES = f"{CATALOG}.{SCHEMA}.silver_duplicate_records"
SILVER_MATCHES = f"{CATALOG}.{SCHEMA}.silver_entity_matches"

GOLD_BATCH_ANOMALIES = f"{CATALOG}.{SCHEMA}.gold_batch_anomaly_scores"
GOLD_EXCEPTION_RISK = f"{CATALOG}.{SCHEMA}.gold_exception_risk_scores"
GOLD_MODEL_EVAL = f"{CATALOG}.{SCHEMA}.gold_model_evaluation"

spark.sql(f"USE CATALOG `{CATALOG}`")
spark.sql(f"USE SCHEMA `{SCHEMA}`")

print("scikit-learn available:", HAS_SKLEARN)

# COMMAND ----------

# 1. Build per-batch feature matrix
erp_b = spark.table(BRONZE_ERP).groupBy("batch_id").agg(F.count("*").alias("erp_record_count"))
ops_b = spark.table(BRONZE_OPS).groupBy("batch_id").agg(F.count("*").alias("ops_record_count"))

quar_b = spark.table(SILVER_QUARANTINE).groupBy("batch_id").agg(
    F.count("*").alias("invalid_record_count")
)
dup_b = spark.table(SILVER_DUPLICATES).groupBy("batch_id").agg(
    F.count("*").alias("duplicate_record_count")
)
late_b = spark.table(SILVER_OPS).filter(F.col("is_late_arrival") == True).groupBy("batch_id").agg(
    F.count("*").alias("late_arrival_count")
)

batch_features_df = (
    erp_b.join(ops_b, on="batch_id", how="outer")
         .join(quar_b, on="batch_id", how="left")
         .join(dup_b, on="batch_id", how="left")
         .join(late_b, on="batch_id", how="left")
         .na.fill(0)
         .withColumn("total_records", F.col("erp_record_count") + F.col("ops_record_count"))
         .withColumn("invalid_rate", F.when(F.col("total_records") > 0, F.col("invalid_record_count") / F.col("total_records")).otherwise(0.0))
         .withColumn("duplicate_rate", F.when(F.col("total_records") > 0, F.col("duplicate_record_count") / F.col("total_records")).otherwise(0.0))
         .withColumn("late_arrival_rate", F.when(F.col("ops_record_count") > 0, F.col("late_arrival_count") / F.col("ops_record_count")).otherwise(0.0))
         .orderBy("batch_id")
)

pdf = batch_features_df.toPandas()
display(batch_features_df)

# COMMAND ----------

# 2. Compute Statistical Z-Score + IsolationForest Anomaly Score
feature_cols = ["invalid_rate", "duplicate_rate", "late_arrival_rate"]
X = pdf[feature_cols].astype(float).fillna(0.0).values

# Robust statistical max z-score (using median + MAD fallback to std so single spike stands out)
z_scores = np.zeros(len(pdf))
for idx, col in enumerate(feature_cols):
    vals = X[:, idx]
    med = np.median(vals)
    std = np.std(vals)
    if std > 1e-9:
        col_z = np.abs((vals - med) / std)
        z_scores = np.maximum(z_scores, col_z)

pdf["statistical_z_score"] = np.round(z_scores, 4)

# IsolationForest (unsupervised ML)
if HAS_SKLEARN and len(pdf) >= 4:
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)
    iso = IsolationForest(
        n_estimators=100,
        contamination="auto",
        random_state=42,
    )
    iso.fit(X_scaled)
    # decision_function returns higher for normal, lower (negative) for anomalies
    raw_scores = -iso.decision_function(X_scaled)
    min_s, max_s = raw_scores.min(), raw_scores.max()
    if max_s - min_s > 1e-9:
        iso_norm = (raw_scores - min_s) / (max_s - min_s)
    else:
        iso_norm = np.zeros(len(pdf))
    pdf["isolation_forest_score"] = np.round(iso_norm, 4)
else:
    # Deterministic normalized z-score fallback
    pdf["isolation_forest_score"] = np.round(np.clip(z_scores / 3.0, 0.0, 1.0), 4)

# Combined score in [0, 100]
stat_component = np.clip(pdf["statistical_z_score"] / 3.0, 0.0, 1.0) * 50.0
ml_component = pdf["isolation_forest_score"] * 50.0
pdf["combined_anomaly_score"] = np.round(stat_component + ml_component, 2)

# Flag anomalous if combined score >= 60 OR any invalid records detected
pdf["is_anomalous"] = (pdf["combined_anomaly_score"] >= 60.0) | (pdf["invalid_record_count"] > 0)

def explain_batch_anomaly(row):
    reasons = []
    if row["invalid_record_count"] > 0:
        reasons.append(f"{int(row['invalid_record_count'])} invalid/quarantined record(s)")
    if row["duplicate_record_count"] > 0:
        reasons.append(f"{int(row['duplicate_record_count'])} duplicate delivery(s)")
    if row["late_arrival_count"] > 0:
        reasons.append(f"{int(row['late_arrival_count'])} late-arriving event(s)")
    if row["statistical_z_score"] >= 2.0:
        reasons.append(f"elevated statistical z-score ({row['statistical_z_score']:.2f})")
    return "; ".join(reasons) if reasons else "Within normal baseline envelope"

pdf["anomaly_reason"] = pdf.apply(explain_batch_anomaly, axis=1)
pdf["ground_truth_fault"] = pdf["batch_id"] == KNOWN_FAULT_BATCH

anomaly_spark_df = spark.createDataFrame(pdf).withColumn("scored_at", F.current_timestamp())

(
    anomaly_spark_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_BATCH_ANOMALIES)
)

display(spark.table(GOLD_BATCH_ANOMALIES).orderBy(F.col("combined_anomaly_score").desc()))

# COMMAND ----------

# 3. Simple Evaluation / Validation against Known Ground Truth (BATCH_008)
tp = int(((pdf["is_anomalous"]) & (pdf["ground_truth_fault"])).sum())
fp = int(((pdf["is_anomalous"]) & (~pdf["ground_truth_fault"])).sum())
fn = int(((~pdf["is_anomalous"]) & (pdf["ground_truth_fault"])).sum())
tn = int(((~pdf["is_anomalous"]) & (~pdf["ground_truth_fault"])).sum())

precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

eval_rows = [
    ("batch_anomaly_detector", "TRUE_POSITIVES", float(tp), f"Correctly flagged {KNOWN_FAULT_BATCH}"),
    ("batch_anomaly_detector", "FALSE_POSITIVES", float(fp), "Normal batches flagged as anomalous"),
    ("batch_anomaly_detector", "FALSE_NEGATIVES", float(fn), "Injected fault batches missed"),
    ("batch_anomaly_detector", "TRUE_NEGATIVES", float(tn), "Normal batches cleared"),
    ("batch_anomaly_detector", "PRECISION", round(precision, 4), "TP / (TP + FP)"),
    ("batch_anomaly_detector", "RECALL", round(recall, 4), "TP / (TP + FN)"),
    ("batch_anomaly_detector", "F1_SCORE", round(f1, 4), "Harmonic mean of precision & recall"),
]

eval_schema = T.StructType([
    T.StructField("model_name", T.StringType(), False),
    T.StructField("metric_name", T.StringType(), False),
    T.StructField("metric_value", T.DoubleType(), False),
    T.StructField("notes", T.StringType(), False),
])

eval_df = spark.createDataFrame(eval_rows, eval_schema).withColumn("evaluated_at", F.current_timestamp())
eval_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_MODEL_EVAL)

display(eval_df)
print(f"Batch Anomaly Evaluation — Precision: {precision:.2f}, Recall: {recall:.2f}, F1: {f1:.2f}")

# COMMAND ----------

# 4. Record-Level Exception Risk Scoring (0-100) for Prioritised Steward Queue
quar_risk = (
    spark.table(SILVER_QUARANTINE)
    .select(
        F.concat(F.lit("QUAR-"), F.col("batch_id"), F.lit("-"), F.col("source_record_key")).alias("exception_id"),
        F.col("quarantine_type").alias("exception_type"),
        F.col("source_system"),
        F.col("batch_id"),
        F.col("source_record_key").alias("entity_key"),
        (
            F.when(F.col("quarantine_type") == "SOURCE_ID_CONFLICT", F.lit(92.0))
             .when(F.col("dq_error_reason").contains("MISSING_METER_ID"), F.lit(85.0))
             .when(F.col("dq_error_reason").contains("INVALID_METER_NUMBER"), F.lit(82.0))
             .when(F.col("dq_error_reason").contains("INVALID_CUSTOMER_STATUS"), F.lit(70.0))
             .otherwise(F.lit(65.0))
        ).alias("risk_score"),
        F.col("dq_error_reason").alias("risk_factors"),
    )
)

dup_risk = (
    spark.table(SILVER_DUPLICATES)
    .select(
        F.concat(F.lit("DUP-"), F.col("batch_id"), F.lit("-"), F.col("source_record_key")).alias("exception_id"),
        F.lit("DUPLICATE_DELIVERY").alias("exception_type"),
        F.col("source_system"),
        F.col("batch_id"),
        F.col("source_record_key").alias("entity_key"),
        F.lit(35.0).alias("risk_score"),
        F.col("duplicate_reason").alias("risk_factors"),
    )
)

match_risk = (
    spark.table(SILVER_MATCHES)
    .filter(F.col("match_status").isin("REVIEW_REQUIRED", "REVIEW_AMBIGUOUS", "REVIEW_METER_CONFLICT"))
    .select(
        F.concat(F.lit("MATCH-"), F.col("erp_customer_id"), F.lit("-"), F.col("ops_meter_norm")).alias("exception_id"),
        F.col("match_status").alias("exception_type"),
        F.lit("CROSS_SYSTEM").alias("source_system"),
        F.lit("LATEST").alias("batch_id"),
        F.concat(F.col("erp_customer_id"), F.lit("|"), F.col("ops_meter_norm")).alias("entity_key"),
        F.round(
            F.when(F.col("match_status") == "REVIEW_METER_CONFLICT", F.lit(90.0))
             .when(F.col("match_status") == "REVIEW_AMBIGUOUS", F.lit(78.0))
             .otherwise(F.lit(60.0) + (1.0 - F.col("match_score")) * 30.0),
            2,
        ).alias("risk_score"),
        F.concat(
            F.lit("match_score="), F.col("match_score").cast("string"),
            F.lit(", name_score="), F.col("name_score").cast("string"),
            F.lit(", address_score="), F.col("address_score").cast("string"),
        ).alias("risk_factors"),
    )
)

exception_risk_df = (
    quar_risk.unionByName(dup_risk)
             .unionByName(match_risk)
             .withColumn(
                 "priority_tier",
                 F.when(F.col("risk_score") >= 85.0, F.lit("CRITICAL"))
                  .when(F.col("risk_score") >= 70.0, F.lit("HIGH"))
                  .when(F.col("risk_score") >= 45.0, F.lit("MEDIUM"))
                  .otherwise(F.lit("LOW")),
             )
             .withColumn("scored_at", F.current_timestamp())
)

(
    exception_risk_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_EXCEPTION_RISK)
)

display(spark.table(GOLD_EXCEPTION_RISK).orderBy(F.col("risk_score").desc()))
print("--------------------------------------------------------")
print("UTILITY360 ANOMALY & EXCEPTION RISK SCORING COMPLETED")
print("--------------------------------------------------------")
