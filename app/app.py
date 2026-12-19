"""Utility360 — Operational Console & Steward Workbench (Streamlit).

Supports two modes automatically:
  1. LIVE DATABRICKS MODE: set env vars DATABRICKS_SERVER_HOSTNAME,
     DATABRICKS_HTTP_PATH, and DATABRICKS_TOKEN (or Databricks App OAuth).
  2. DEMO / OFFLINE MODE: schema-faithful synthetic mirror of
     lakshmanan_palaniappan.mdm (BATCH_001..BATCH_010 with BATCH_008 MIXED_FAULT).
"""

from __future__ import annotations

import json
import os
import threading
import uuid
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

CATALOG = os.getenv("UNITY_CATALOG", "lakshmanan_palaniappan")
SCHEMA = os.getenv("UNITY_SCHEMA", "mdm")

st.set_page_config(
    page_title="Utility360 — MDM Operations Console",
    page_icon="⚡",
    layout="wide",
)
st.markdown(
    """
    <style>
      :root { --u360-ink:#14213d; --u360-teal:#087f8c; --u360-blue:#3157a4; --u360-lime:#d5ef75; --u360-gold:#f2a65a; }
      .stApp { background: radial-gradient(ellipse at 8% 0%, rgba(49,87,164,.10), transparent 34%), linear-gradient(180deg,#f3f7fb 0%,#f8fafc 360px); }
      [data-testid="stSidebar"] { background:linear-gradient(180deg,#14213d 0%,#1b365d 100%); }
      [data-testid="stSidebar"] * { color:#f3f7ff; }
      [data-testid="stMetric"] { background:linear-gradient(145deg,#fff 10%,#f1f7fb 100%); border:1px solid rgba(49,87,164,.14); border-left:4px solid var(--u360-teal); border-radius:14px; padding:14px 16px; box-shadow:0 5px 18px rgba(20,33,61,.065); min-height:116px; }
      [data-testid="stMetricLabel"] { color:var(--u360-ink); font-weight:650; }
      [data-testid="stMetricValue"] { color:var(--u360-blue); }
      .stTabs [data-baseweb="tab-list"] { gap:.4rem; padding:5px; background:#e7edf5; border-radius:12px; }
      .stTabs [data-baseweb="tab"] { border-radius:9px; font-weight:650; }
      .stTabs [aria-selected="true"] { background:#fff; box-shadow:0 2px 8px rgba(20,33,61,.09); }
      div[data-testid="stAlert"] { border-radius:12px; }
      .u360-hero { background:linear-gradient(115deg,#14213d 0%,#1f5478 72%,#087f8c 100%); border-radius:20px; padding:26px 30px; margin:0 0 16px 0; color:#fff; box-shadow:0 12px 30px rgba(20,33,61,.17); position:relative; overflow:hidden; }
      .u360-hero:after { content:''; position:absolute; right:-35px; top:-90px; width:250px; height:250px; border:35px solid rgba(213,239,117,.16); border-radius:50%; }
      .u360-kicker { text-transform:uppercase; letter-spacing:.13em; color:var(--u360-lime); font-size:.74rem; font-weight:750; }
      .u360-hero-title { font-size:2rem; font-weight:780; margin:.35rem 0; color:#fff; }
      .u360-hero-copy { color:#e4eff9; font-size:1rem; }
    </style>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Databricks SQL helper (supports native Databricks Apps OAuth AND PAT env vars)
# ---------------------------------------------------------------------------
_db_lock = threading.RLock()


@st.cache_resource(show_spinner=False)
def _get_db_connection():
    from databricks import sql as dbsql  # imported lazily for offline mode

    warehouse_id = os.getenv("DATABRICKS_WAREHOUSE_ID")
    if warehouse_id:
        from databricks.sdk.core import Config

        cfg = Config()
        return dbsql.connect(
            server_hostname=cfg.host,
            http_path=f"/sql/1.0/warehouses/{warehouse_id}",
            credentials_provider=lambda: cfg.authenticate,
        )

    return dbsql.connect(
        server_hostname=os.environ["DATABRICKS_SERVER_HOSTNAME"],
        http_path=os.environ["DATABRICKS_HTTP_PATH"],
        access_token=os.environ["DATABRICKS_TOKEN"],
    )


def has_databricks_config() -> bool:
    return bool(
        os.getenv("DATABRICKS_WAREHOUSE_ID")
        or (
            os.getenv("DATABRICKS_SERVER_HOSTNAME")
            and os.getenv("DATABRICKS_HTTP_PATH")
            and os.getenv("DATABRICKS_TOKEN")
        )
    )


def query_databricks(sql: str) -> pd.DataFrame:
    with _db_lock:
        conn = _get_db_connection()
        cur = conn.cursor()
        try:
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)
        finally:
            cur.close()


def append_review_audit_live(record: dict) -> None:
    def esc(val: str) -> str:
        return str(val).replace("'", "''")

    insert_sql = f"""
    INSERT INTO {CATALOG}.{SCHEMA}.silver_review_audit
    VALUES (
        '{esc(record["audit_id"])}',
        '{esc(record["target_type"])}',
        '{esc(record["target_key"])}',
        '{esc(record["previous_status"])}',
        '{esc(record["proposed_action"])}',
        '{esc(record["execution_mode"])}',
        '{esc(record["reviewer"])}',
        '{esc(record["reviewer_notes"])}',
        TIMESTAMP '{record["reviewed_at"]}'
    )
    """
    with _db_lock:
        conn = _get_db_connection()
        cur = conn.cursor()
        try:
            cur.execute(insert_sql)
        finally:
            cur.close()


# ---------------------------------------------------------------------------
# Schema-faithful offline sample data (mirrors 01_source_simulator.py)
# ---------------------------------------------------------------------------
def build_demo_data() -> dict[str, pd.DataFrame]:
    kpis = pd.DataFrame(
        [
            {
                "bronze_erp_rows": 43,
                "bronze_ops_rows": 43,
                "silver_current_customers": 23,
                "quarantined_records": 2,
                "duplicate_deliveries": 2,
                "high_confidence_matches": 20,
                "match_conflicts": 0,
                "golden_customers": 23,
                "anomalous_batches": 1,
            }
        ]
    )

    batches = []
    for b in range(1, 11):
        bid = f"BATCH_{b:03d}"
        is_fault = b == 8
        erp_cnt = 5 if b == 1 else (5 if is_fault else 4)
        ops_cnt = 5 if b == 1 else (5 if is_fault else 4)
        inv = 2 if is_fault else 0
        dup = 2 if is_fault else 0
        late = 1 if is_fault else 0
        z = 2.85 if is_fault else round(0.15 + (b % 3) * 0.08, 2)
        iso = 0.96 if is_fault else round(0.08 + (b % 4) * 0.04, 2)
        combined = round(min(100.0, (z / 3.0) * 50 + iso * 50), 2)
        batches.append(
            {
                "batch_id": bid,
                "erp_record_count": erp_cnt,
                "ops_record_count": ops_cnt,
                "invalid_record_count": inv,
                "duplicate_record_count": dup,
                "late_arrival_count": late,
                "statistical_z_score": z,
                "isolation_forest_score": iso,
                "combined_anomaly_score": combined,
                "is_anomalous": is_fault,
                "anomaly_reason": (
                    "2 invalid/quarantined record(s); 2 duplicate delivery(s); "
                    "1 late-arriving event(s); elevated statistical z-score (2.85)"
                    if is_fault
                    else "Within normal baseline envelope"
                ),
            }
        )
    anomalies_df = pd.DataFrame(batches)

    recon_df = pd.DataFrame(
        [
            {
                "check_name": "ERP_BRONZE_TO_SILVER",
                "expected_count": 43,
                "actual_count": 43,
                "passed": True,
                "rule_description": "bronze_erp == history + quarantine + duplicates",
            },
            {
                "check_name": "OPS_BRONZE_TO_SILVER",
                "expected_count": 43,
                "actual_count": 43,
                "passed": True,
                "rule_description": "bronze_ops == clean_events + quarantine + duplicates",
            },
            {
                "check_name": "ERP_SILVER_TO_GOLD",
                "expected_count": 23,
                "actual_count": 23,
                "passed": True,
                "rule_description": "silver_erp_customers == gold_customer_master",
            },
            {
                "check_name": "GOLD_KEY_UNIQUENESS",
                "expected_count": 23,
                "actual_count": 23,
                "passed": True,
                "rule_description": "golden_customer_id must be unique",
            },
        ]
    )

    exceptions_df = pd.DataFrame(
        [
            {
                "exception_id": "QUAR-BATCH_008-ERP-ERP019-V001",
                "exception_type": "DQ_FAILURE",
                "source_system": "ERP",
                "batch_id": "BATCH_008",
                "entity_key": "ERP-ERP019-V001",
                "risk_score": 85.0,
                "priority_tier": "CRITICAL",
                "risk_factors": "MISSING_METER_ID; INVALID_CUSTOMER_STATUS",
                "evidence_payload": json.dumps(
                    {
                        "source_record_id": "ERP-ERP019-V001",
                        "customer_id": "ERP019",
                        "meter_id": "",
                        "status": "UNKNOWN",
                        "batch_id": "BATCH_008",
                    }
                ),
            },
            {
                "exception_id": "QUAR-BATCH_008-OPS-EVT-B008-ERP019-V001",
                "exception_type": "DQ_FAILURE",
                "source_system": "OPERATIONS",
                "batch_id": "BATCH_008",
                "entity_key": "OPS-EVT-B008-ERP019-V001",
                "risk_score": 82.0,
                "priority_tier": "HIGH",
                "risk_factors": "INVALID_METER_NUMBER; LATE_ARRIVAL_EVENT (30d lag)",
                "evidence_payload": json.dumps(
                    {
                        "event_id": "OPS-EVT-B008-ERP019-V001",
                        "meter_number": "INVALID-METER",
                        "event_timestamp": "2026-11-01T00:00:00+00:00",
                        "batch_id": "BATCH_008",
                    }
                ),
            },
            {
                "exception_id": "DUP-BATCH_008-ERP-ERP018-V001",
                "exception_type": "DUPLICATE_DELIVERY",
                "source_system": "ERP",
                "batch_id": "BATCH_008",
                "entity_key": "ERP-ERP018-V001",
                "risk_score": 35.0,
                "priority_tier": "LOW",
                "risk_factors": "REPEATED_SOURCE_RECORD_ID",
                "evidence_payload": json.dumps(
                    {
                        "source_record_id": "ERP-ERP018-V001",
                        "duplicate_reason": "REPEATED_SOURCE_RECORD_ID",
                        "batch_id": "BATCH_008",
                    }
                ),
            },
            {
                "exception_id": "DUP-BATCH_008-OPS-EVT-B008-ERP018-V001",
                "exception_type": "DUPLICATE_DELIVERY",
                "source_system": "OPERATIONS",
                "batch_id": "BATCH_008",
                "entity_key": "OPS-EVT-B008-ERP018-V001",
                "risk_score": 35.0,
                "priority_tier": "LOW",
                "risk_factors": "REPEATED_EVENT_ID",
                "evidence_payload": json.dumps(
                    {
                        "event_id": "OPS-EVT-B008-ERP018-V001",
                        "duplicate_reason": "REPEATED_EVENT_ID",
                        "batch_id": "BATCH_008",
                    }
                ),
            },
        ]
    )

    ai_briefs_df = pd.DataFrame(
        [
            {
                "batch_id": "BATCH_008",
                "severity": "HIGH",
                "root_cause_category": "SOURCE_DATA_ISSUE",
                "incident_summary": (
                    "BATCH_008 scored 95.5/100 anomaly risk (z-score=2.85, IsolationForest=0.96). "
                    "Detected 2 quarantined records (ERP-ERP019-V001 missing meter_id with UNKNOWN status; "
                    "OPS-EVT-B008-ERP019-V001 with INVALID-METER and 30-day late arrival) and "
                    "2 duplicate deliveries for ERP018. Bronze counts reconciled cleanly, ruling out a transient ingestion failure."
                ),
                "affected_datasets": "bronze_erp_customers, bronze_ops_events -> silver_quarantine, silver_duplicate_records",
                "recommended_next_action": (
                    "Keep invalid records quarantined in Silver (no data deleted). "
                    "Notify ERP and Operations owners to issue corrected records in a new immutable batch ID "
                    "after steward approval."
                ),
                "requires_approval": True,
                "model_name": "system.ai.claude-haiku-5-5",
                "generation_mode": "DEMO_EVIDENCE_GROUNDED",
            }
        ]
    )

    lineage_df = pd.DataFrame(
        [
            {
                "golden_customer_id": "MDM-ERP001",
                "erp_customer_id": "ERP001",
                "golden_customer_name": "ABC Utilities",
                "ops_source_account_name": "ABC Utility Services",
                "golden_meter_id": "MTR1001",
                "golden_service_type": "RESIDENTIAL",
                "golden_status": "ACTIVE",
                "golden_address": "10 Main Road",
                "resolution_status": "AUTO_MATCHED_HIGH_CONFIDENCE",
                "meter_score": 1.0,
                "name_score": 0.65,
                "address_score": 1.0,
                "match_score": 0.895,
                "erp_source_record_id": "ERP-ERP001-V001",
                "erp_batch_id": "BATCH_001",
                "erp_source_file": "/Volumes/lakshmanan_palaniappan/mdm/raw_data/erp/BATCH_001/customers.csv",
                "erp_bronze_hash": "a3f9c18d...e421",
                "ops_event_id": "OPS-EVT-ERP001-V001",
                "ops_batch_id": "BATCH_001",
                "ops_source_file": "/Volumes/lakshmanan_palaniappan/mdm/raw_data/operations/BATCH_001/events.json",
                "ops_bronze_hash": "7c21b04a...99d2",
                "latest_source_version_rejected": False,
                "latest_ops_event_type": "METER_REGISTERED",
                "latest_ops_event_at": "2026-12-01T00:00:00Z",
                "pending_review_count": 0,
            },
            {
                "golden_customer_id": "MDM-ERP003",
                "erp_customer_id": "ERP003",
                "golden_customer_name": "City Power",
                "ops_source_account_name": "CityPower Limited",
                "golden_meter_id": "MTR1003",
                "golden_service_type": "COMMERCIAL",
                "golden_status": "ACTIVE",
                "golden_address": "30 Main Road",
                "resolution_status": "PENDING_STEWARD_REVIEW",
                "meter_score": 1.0,
                "name_score": 0.4706,
                "address_score": 1.0,
                "match_score": 0.8412,
                "erp_source_record_id": "ERP-ERP003-V001",
                "erp_batch_id": "BATCH_001",
                "erp_source_file": "/Volumes/lakshmanan_palaniappan/mdm/raw_data/erp/BATCH_001/customers.csv",
                "erp_bronze_hash": "b912e47f...31c8",
                "ops_event_id": "OPS-EVT-ERP003-V001",
                "ops_batch_id": "BATCH_001",
                "ops_source_file": "/Volumes/lakshmanan_palaniappan/mdm/raw_data/operations/BATCH_001/events.json",
                "ops_bronze_hash": "4d0f81ac...2b57",
                "latest_source_version_rejected": False,
                "latest_ops_event_type": "METER_REGISTERED",
                "latest_ops_event_at": "2026-12-01T00:00:00Z",
                "pending_review_count": 1,
            },
        ]
    )

    match_status_df = (
        lineage_df["resolution_status"].fillna("UNMATCHED")
        .value_counts().rename_axis("resolution_status")
        .reset_index(name="customer_count")
    )
    priority_mix_df = (
        exceptions_df["priority_tier"].fillna("UNASSIGNED")
        .value_counts().rename_axis("priority_tier")
        .reset_index(name="exception_count")
    )
    business_kpis = pd.DataFrame([{
                "utility_accounts": 23, "active_accounts": 23, "accounts_with_meter": 23,
                "auto_linked_accounts": 20, "accounts_pending_review": 1,
                "protected_accounts": 1, "multi_source_accounts": 21,
                "recently_updated_accounts": 2, "customers_needing_attention": 3,
                "trusted_customer_profiles": 20, "average_profile_completeness_pct": 100.0,
                "average_match_confidence": 0.91,
        "portfolio_as_of": "Demo snapshot",
    }])
    service_mix_df = pd.DataFrame([
        {"service_segment": "RESIDENTIAL", "account_status": "ACTIVE", "utility_accounts": 12,
         "metered_accounts": 12, "auto_linked_accounts": 10, "accounts_pending_review": 1},
        {"service_segment": "COMMERCIAL", "account_status": "ACTIVE", "utility_accounts": 11,
         "metered_accounts": 11, "auto_linked_accounts": 10, "accounts_pending_review": 0},
    ])
    profile_quality_df = pd.DataFrame([
        {"profile_attribute": label, "complete_accounts": 23, "total_accounts": 23, "completeness_pct": 100.0}
        for label in ("Customer name", "Meter ID", "Service address", "Service type", "Account status")
    ])
    identity_distribution_df = pd.DataFrame([
        {"identity_state": "VERIFIED", "utility_accounts": 21},
        {"identity_state": "UNDER_REVIEW", "utility_accounts": 1},
        {"identity_state": "UNVERIFIED", "utility_accounts": 1},
    ])
    exposure_df = exceptions_df.groupby(["source_system", "priority_tier"], as_index=False).agg(
        affected_source_records=("exception_id", "count"),
        linked_utility_accounts=("entity_key", "nunique"),
        average_risk_score=("risk_score", "mean"), highest_risk_score=("risk_score", "max"),
    )
    exposure_df[["average_risk_score", "highest_risk_score"]] = exposure_df[["average_risk_score", "highest_risk_score"]].round(1)

    return {
        "kpis": kpis,
        "anomalies": anomalies_df,
        "recon": recon_df,
        "exceptions": exceptions_df,
        "ai_briefs": ai_briefs_df,
        "lineage": lineage_df,
        "match_status": match_status_df,
        "priority_mix": priority_mix_df,
        "business_kpis": business_kpis,
        "service_mix": service_mix_df,
        "exception_exposure": exposure_df,
        "profile_quality": profile_quality_df,
        "identity_distribution": identity_distribution_df,
    }


def load_data() -> tuple[dict[str, pd.DataFrame], str, str | None]:
    if has_databricks_config():
        try:
            try:
                lineage = query_databricks(
                    f"SELECT * FROM {CATALOG}.{SCHEMA}.gold_record_lineage ORDER BY erp_customer_id LIMIT 100"
                )
            except Exception:
                # The original view is a provenance-safe fallback for app
                # identities that can read curated views but not the base Gold table.
                lineage = query_databricks(
                    f"SELECT * FROM {CATALOG}.{SCHEMA}.vw_record_lineage ORDER BY erp_customer_id LIMIT 100"
                )
            data = {
                "kpis": query_databricks(f"SELECT * FROM {CATALOG}.{SCHEMA}.vw_executive_kpis"),
                "anomalies": query_databricks(
                    f"SELECT * FROM {CATALOG}.{SCHEMA}.gold_batch_anomaly_scores ORDER BY batch_id"
                ),
                "recon": query_databricks(f"SELECT * FROM {CATALOG}.{SCHEMA}.gold_reconciliation_summary"),
                "exceptions": query_databricks(
                    f"SELECT * FROM {CATALOG}.{SCHEMA}.gold_exception_risk_scores ORDER BY risk_score DESC LIMIT 50"
                ),
                "ai_briefs": query_databricks(
                    f"SELECT * FROM {CATALOG}.{SCHEMA}.gold_ai_incident_briefs ORDER BY generated_at DESC"
                ),
                "lineage": lineage,
                "match_status": query_databricks(
                    f"SELECT resolution_status, COUNT(*) AS customer_count FROM {CATALOG}.{SCHEMA}.gold_customer_master GROUP BY resolution_status ORDER BY customer_count DESC"
                ),
                "priority_mix": query_databricks(
                    f"SELECT priority_tier, COUNT(*) AS exception_count FROM {CATALOG}.{SCHEMA}.gold_exception_risk_scores GROUP BY priority_tier ORDER BY exception_count DESC"
                ),
                "business_kpis": query_databricks(
                    f"""WITH exception_accounts AS (
                         SELECT DISTINCT regexp_extract(entity_key, '(ERP[0-9]+)', 1) AS erp_customer_id
                         FROM {CATALOG}.{SCHEMA}.gold_exception_risk_scores
                         WHERE regexp_extract(entity_key, '(ERP[0-9]+)', 1) <> ''
                       )
                       SELECT COUNT(*) AS utility_accounts,
                         SUM(CASE WHEN upper(g.golden_status) = 'ACTIVE' THEN 1 ELSE 0 END) AS active_accounts,
                         SUM(CASE WHEN NULLIF(TRIM(g.golden_meter_id_norm), '') IS NOT NULL THEN 1 ELSE 0 END) AS accounts_with_meter,
                         SUM(CASE WHEN g.resolution_status = 'AUTO_MATCHED_HIGH_CONFIDENCE' THEN 1 ELSE 0 END) AS auto_linked_accounts,
                         SUM(CASE WHEN g.resolution_status = 'PENDING_STEWARD_REVIEW' THEN 1 ELSE 0 END) AS accounts_pending_review,
                         SUM(CASE WHEN g.latest_source_version_rejected THEN 1 ELSE 0 END) AS protected_accounts,
                         SUM(CASE WHEN g.ops_event_id IS NOT NULL THEN 1 ELSE 0 END) AS multi_source_accounts,
                         SUM(CASE WHEN g.erp_updated_at >= current_timestamp() - INTERVAL 30 DAYS THEN 1 ELSE 0 END) AS recently_updated_accounts,
                         SUM(CASE WHEN g.resolution_status IN ('PENDING_STEWARD_REVIEW', 'ERP_ONLY_UNMATCHED')
                           OR g.latest_source_version_rejected
                           OR NULLIF(TRIM(g.golden_customer_name), '') IS NULL
                           OR NULLIF(TRIM(g.golden_meter_id_norm), '') IS NULL
                           OR NULLIF(TRIM(g.golden_address), '') IS NULL
                           OR NULLIF(TRIM(g.golden_service_type), '') IS NULL
                           OR NULLIF(TRIM(g.golden_status), '') IS NULL
                           OR e.erp_customer_id IS NOT NULL THEN 1 ELSE 0 END) AS customers_needing_attention,
                         SUM(CASE WHEN g.resolution_status IN ('AUTO_MATCHED_HIGH_CONFIDENCE', 'STEWARD_APPROVED_MATCH')
                           AND NULLIF(TRIM(g.golden_customer_name), '') IS NOT NULL
                           AND NULLIF(TRIM(g.golden_meter_id_norm), '') IS NOT NULL
                           AND NULLIF(TRIM(g.golden_address), '') IS NOT NULL
                           AND NULLIF(TRIM(g.golden_service_type), '') IS NOT NULL
                           AND NULLIF(TRIM(g.golden_status), '') IS NOT NULL THEN 1 ELSE 0 END) AS trusted_customer_profiles,
                         ROUND(AVG((CASE WHEN NULLIF(TRIM(g.golden_customer_name), '') IS NOT NULL THEN 1 ELSE 0 END
                           + CASE WHEN NULLIF(TRIM(g.golden_meter_id_norm), '') IS NOT NULL THEN 1 ELSE 0 END
                           + CASE WHEN NULLIF(TRIM(g.golden_address), '') IS NOT NULL THEN 1 ELSE 0 END
                           + CASE WHEN NULLIF(TRIM(g.golden_service_type), '') IS NOT NULL THEN 1 ELSE 0 END
                           + CASE WHEN NULLIF(TRIM(g.golden_status), '') IS NOT NULL THEN 1 ELSE 0 END) / 5.0) * 100, 1) AS average_profile_completeness_pct,
                         ROUND(AVG(g.match_score), 4) AS average_match_confidence,
                         MAX(g.gold_published_at) AS portfolio_as_of
                       FROM {CATALOG}.{SCHEMA}.gold_customer_master g
                       LEFT JOIN exception_accounts e ON e.erp_customer_id = g.erp_customer_id"""
                ),
                "service_mix": query_databricks(
                    f"SELECT COALESCE(NULLIF(golden_service_type, ''), 'UNSPECIFIED') AS service_segment, COALESCE(NULLIF(upper(golden_status), ''), 'UNSPECIFIED') AS account_status, COUNT(*) AS utility_accounts, SUM(CASE WHEN NULLIF(TRIM(golden_meter_id_norm), '') IS NOT NULL THEN 1 ELSE 0 END) AS metered_accounts, SUM(CASE WHEN resolution_status = 'AUTO_MATCHED_HIGH_CONFIDENCE' THEN 1 ELSE 0 END) AS auto_linked_accounts, SUM(CASE WHEN resolution_status = 'PENDING_STEWARD_REVIEW' THEN 1 ELSE 0 END) AS accounts_pending_review FROM {CATALOG}.{SCHEMA}.gold_customer_master GROUP BY COALESCE(NULLIF(golden_service_type, ''), 'UNSPECIFIED'), COALESCE(NULLIF(upper(golden_status), ''), 'UNSPECIFIED') ORDER BY service_segment, account_status"
                ),
                "profile_quality": query_databricks(
                    f"WITH profile AS (SELECT COUNT(*) AS total_accounts, SUM(CASE WHEN NULLIF(TRIM(golden_customer_name), '') IS NOT NULL THEN 1 ELSE 0 END) AS customer_name, SUM(CASE WHEN NULLIF(TRIM(golden_meter_id_norm), '') IS NOT NULL THEN 1 ELSE 0 END) AS meter_id, SUM(CASE WHEN NULLIF(TRIM(golden_address), '') IS NOT NULL THEN 1 ELSE 0 END) AS service_address, SUM(CASE WHEN NULLIF(TRIM(golden_service_type), '') IS NOT NULL THEN 1 ELSE 0 END) AS service_type, SUM(CASE WHEN NULLIF(TRIM(golden_status), '') IS NOT NULL THEN 1 ELSE 0 END) AS account_status FROM {CATALOG}.{SCHEMA}.gold_customer_master) SELECT 'Customer name' AS profile_attribute, customer_name AS complete_accounts, total_accounts, ROUND(100.0 * customer_name / NULLIF(total_accounts,0),1) AS completeness_pct FROM profile UNION ALL SELECT 'Meter ID', meter_id, total_accounts, ROUND(100.0 * meter_id / NULLIF(total_accounts,0),1) FROM profile UNION ALL SELECT 'Service address', service_address, total_accounts, ROUND(100.0 * service_address / NULLIF(total_accounts,0),1) FROM profile UNION ALL SELECT 'Service type', service_type, total_accounts, ROUND(100.0 * service_type / NULLIF(total_accounts,0),1) FROM profile UNION ALL SELECT 'Account status', account_status, total_accounts, ROUND(100.0 * account_status / NULLIF(total_accounts,0),1) FROM profile"
                ),
                "identity_distribution": query_databricks(
                    f"SELECT CASE WHEN resolution_status IN ('AUTO_MATCHED_HIGH_CONFIDENCE','STEWARD_APPROVED_MATCH') THEN 'VERIFIED' WHEN resolution_status = 'PENDING_STEWARD_REVIEW' THEN 'UNDER_REVIEW' ELSE 'UNVERIFIED' END AS identity_state, COUNT(*) AS utility_accounts FROM {CATALOG}.{SCHEMA}.gold_customer_master GROUP BY CASE WHEN resolution_status IN ('AUTO_MATCHED_HIGH_CONFIDENCE','STEWARD_APPROVED_MATCH') THEN 'VERIFIED' WHEN resolution_status = 'PENDING_STEWARD_REVIEW' THEN 'UNDER_REVIEW' ELSE 'UNVERIFIED' END ORDER BY identity_state"
                ),
                "exception_exposure": query_databricks(
                    f"SELECT r.source_system, r.priority_tier, COUNT(*) AS affected_source_records, COUNT(DISTINCT g.golden_customer_id) AS linked_utility_accounts, ROUND(AVG(r.risk_score), 1) AS average_risk_score, MAX(r.risk_score) AS highest_risk_score FROM {CATALOG}.{SCHEMA}.gold_exception_risk_scores r LEFT JOIN {CATALOG}.{SCHEMA}.gold_customer_master g ON regexp_extract(r.entity_key, '(ERP[0-9]+)', 1) = g.erp_customer_id GROUP BY r.source_system, r.priority_tier ORDER BY CASE r.priority_tier WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2 WHEN 'MEDIUM' THEN 3 ELSE 4 END, r.source_system"
                ),
            }
            try:
                data["review_audit"] = query_databricks(
                    f"SELECT * FROM {CATALOG}.{SCHEMA}.silver_review_audit ORDER BY reviewed_at DESC LIMIT 100"
                )
            except Exception:
                # Audit history is useful when available; it must not take the
                # live pipeline overview offline when a viewer only has insert
                # permission on the append-only steward log.
                data["review_audit"] = pd.DataFrame()
            return data, "LIVE", None
        except Exception as exc:
            return build_demo_data(), "DEMO", str(exc)
    return build_demo_data(), "DEMO", None


# ---------------------------------------------------------------------------
# UI Layout
# ---------------------------------------------------------------------------
if "session_audit" not in st.session_state:
    st.session_state["session_audit"] = []

with st.spinner("Loading Utility360 operational snapshot…"):
    data, mode, load_error = load_data()

st.sidebar.markdown("<div style='font-size:1.45rem;font-weight:800'>⚡ Utility360</div><div style='font-size:.88rem;color:#d5ef75'>Customer Intelligence Portal</div>", unsafe_allow_html=True)
st.markdown("<div class='u360-hero'><div class='u360-kicker'>CUSTOMER INTELLIGENCE · SYNTHETIC UTILITY DATA</div><div class='u360-hero-title'>A trusted view of every account</div><div class='u360-hero-copy'>Explore customer identity, service context, profile health and the evidence behind each open issue.</div></div>", unsafe_allow_html=True)
st.caption(
    f"Utility account portfolio · service segment · master-data trust · source exception operations  |  Catalog: `{CATALOG}.{SCHEMA}`  |  **{'Live Databricks SQL Warehouse' if mode == 'LIVE' else 'Synthetic Demo Mode'}**"
)
if load_error:
    st.error(f"Live Databricks data could not be loaded. Showing clearly labeled demo data instead. Details: {load_error}")
if mode == "LIVE":
    st.caption(f"Live query snapshot loaded at {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')} · workspace catalog and schema shown above")

tab_overview, tab_directory, tab_exceptions, tab_ai, tab_lineage, tab_audit = st.tabs(
    [
        "🏠 Customer Home",
        "🔍 Customer Directory",
        "🚦 Customer Issues",
        "🧠 Risk & Incidents",
        "👤 Customer 360",
        "⚙️ Data Operations",
    ]
)

with tab_overview:
    k = data["kpis"].iloc[0]
    business = data["business_kpis"].iloc[0]
    account_count = int(business["utility_accounts"])
    active_count = int(business["active_accounts"])
    metered_count = int(business["accounts_with_meter"])
    meter_coverage = metered_count / account_count * 100 if account_count else 0
    auto_linked_count = int(business["auto_linked_accounts"])
    link_coverage = auto_linked_count / account_count * 100 if account_count else 0
    st.subheader("Customer account portfolio")
    st.caption("Business-facing counts from the synthetic ERP and Operations feeds. No revenue, outage or SLA impact is inferred.")
    business_cards = st.columns(4)
    business_cards[0].metric("Total customers", f"{account_count:,}", help="Unique mastered utility account identities in Gold.")
    business_cards[1].metric("Active customers", f"{active_count:,}", "Based on available ERP status")
    business_cards[2].metric("Customers needing attention", f"{int(business['customers_needing_attention']):,}", "Unique Gold profiles with linked risk issues, review, protected updates or incomplete required fields")
    business_cards[3].metric("Trusted profiles", f"{int(business['trusted_customer_profiles']):,}", "Verified identity with all five required profile fields")
    st.caption(f"Portfolio published: {business['portfolio_as_of']} · Source: Gold customer master · Synthetic sample only; no outage, billing or SLA impact is inferred.")

    dist_col, quality_col = st.columns([.85, 1.15])
    with dist_col:
        st.subheader("Customer identity distribution")
        identity = data["identity_distribution"]
        if identity.empty:
            st.info("No customer identity states are available yet.")
        else:
            identity = identity.rename(columns={"identity_state": "Identity state", "utility_accounts": "Customers"})
            st.bar_chart(identity, x="Identity state", y="Customers", color="Identity state")
            st.caption("Verified includes automatic high-confidence and steward-approved links. Under review and unverified remain separate.")
    with quality_col:
        st.subheader("Customer profile completeness")
        profile_quality = data["profile_quality"].rename(columns={"profile_attribute": "Profile attribute", "completeness_pct": "Complete profiles (%)"})
        if profile_quality.empty:
            st.info("No profile completeness measures are available yet.")
        else:
            st.bar_chart(profile_quality, x="Profile attribute", y="Complete profiles (%)", color="Profile attribute")
            st.caption("Equal-weight presence check across name, meter ID, address, service type and status; completeness is not an accuracy guarantee.")

    summary_metrics = st.columns(3)
    summary_metrics[0].metric("Meter ID coverage", f"{meter_coverage:.1f}%", f"{metered_count:,} of {account_count:,} accounts")
    summary_metrics[1].metric("Linked to both systems", f"{int(business['multi_source_accounts']):,}", "Gold accounts with an Operations event")
    summary_metrics[2].metric("Recently updated", f"{int(business['recently_updated_accounts']):,}", "Source update in the last 30 days")

    segment_col, exposure_col = st.columns([1, 1.2])
    with segment_col:
        st.subheader("Service portfolio by customer segment")
        service_mix = data["service_mix"]
        if service_mix.empty:
            st.info("No service-segment profile is available yet.")
        else:
            service_plot = service_mix.rename(columns={"service_segment": "Service segment", "utility_accounts": "Utility accounts", "account_status": "Account status"})
            st.bar_chart(service_plot, x="Service segment", y="Utility accounts", color="Account status")
            st.caption("Account counts by synthetic service type and lifecycle status.")
    with exposure_col:
        st.subheader("Accounts touched by data exceptions")
        exposure = data["exception_exposure"]
        if exposure.empty:
            st.success("No exception exposure is waiting for review.")
        else:
            st.dataframe(exposure.rename(columns={"source_system": "Source", "priority_tier": "Priority", "affected_source_records": "Source records", "linked_utility_accounts": "Linked accounts", "average_risk_score": "Avg risk / 100", "highest_risk_score": "Peak risk / 100"}), use_container_width=True, hide_index=True)
            st.caption("Counts are records linked by source key; one account can appear in more than one issue.")

    st.divider()
    st.subheader("Data reliability supporting the service view")
    total_source_rows = int(k["bronze_erp_rows"]) + int(k["bronze_ops_rows"])
    recon = data["recon"]
    recon_pass = int(recon["passed"].fillna(False).astype(bool).sum()) if not recon.empty else 0
    recon_total = len(recon)
    kpi_rows = [
        ("Bronze source rows", f"{total_source_rows:,}", f"ERP {int(k['bronze_erp_rows']):,} · Ops {int(k['bronze_ops_rows']):,}", "#087e8b"),
        ("Master account records", f"{account_count:,}", "Gold utility accounts", "#2563eb"),
        ("High confidence links", f"{auto_linked_count:,}", "Exact meter + weighted name/address", "#0f9f78"),
        ("Reconciliation passed", f"{recon_pass}/{recon_total}", "Source conservation and key checks", "#0f9f78" if recon_total and recon_pass == recon_total else "#d97706"),
        ("Quarantined records", f"{int(k['quarantined_records']):,}", "Retained in Silver for review", "#d97706"),
        ("Duplicate deliveries", f"{int(k['duplicate_deliveries']):,}", "Evidence retained; no silent drops", "#7c3aed"),
        ("Match conflicts", f"{int(k.get('match_conflicts', 0)):,}", "Held for steward decision", "#d97706"),
        ("Anomalous batches", f"{int(k['anomalous_batches']):,}", f"Of {len(data['anomalies']):,} scored batches", "#dc4b3e" if int(k['anomalous_batches']) else "#0f9f78"),
    ]
    for start in (0, 4):
        cols = st.columns(4)
        for col, (label, value, help_text, color) in zip(cols, kpi_rows[start:start + 4]):
            col.metric(label, value, help=help_text)
            col.markdown(f"<div style='height:3px;background:{color};border-radius:4px;margin-top:-8px'></div>", unsafe_allow_html=True)

    st.subheader("Source batch anomaly signal · 0–100")
    st.caption("Combines the statistical z-score and IsolationForest score. Red marks flagged batches; green marks the baseline.")
    chart_df = data["anomalies"].copy()
    if not chart_df.empty:
        import altair as alt
        anomaly_chart = (
            alt.Chart(chart_df)
            .mark_bar(cornerRadiusTopLeft=5, cornerRadiusTopRight=5)
            .encode(
                x=alt.X("batch_id:N", title="Source batch", sort=None),
                y=alt.Y("combined_anomaly_score:Q", title="Combined anomaly score", scale=alt.Scale(domain=[0, 100])),
                color=alt.condition("datum.is_anomalous", alt.value("#dc4b3e"), alt.value("#12a18b")),
                tooltip=["batch_id:N", "combined_anomaly_score:Q", "statistical_z_score:Q", "isolation_forest_score:Q", "anomaly_reason:N"],
            )
            .properties(height=260)
        )
        st.altair_chart(anomaly_chart, use_container_width=True)
        with st.expander("Inspect batch features and anomaly reasons"):
            st.dataframe(chart_df, use_container_width=True, hide_index=True)
    else:
        st.info("No batch scores are available yet. Run the anomaly scoring notebook after ingestion.")

    left, right = st.columns(2)
    with left:
        st.subheader("Match resolution mix")
        if not data["match_status"].empty:
            match_mix = data["match_status"].rename(columns={"resolution_status": "Resolution status", "customer_count": "Records"})
            st.bar_chart(match_mix, x="Resolution status", y="Records", color=["#2563eb"])
        else:
            st.info("No Gold lineage records are available yet.")
    with right:
        st.subheader("Exception priority mix")
        if not data["priority_mix"].empty:
            tier_order = ["CRITICAL", "HIGH", "MEDIUM", "LOW"]
            tier_mix = data["priority_mix"].rename(columns={"priority_tier": "Priority tier", "exception_count": "Exceptions"})
            tier_mix["Priority tier"] = pd.Categorical(tier_mix["Priority tier"], categories=tier_order, ordered=True)
            tier_mix = tier_mix.sort_values("Priority tier")
            st.bar_chart(tier_mix, x="Priority tier", y="Exceptions", color=["#d97706"])
        else:
            st.success("No exceptions are waiting for steward review.")

    st.subheader("Bronze → Silver → Gold conservation checks")
    if recon.empty:
        st.info("Reconciliation has not produced a result yet.")
    else:
        for _, check in recon.iterrows():
            passed = bool(check["passed"])
            label = f"{check['check_name']} · {int(check['actual_count']):,} / {int(check['expected_count']):,}"
            if passed:
                st.success(label, icon="✅")
            else:
                st.error(label, icon="⚠️")
        with st.expander("Show rule definitions"):
            st.dataframe(recon, use_container_width=True, hide_index=True)

with tab_directory:
    st.subheader("Customer Directory")
    st.caption("Search the unified customer book by name, ERP customer ID or meter ID. Live results are capped at 100 rows per search.")
    directory_search = st.text_input("Find a customer", placeholder="Name, ERP ID (ERP100123) or meter ID", key="directory_search")
    filter_col1, filter_col2 = st.columns(2)
    service_filter = filter_col1.selectbox("Service type", ["All service types", "RESIDENTIAL", "COMMERCIAL", "UNSPECIFIED"], key="directory_service_filter")
    status_filter = filter_col2.selectbox("Source account status", ["All statuses", "ACTIVE", "INACTIVE", "UNSPECIFIED"], key="directory_status_filter")
    if mode == "LIVE":
        q = directory_search.strip().replace("'", "''")
        search_clause = "TRUE" if not q else f"(lower(golden_customer_name) LIKE lower('%{q}%') OR upper(erp_customer_id) LIKE upper('%{q}%') OR upper(golden_meter_id) LIKE upper('%{q}%'))"
        service_clause = "TRUE" if service_filter == "All service types" else f"golden_service_type = '{service_filter}'"
        status_clause = "TRUE" if status_filter == "All statuses" else f"upper(golden_status) = '{status_filter}'"
        directory_df = query_databricks(
            f"SELECT golden_customer_id, erp_customer_id, golden_customer_name, golden_meter_id, golden_service_type, golden_status, resolution_status, match_score, latest_ops_event_type, latest_ops_event_at, erp_batch_id, ops_batch_id, latest_source_version_rejected, pending_review_count, ROUND((CASE WHEN NULLIF(TRIM(golden_customer_name),'') IS NOT NULL THEN 1 ELSE 0 END + CASE WHEN NULLIF(TRIM(golden_meter_id_norm),'') IS NOT NULL THEN 1 ELSE 0 END + CASE WHEN NULLIF(TRIM(golden_address),'') IS NOT NULL THEN 1 ELSE 0 END + CASE WHEN NULLIF(TRIM(golden_service_type),'') IS NOT NULL THEN 1 ELSE 0 END + CASE WHEN NULLIF(TRIM(golden_status),'') IS NOT NULL THEN 1 ELSE 0 END) * 20, 0) AS profile_completeness_pct FROM {CATALOG}.{SCHEMA}.gold_customer_master WHERE {search_clause} AND {service_clause} AND {status_clause} ORDER BY CASE WHEN resolution_status = 'PENDING_STEWARD_REVIEW' THEN 0 ELSE 1 END, golden_customer_name LIMIT 100"
        )
    else:
        directory_df = data["lineage"].copy()
        if directory_search.strip():
            token = directory_search.strip().lower()
            mask = directory_df[["erp_customer_id", "golden_customer_name", "golden_meter_id"]].fillna("").astype(str).apply(lambda col: col.str.lower().str.contains(token, regex=False)).any(axis=1)
            directory_df = directory_df[mask]
        if service_filter != "All service types" and "golden_service_type" in directory_df:
            directory_df = directory_df[directory_df["golden_service_type"] == service_filter]
        if status_filter != "All statuses" and "golden_status" in directory_df:
            directory_df = directory_df[directory_df["golden_status"].astype(str).str.upper() == status_filter]
        directory_df = directory_df.copy()
        directory_df["profile_completeness_pct"] = 100
    if directory_df.empty:
        st.info("No customers match these search and filter choices. Clear a filter or try a customer ID or meter ID.")
    else:
        display_cols = [c for c in ["golden_customer_name", "erp_customer_id", "golden_meter_id", "golden_service_type", "golden_status", "resolution_status", "profile_completeness_pct", "match_score", "latest_ops_event_type"] if c in directory_df]
        st.dataframe(directory_df[display_cols].rename(columns={"golden_customer_name": "Customer", "erp_customer_id": "ERP Customer ID", "golden_meter_id": "Meter ID", "golden_service_type": "Service Type", "golden_status": "Status", "resolution_status": "Identity State", "profile_completeness_pct": "Profile Complete (%)", "match_score": "Match Confidence", "latest_ops_event_type": "Latest Operations Event"}), use_container_width=True, hide_index=True)
        st.caption(f"Showing {len(directory_df):,} result(s) · account identity comes from Gold · use the ERP Customer ID in Customer 360 for the full source comparison and lineage.")

with tab_exceptions:
    st.subheader("Service data exception work queue")
    st.caption("Review source records that could affect account identity or meter alignment. A flagged row is not proof of customer harm.")
    exc_df = data["exceptions"]
    if exc_df.empty:
        st.success("The exception queue is empty.")
    else:
        st.dataframe(exc_df.drop(columns=[c for c in ["evidence_payload"] if c in exc_df.columns]), use_container_width=True, hide_index=True)
        st.divider()
        st.subheader("Inspect source evidence and submit a controlled action")
        st.info("An approval/rejection selection records steward intent only. This prototype does not edit source records or publish a changed Gold profile.")
        selected_id = st.selectbox("Select customer/source issue", exc_df["exception_id"].tolist())
        sel_row = exc_df[exc_df["exception_id"] == selected_id].iloc[0]
        col_l, col_r = st.columns([1.2, 1])
        with col_l:
            priority_color = {"CRITICAL": "🔴", "HIGH": "🟠", "MEDIUM": "🟡", "LOW": "🟢"}.get(str(sel_row["priority_tier"]).upper(), "⚪")
            st.markdown(f"**{priority_color} {sel_row['priority_tier']} · {sel_row['risk_score']}/100**  ")
            st.markdown(f"**Type:** `{sel_row['exception_type']}` · **Source:** `{sel_row['source_system']}` · **Batch:** `{sel_row['batch_id']}`")
            st.markdown(f"**Entity key:** `{sel_row['entity_key']}`  ")
            st.markdown(f"**Risk factors:** `{sel_row['risk_factors']}`")
            evidence_shown = False
            if mode == "LIVE":
                safe_batch = str(sel_row["batch_id"]).replace("'", "''")
                safe_key = str(sel_row["entity_key"]).replace("'", "''")
                if str(sel_row["exception_type"]).startswith("DUPLICATE"):
                    evidence_table = "silver_duplicate_records"
                elif str(sel_row["batch_id"]) == "LATEST":
                    evidence_table = None
                    customer_key = safe_key.split("|", 1)[0]
                    try:
                        evidence = query_databricks(
                            f"SELECT erp_customer_id, golden_customer_id, resolution_status, match_score, meter_score, name_score, address_score, ops_source_account_name, erp_source_file, erp_bronze_hash, ops_source_file, ops_bronze_hash FROM {CATALOG}.{SCHEMA}.gold_record_lineage WHERE erp_customer_id = '{customer_key}' LIMIT 1"
                        )
                        if not evidence.empty:
                            st.caption("Linked Gold matching evidence and Bronze lineage:")
                            st.dataframe(evidence, use_container_width=True, hide_index=True)
                            evidence_shown = True
                    except Exception as exc:
                        st.warning(f"Could not load linked Gold match evidence: {exc}")
                else:
                    evidence_table = "silver_quarantine"
                if evidence_table:
                    try:
                        evidence = query_databricks(
                            f"SELECT * FROM {CATALOG}.{SCHEMA}.{evidence_table} WHERE batch_id = '{safe_batch}' AND source_record_key = '{safe_key}' LIMIT 5"
                        )
                        if not evidence.empty:
                            st.caption("Supporting Silver evidence (raw Bronze records remain preserved):")
                            st.dataframe(evidence, use_container_width=True, hide_index=True)
                            evidence_shown = True
                    except Exception as exc:
                        st.warning(f"Could not load the linked Silver evidence row: {exc}")
            if not evidence_shown and "evidence_payload" in sel_row and pd.notna(sel_row["evidence_payload"]):
                payload = sel_row["evidence_payload"]
                try:
                    payload = json.dumps(json.loads(payload), indent=2)
                except (TypeError, json.JSONDecodeError):
                    payload = str(payload)
                st.code(payload, language="json")
            if not evidence_shown and mode == "LIVE":
                st.info("The selected risk record exposes reason codes only; use the entity key and batch above to inspect the source tables.")

        with col_r:
            dry_run = st.toggle("Safe Dry-Run Mode", value=True)
            action = st.selectbox("Proposed Action", ["DEFER_REVIEW", "FLAG_REPROCESS_DRYRUN", "APPROVE_MATCH", "REJECT_MATCH"])
            reviewer = st.text_input("Reviewer Name / Email", value="data.steward@utility360.demo")
            notes = st.text_area("Justification Notes", value="Reviewed evidence packet; raw data preserved.")
            if st.button("Submit Controlled Action", type="primary"):
                audit_entry = {
                    "audit_id": str(uuid.uuid4())[:8], "target_type": str(sel_row["exception_type"]),
                    "target_key": str(sel_row["entity_key"]), "previous_status": "PENDING",
                    "proposed_action": action, "execution_mode": "DRY_RUN" if dry_run else "APPROVED_METADATA_ONLY",
                    "reviewer": reviewer, "reviewer_notes": notes,
                    "reviewed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                }
                if mode == "LIVE" and not dry_run:
                    try:
                        append_review_audit_live(audit_entry)
                        st.success(f"Recorded audit entry `{audit_entry['audit_id']}` in `{CATALOG}.{SCHEMA}.silver_review_audit`.")
                    except Exception as exc:
                        st.error(f"Could not write to Databricks audit table: {exc}")
                        st.stop()
                st.session_state["session_audit"].insert(0, audit_entry)
                st.success(f"Action **{action}** logged in **{audit_entry['execution_mode']}** mode. Bronze and raw records were not changed.")

with tab_ai:
    st.subheader("Customer risk and incident intelligence")
    st.caption("Risk flags prioritize investigation. They are data-pattern signals, not predictions of service disruption or customer harm.")
    risk_cols = st.columns(3)
    risk_cols[0].metric("Customers pending identity review", f"{int(business['accounts_pending_review']):,}")
    risk_cols[1].metric("Protected customer updates", f"{int(business['protected_accounts']):,}")
    risk_cols[2].metric("Flagged source batches", f"{int(k['anomalous_batches']):,}", help="Statistical z-score and IsolationForest signals from batch-level source features.")
    anomaly_features = data["anomalies"].copy()
    if not anomaly_features.empty:
        st.markdown("#### Why a feed was flagged")
        st.dataframe(anomaly_features[[c for c in ["batch_id", "combined_anomaly_score", "statistical_z_score", "isolation_forest_score", "invalid_record_count", "duplicate_record_count", "late_arrival_count", "anomaly_reason"] if c in anomaly_features.columns]].rename(columns={"batch_id": "Batch", "combined_anomaly_score": "Risk / 100", "statistical_z_score": "Z-score", "isolation_forest_score": "IsolationForest", "invalid_record_count": "Invalid rows", "duplicate_record_count": "Duplicates", "late_arrival_count": "Late events", "anomaly_reason": "Evidence"}), use_container_width=True, hide_index=True)
    st.subheader("Evidence-grounded incident briefs")
    st.caption("AI summaries use stored batch and record evidence. Verify the cited records before taking action.")
    if data["ai_briefs"].empty:
        st.info("No incident briefs are available yet. Run the AI incident assistant after anomaly scoring.")
    for _, brief in data["ai_briefs"].iterrows():
        with st.container(border=True):
            st.markdown(
                f"### Batch `{brief['batch_id']}` — Severity: `{brief['severity']}` | "
                f"Root Cause: `{brief['root_cause_category']}`"
            )
            st.write(brief["incident_summary"])
            st.markdown(f"**Affected Datasets:** `{brief['affected_datasets']}`")
            st.info(f"**Recommended Safe Next Action (Approval Required: {brief['requires_approval']}):** {brief['recommended_next_action']}")
            st.caption(f"Model: `{brief['model_name']}`  |  Mode: `{brief['generation_mode']}`")
            if "evidence_json" in brief and pd.notna(brief["evidence_json"]):
                with st.expander("Evidence used to ground this brief"):
                    st.code(str(brief["evidence_json"]), language="json")

with tab_lineage:
    st.subheader("Customer 360")
    st.caption("One customer journey: unified profile, source identity comparison, service context, change history and open issues.")
    lin_df = data["lineage"]
    if lin_df.empty:
        st.info("No Gold lineage records are available yet.")
    else:
        sample_ids = lin_df["erp_customer_id"].dropna().astype(str).tolist()
        search_id = st.text_input("Find customer by name, customer ID or meter ID", placeholder="For example: ABC Utility Services, ERP001 or MTR1001", key="customer360_search")
        if search_id.strip() and mode == "LIVE":
            safe_id = search_id.strip().replace("'", "''")
            try:
                choices = query_databricks(
                    f"SELECT erp_customer_id, golden_customer_name, golden_meter_id FROM {CATALOG}.{SCHEMA}.gold_customer_master WHERE lower(erp_customer_id) LIKE lower('%{safe_id}%') OR lower(golden_customer_name) LIKE lower('%{safe_id}%') OR upper(golden_meter_id) LIKE upper('%{safe_id}%') ORDER BY golden_customer_name LIMIT 50"
                )
            except Exception:
                choices = pd.DataFrame()
            if choices.empty:
                st.warning("No customer matched that name, ERP ID or meter ID. Check the text or find the customer in Customer Directory.")
                row = None
            else:
                choice_ids = choices["erp_customer_id"].astype(str).tolist()
                chosen_id = st.selectbox("Select the matching customer profile", choice_ids, format_func=lambda cid: f"{choices.loc[choices['erp_customer_id'].astype(str) == cid, 'golden_customer_name'].iloc[0]} · {cid}", key="customer360_match")
                try:
                    detail = query_databricks(f"SELECT * FROM {CATALOG}.{SCHEMA}.gold_record_lineage WHERE erp_customer_id = '{chosen_id}' LIMIT 1")
                except Exception:
                    detail = query_databricks(f"SELECT * FROM {CATALOG}.{SCHEMA}.vw_record_lineage WHERE erp_customer_id = '{chosen_id}' LIMIT 1")
                row = None if detail.empty else detail.iloc[0]
        else:
            demo_matches = lin_df.copy()
            if search_id.strip():
                token = search_id.strip().lower()
                demo_mask = demo_matches[["erp_customer_id", "golden_customer_name", "golden_meter_id"]].fillna("").astype(str).apply(lambda col: col.str.lower().str.contains(token, regex=False)).any(axis=1)
                demo_matches = demo_matches[demo_mask]
            if demo_matches.empty:
                st.info("No customer in this offline sample matched. Connect to the warehouse to search the full customer book.")
                row = None
            else:
                demo_ids = demo_matches["erp_customer_id"].dropna().astype(str).tolist()
                cust_id = st.selectbox("Choose a matching customer profile", demo_ids, format_func=lambda cid: f"{demo_matches.loc[demo_matches['erp_customer_id'].astype(str) == cid, 'golden_customer_name'].iloc[0]} · {cid}")
                row = demo_matches[demo_matches["erp_customer_id"].astype(str) == cust_id].iloc[0]
        if row is not None:
            st.markdown(f"### {row.get('golden_customer_name', 'Customer profile')}")
            profile_fields = [row.get("golden_customer_name"), row.get("golden_meter_id"), row.get("golden_address"), row.get("golden_service_type"), row.get("golden_status")]
            profile_pct = 100 * sum(pd.notna(v) and str(v).strip() != "" for v in profile_fields) / len(profile_fields)
            state = str(row.get("resolution_status", "UNVERIFIED"))
            verified = state in ("AUTO_MATCHED_HIGH_CONFIDENCE", "STEWARD_APPROVED_MATCH")
            st.success(f"{state.replace('_', ' ').title()} · profile completeness {profile_pct:.0f}%") if verified else st.warning(f"{state.replace('_', ' ').title()} · steward review may be needed · profile completeness {profile_pct:.0f}%")
            l1, l2, l3, l4 = st.columns(4)
            l1.metric("Master customer ID", row.get("golden_customer_id", "Not supplied"))
            l2.metric("Account status", row.get("golden_status", "Not supplied"))
            l3.metric("Service type", row.get("golden_service_type", "Not supplied"))
            l4.metric("Meter ID", row.get("golden_meter_id", "Not supplied"))
            erp_col, ops_col = st.columns(2)
            with erp_col:
                st.markdown("#### ERP master profile")
                st.write({"Customer ID": row.get("erp_customer_id"), "Name": row.get("golden_customer_name"), "Status": row.get("golden_status"), "Service type": row.get("golden_service_type"), "Address": row.get("golden_address"), "Meter ID": row.get("golden_meter_id"), "Source record": row.get("erp_source_record_id")})
            with ops_col:
                st.markdown("#### Operations identity and service evidence")
                st.write({"Account name": row.get("ops_source_account_name", "No linked Operations account"), "Meter association": row.get("golden_meter_id", "Not supplied"), "Latest event": row.get("latest_ops_event_type", "Not supplied"), "Event time": str(row.get("latest_ops_event_at", "Not supplied")), "Operations event ID": row.get("ops_event_id", "Not linked")})

            st.markdown("#### Identity verification evidence")
            l1, l2, l3, l4, l5 = st.columns(5)
            l1.metric("Overall match", f"{float(row['match_score']):.3f}" if pd.notna(row.get("match_score")) else "Not scored")
            for metric, field in [(l2, "meter_score"), (l3, "name_score"), (l4, "address_score")]:
                value = row.get(field)
                metric.metric(field.replace("_score", "").title(), f"{float(value):.2f}" if pd.notna(value) else "Not supplied")
            l5.metric("Pending identity reviews", int(row.get("pending_review_count", 0) or 0))
            st.caption(f"Survivorship: `{row.get('survivorship_rule', 'ERP authoritative for account; Operations provides event telemetry')}` · {('A rejected newer source version is protected.' if bool(row.get('latest_source_version_rejected', False)) else 'No rejected newer version is flagged for this profile.')}")

            with st.expander("Customer change timeline", expanded=True):
                if mode == "LIVE":
                    hist = query_databricks(f"SELECT source_record_id, batch_id, record_version_int, customer_name, meter_id, address, status, service_type, source_updated_ts, dq_status FROM {CATALOG}.{SCHEMA}.silver_erp_customer_history WHERE customer_id = '{str(row.get('erp_customer_id')).replace(chr(39), chr(39)*2)}' ORDER BY source_updated_ts DESC LIMIT 20")
                    if hist.empty:
                        st.info("No ERP history versions were found for this account.")
                    else:
                        st.dataframe(hist.rename(columns={"source_updated_ts": "Source changed at", "batch_id": "Batch", "record_version_int": "Version", "dq_status": "Quality status"}), use_container_width=True, hide_index=True)
                    if pd.notna(row.get("golden_meter_id_norm")):
                        ops_history = query_databricks(f"SELECT event_id, batch_id, account_name, meter_number, location, event_type, event_timestamp, service_type FROM {CATALOG}.{SCHEMA}.silver_ops_events WHERE meter_number_norm = '{str(row.get('golden_meter_id_norm')).replace(chr(39), chr(39)*2)}' ORDER BY event_timestamp_ts DESC LIMIT 20")
                        st.markdown("**Operations events associated with this meter**")
                        st.dataframe(ops_history, use_container_width=True, hide_index=True) if not ops_history.empty else st.info("No Operations event is associated with this meter.")
                else:
                    st.info("The offline demo contains profile examples, not a complete event history. Connect the app to the warehouse to explore source versions.")
            with st.expander("Source-to-Gold provenance"):
                st.json({"ERP batch": row.get("erp_batch_id"), "ERP source record": row.get("erp_source_record_id"), "ERP source file": row.get("erp_source_file"), "ERP Bronze SHA-256": row.get("erp_bronze_hash"), "Operations batch": row.get("ops_batch_id"), "Operations event": row.get("ops_event_id"), "Operations source file": row.get("ops_source_file"), "Operations Bronze SHA-256": row.get("ops_bronze_hash")})

with tab_audit:
    st.subheader("Data Operations & System Health")
    op1, op2, op3, op4 = st.columns(4)
    op1.metric("Source rows", f"{int(k['bronze_erp_rows']) + int(k['bronze_ops_rows']):,}", f"ERP {int(k['bronze_erp_rows']):,} · Operations {int(k['bronze_ops_rows']):,}")
    op2.metric("Gold customers", f"{int(business['utility_accounts']):,}")
    op3.metric("Reconciliation checks", f"{int(data['recon']['passed'].fillna(False).astype(bool).sum())}/{len(data['recon'])}")
    op4.metric("Open source exceptions", f"{len(data['exceptions']):,}", "Priority queue rows loaded")
    if not data["recon"].empty:
        st.markdown("#### Bronze-to-Gold reconciliation")
        st.dataframe(data["recon"], use_container_width=True, hide_index=True)
    st.divider()
    st.subheader("Steward Approval & Dry-Run Audit Log")
    if mode == "LIVE" and not data["review_audit"].empty:
        st.caption("Most recent persisted Databricks audit entries")
        st.dataframe(data["review_audit"], use_container_width=True, hide_index=True)
    if st.session_state["session_audit"]:
        st.caption("Actions from this app session")
        st.dataframe(pd.DataFrame(st.session_state["session_audit"]), use_container_width=True, hide_index=True)
    else:
        st.info("No actions recorded in this session yet. Use the Exception Queue tab to test a safe dry-run approval.")
