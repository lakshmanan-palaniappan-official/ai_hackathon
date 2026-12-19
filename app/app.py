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


# ---------------------------------------------------------------------------
# Databricks SQL helper (supports native Databricks Apps OAuth AND PAT env vars)
# ---------------------------------------------------------------------------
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
    with _get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [d[0] for d in cur.description]
            return pd.DataFrame(cur.fetchall(), columns=cols)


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
    with _get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(insert_sql)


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
            },
            {
                "golden_customer_id": "MDM-ERP003",
                "erp_customer_id": "ERP003",
                "golden_customer_name": "City Power",
                "ops_source_account_name": "CityPower Limited",
                "golden_meter_id": "MTR1003",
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
            },
        ]
    )

    return {
        "kpis": kpis,
        "anomalies": anomalies_df,
        "recon": recon_df,
        "exceptions": exceptions_df,
        "ai_briefs": ai_briefs_df,
        "lineage": lineage_df,
    }


def load_data() -> tuple[dict[str, pd.DataFrame], str]:
    if has_databricks_config():
        try:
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
                "lineage": query_databricks(f"SELECT * FROM {CATALOG}.{SCHEMA}.vw_record_lineage LIMIT 50"),
            }
            return data, "LIVE"
        except Exception as exc:
            st.warning(f"Live Databricks query failed ({exc}); falling back to offline demo data.")
    return build_demo_data(), "DEMO"


# ---------------------------------------------------------------------------
# UI Layout
# ---------------------------------------------------------------------------
if "session_audit" not in st.session_state:
    st.session_state["session_audit"] = []

data, mode = load_data()

st.title("⚡ Utility360 — Entity Resolution & Operational Console")
st.caption(
    f"Catalog: `{CATALOG}.{SCHEMA}`  |  Data Mode: **{'Live Databricks SQL Warehouse' if mode == 'LIVE' else 'Offline Schema-Faithful Demo Mode'}**"
)

tab_overview, tab_exceptions, tab_ai, tab_lineage, tab_audit = st.tabs(
    [
        "📊 Overview & Health",
        "🛡️ Exception Queue & Approval",
        "🤖 AI Incident Assistant",
        "🔗 End-to-End Lineage",
        "📝 Audit Log",
    ]
)

with tab_overview:
    k = data["kpis"].iloc[0]
    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Bronze ERP Rows", int(k["bronze_erp_rows"]))
    c2.metric("Bronze Ops Rows", int(k["bronze_ops_rows"]))
    c3.metric("Golden Customers", int(k["golden_customers"]))
    c4.metric("Quarantined", int(k["quarantined_records"]))
    c5.metric("Duplicates Handled", int(k["duplicate_deliveries"]))
    c6.metric("Anomalous Batches", int(k["anomalous_batches"]))

    st.subheader("Batch Anomaly Detection (Statistical Z-Score + IsolationForest)")
    chart_df = data["anomalies"].set_index("batch_id")[["combined_anomaly_score"]]
    st.bar_chart(chart_df)
    st.dataframe(data["anomalies"], use_container_width=True, hide_index=True)

    st.subheader("End-to-End Reconciliation Assertions (Bronze → Silver → Gold)")
    st.dataframe(data["recon"], use_container_width=True, hide_index=True)

with tab_exceptions:
    st.subheader("Prioritised Exception Queue")
    exc_df = data["exceptions"]
    st.dataframe(
        exc_df.drop(columns=[c for c in ["evidence_payload"] if c in exc_df.columns]),
        use_container_width=True,
        hide_index=True,
    )

    st.divider()
    st.subheader("Inspect Exception & Trigger Safe Controlled Action")
    selected_id = st.selectbox("Select Exception ID", exc_df["exception_id"].tolist())
    sel_row = exc_df[exc_df["exception_id"] == selected_id].iloc[0]

    col_l, col_r = st.columns([1.2, 1])
    with col_l:
        st.markdown(f"**Type:** `{sel_row['exception_type']}` | **Priority:** `{sel_row['priority_tier']}` ({sel_row['risk_score']}/100)")
        st.markdown(f"**Source:** `{sel_row['source_system']}` | **Batch:** `{sel_row['batch_id']}`")
        st.markdown(f"**Risk Factors:** {sel_row['risk_factors']}")
        if "evidence_payload" in sel_row and pd.notna(sel_row["evidence_payload"]):
            st.code(json.dumps(json.loads(sel_row["evidence_payload"]), indent=2), language="json")

    with col_r:
        dry_run = st.toggle("Safe Dry-Run Mode (recommended)", value=True)
        action = st.selectbox(
            "Proposed Action",
            ["DEFER_REVIEW", "FLAG_REPROCESS_DRYRUN", "APPROVE_MATCH", "REJECT_MATCH"],
        )
        reviewer = st.text_input("Reviewer Name / Email", value="data.steward@utility360.demo")
        notes = st.text_area("Justification Notes", value="Reviewed evidence packet; raw data preserved.")

        if st.button("Submit Controlled Action", type="primary"):
            audit_entry = {
                "audit_id": str(uuid.uuid4())[:8],
                "target_type": str(sel_row["exception_type"]),
                "target_key": str(sel_row["entity_key"]),
                "previous_status": "PENDING",
                "proposed_action": action,
                "execution_mode": "DRY_RUN" if dry_run else "APPROVED_METADATA_ONLY",
                "reviewer": reviewer,
                "reviewer_notes": notes,
                "reviewed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            }
            if mode == "LIVE" and not dry_run:
                try:
                    append_review_audit_live(audit_entry)
                    st.success(f"Recorded audit entry `{audit_entry['audit_id']}` in `{CATALOG}.{SCHEMA}.silver_review_audit`.")
                except Exception as exc:
                    st.error(f"Could not write to Databricks audit table: {exc}")
            st.session_state["session_audit"].insert(0, audit_entry)
            st.success(
                f"Action **{action}** logged in **{audit_entry['execution_mode']}** mode. "
                "Zero raw or Bronze rows were modified or deleted."
            )

with tab_ai:
    st.subheader("Evidence-Grounded AI Incident Briefs")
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

with tab_lineage:
    st.subheader("End-to-End Record Lineage Tracer (Source → Bronze → Silver → Match → Gold)")
    lin_df = data["lineage"]
    cust_id = st.selectbox("Select Customer ID", lin_df["erp_customer_id"].tolist())
    row = lin_df[lin_df["erp_customer_id"] == cust_id].iloc[0]

    l1, l2, l3, l4 = st.columns(4)
    l1.metric("Golden ID", row["golden_customer_id"])
    l2.metric("Match Score", f"{float(row['match_score']):.4f}")
    l3.metric("Meter Score", f"{float(row['meter_score']):.2f}")
    l4.metric("Name Score", f"{float(row['name_score']):.4f}")

    st.json(
        {
            "1_raw_erp_file": row["erp_source_file"],
            "2_bronze_erp_hash": row["erp_bronze_hash"],
            "3_erp_customer_name": row["golden_customer_name"],
            "4_raw_ops_file": row["ops_source_file"],
            "5_bronze_ops_hash": row["ops_bronze_hash"],
            "6_ops_account_name_variation": row.get("ops_source_account_name", ""),
            "7_gold_resolution_status": row["resolution_status"],
            "8_protected_from_bad_update": bool(row["latest_source_version_rejected"]),
        }
    )

with tab_audit:
    st.subheader("Steward Approval & Dry-Run Audit Log")
    if st.session_state["session_audit"]:
        st.dataframe(pd.DataFrame(st.session_state["session_audit"]), use_container_width=True, hide_index=True)
    else:
        st.info("No actions recorded in this session yet. Use the Exception Queue tab to test a safe dry-run approval.")
