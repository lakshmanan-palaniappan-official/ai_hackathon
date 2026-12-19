# Utility360 — Lakehouse Architecture

```mermaid
flowchart LR
    subgraph Sources["Synthetic Utility Sources (/Volumes/.../raw_data)"]
        ERP["ERP Customer CSV<br/>(BATCH_001..010, v1→v2)"]
        OPS["Operations Event JSONL<br/>(BATCH_001..010, v1→v2)"]
        MAN["Batch Manifests (.json)"]
    end

    subgraph Bronze["Bronze Layer (Immutable Raw + Lineage)"]
        BERP["bronze_erp_customers<br/>(mergeSchema + SHA-256 hash)"]
        BOPS["bronze_ops_events<br/>(mergeSchema + SHA-256 hash)"]
        BAUD["bronze_ingestion_audit"]
    end

    subgraph Silver["Silver Layer (Validated, Deduped, Matched)"]
        SERP["silver_erp_customer_history<br/>silver_erp_customers"]
        SOPS["silver_ops_events<br/>silver_ops_accounts_current"]
        SQUAR["silver_quarantine<br/>silver_duplicate_records"]
        SMATCH["silver_entity_matches<br/>silver_match_conflicts"]
        SAUD["silver_review_audit<br/>(Append-only Approvals)"]
    end

    subgraph Gold["Gold + Intelligence Layer"]
        GMASTER["gold_customer_master<br/>gold_record_lineage"]
        GRECON["gold_reconciliation_summary"]
        GANOM["gold_batch_anomaly_scores<br/>(Z-Score + IsolationForest)"]
        GRISK["gold_exception_risk_scores"]
        GAI["gold_ai_incident_briefs<br/>(system.ai.claude-haiku-5-5)"]
    end

    subgraph Consumption["Consumption Layer"]
        BI["Databricks AI/BI Dashboard<br/>(sql/dashboard_queries.sql)"]
        APP["Streamlit Operations Console<br/>(app/app.py)"]
    end

    ERP --> BERP
    OPS --> BOPS
    MAN --> BAUD
    BERP --> SERP
    BERP --> SQUAR
    BOPS --> SOPS
    BOPS --> SQUAR
    SERP --> SMATCH
    SOPS --> SMATCH
    SMATCH --> GMASTER
    SERP --> GMASTER
    SOPS --> GMASTER
    GMASTER --> GRECON
    SQUAR --> GANOM
    SQUAR --> GRISK
    SMATCH --> GRISK
    GANOM --> GAI
    GMASTER --> BI
    GANOM --> BI
    GAI --> APP
    GRISK --> APP
    SAUD --> GMASTER
```

## Key Assumptions & Design Decisions

1. **Synthetic data only:** All customer names, meter IDs, addresses, and events are generated deterministically by `01_source_simulator.py`. Zero production or PII data is used.
2. **Batch immutability & idempotency:** Bronze ingestion skips already-landed batches when counts match the manifest and raises `COUNT_MISMATCH` if a source file mutates after landing.
3. **No silent data loss:** Every Bronze record is accounted for across clean Silver tables, `silver_quarantine`, and `silver_duplicate_records` (verified by reconciliation assertions).
4. **Schema evolution:** `service_type` is introduced in `BATCH_002` (schema v2.0) and absorbed cleanly using Delta `mergeSchema` in Bronze and optional-column handling in Silver.
5. **Responsible AI & safe actions:** `system.ai.claude-haiku-5-5` is used strictly for evidence-grounded incident explanation and root-cause triage (with deterministic fallback). No automated action deletes or modifies raw data; steward actions default to **Dry-Run Mode** and log to `silver_review_audit`.
