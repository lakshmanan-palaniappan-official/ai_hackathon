# Utility360 — Data Dictionary

All tables reside in Unity Catalog **`lakshmanan_palaniappan.mdm`**.

| Layer | Table / View | Grain | Purpose |
| :--- | :--- | :--- | :--- |
| Bronze | `bronze_erp_customers` | Raw ERP CSV row | Immutable raw customer records with SHA-256 `record_hash` and lineage |
| Bronze | `bronze_ops_events` | Raw Ops JSONL row | Immutable raw meter events with SHA-256 `record_hash` and lineage |
| Bronze | `bronze_ingestion_audit` | Batch × source attempt | Expected vs observed counts, `SUCCESS`/`SKIPPED`/`COUNT_MISMATCH` |
| Silver | `silver_erp_customer_history` | Unique `source_record_id` | Validated, deduplicated historical ERP customer versions |
| Silver | `silver_erp_customers` | Unique `customer_id` | Current ERP customer snapshot with `is_eligible_for_matching` guard |
| Silver | `silver_ops_events` | Unique `event_id` | Validated, deduplicated Operations events with `is_late_arrival` flag |
| Silver | `silver_ops_accounts_current` | Unique `meter_number_norm` | Latest Operations state per meter |
| Silver | `silver_quarantine` | Rejected row | DQ failures and conflicting payloads with full JSON `source_payload` |
| Silver | `silver_duplicate_records` | Duplicate delivery | Exact repeated deliveries separated without silent loss |
| Silver | `silver_dq_metrics` | Source × metric | Pipeline quality KPIs |
| Silver | `silver_entity_matches` | Actionable ERP × Ops pair | Weighted match score (`meter` 0.5, `name` 0.3, `address` 0.2) & review status |
| Silver | `silver_match_conflicts` | Ambiguous/conflict pair | Meter conflicts and non-mutual ties needing steward review |
| Silver | `silver_review_audit` | Steward action | Append-only audit log for controlled dry-run & approved actions |
| Gold | `gold_customer_master` | Unique `golden_customer_id` | Trusted single customer view with survivorship & source lineage |
| Gold | `gold_record_lineage` | Unique `golden_customer_id` | Enriched traceability from raw source file & Bronze hash to Gold |
| Gold | `gold_reconciliation_summary` | Reconciliation check | Bronze → Silver → Gold conservation assertions |
| Gold | `gold_batch_anomaly_scores` | Unique `batch_id` | Statistical z-score + `IsolationForest` anomaly score & reason |
| Gold | `gold_exception_risk_scores` | Exception | Prioritised steward queue (`CRITICAL`/`HIGH`/`MEDIUM`/`LOW`) |
| Gold | `gold_model_evaluation` | Metric | Precision / Recall / F1 vs known `BATCH_008` injected fault |
| Gold | `gold_ai_incident_briefs` | Batch brief | Grounded AI incident summary, root cause & safe next action |
| View | `vw_executive_kpis` | Single row | Dashboard executive scorecard |
| View | `vw_record_lineage` | Golden customer | Sample record trace view |
| View | `vw_business_impact` | Batch | Exception impact by source system |
