# Utility360 | Data dictionary and business measures

All objects are in Unity Catalog `lakshmanan_palaniappan.mdm`. Grains describe the intended business key after the pipeline's deduplication and validation. Raw layers can contain rejected or repeated source deliveries by design.

## Tables and views

| Layer | Object | Grain | Meaning / key fields |
| --- | --- | --- | --- |
| Bronze | `bronze_erp_customers` | ERP source row × batch | Original CSV attributes, `source_record_id`, `customer_id`, `batch_id`, source path, ingest time, record hash |
| Bronze | `bronze_ops_events` | Operations event × batch | Original JSON event, `event_id`, `meter_number`, event timestamp, batch/source lineage/hash |
| Bronze | `bronze_ingestion_audit` | Source × batch × attempt | Expected and observed counts, result status, message, run time |
| Silver | `silver_erp_customer_history` | Unique ERP source version | Validated customer version history; retains provenance and rejected-update protection |
| Silver | `silver_erp_customers` | Current ERP customer ID | Current survivorship candidate and eligibility for matching |
| Silver | `silver_ops_events` | Unique Operations event ID | Validated event history and late-arrival flag |
| Silver | `silver_ops_accounts_current` | Normalized meter | Latest valid Operations meter/account state |
| Silver | `silver_quarantine` | Rejected source record | Source key/payload and quality or conflict reason; no silent drop |
| Silver | `silver_duplicate_records` | Duplicate delivery | Repeated source key, reason, and retained source evidence |
| Silver | `silver_dq_metrics` | Source × quality metric × run | Quality measure and timestamp |
| Silver | `silver_entity_matches` | Candidate ERP account × Operations meter | Weighted meter/name/address score and match/review status |
| Silver | `silver_match_conflicts` | Conflicting candidate set | Ambiguous meter or non-mutual candidates requiring review |
| Silver | `silver_review_audit` | Steward action | Append-only target, proposed action, mode, reviewer, notes, timestamp |
| Gold | `gold_customer_master` | One current ERP customer account | Mastered name, meter, address, status, service segment, match score/status, survivorship rule, publication timestamp |
| Gold | `gold_record_lineage` | Golden customer | Account-to-ERP/Operations source file, batch, event and Bronze hash trace |
| Gold | `gold_reconciliation_summary` | Reconciliation check × run | Expected count, actual count, pass/fail, and rule description |
| Gold | `gold_batch_anomaly_scores` | Batch × scoring run | Batch counts, invalid/duplicate/late features, z-score, IsolationForest score, combined score, reason, anomaly flag |
| Gold | `gold_exception_risk_scores` | Actionable source exception | Exception/source/entity key, risk score, priority, reason factors |
| Gold | `gold_model_evaluation` | Model × evaluation metric | Precision/recall/F1 or related metric against the controlled fault labels |
| Gold | `gold_ai_incident_briefs` | Incident batch × generated brief | Severity, evidence-grounded summary, affected datasets, safe recommendation, model/mode, evidence and timestamp |
| View | `vw_executive_kpis` | Single row per query | Technical ingestion/quality counters used on reliability pages |
| View | `vw_record_lineage` | Golden customer | Gold account joined to ERP and Operations Bronze provenance |
| View | `vw_business_impact` | Batch | Quarantine issue counts and affected source systems |
| View | `vw_utility_business_kpis` | Single row per query | Customer portfolio, active accounts, meter coverage, high-confidence links, multi-source/recently updated accounts, trusted profiles, attention count, profile completeness, publication time |
| View | `vw_utility_service_mix` | Service segment × account status | Account counts, metered accounts, auto-linked accounts, and pending-review accounts |
| View | `vw_utility_exception_exposure` | Source system × risk priority | Source records, source-key-linked utility accounts, average/peak score |
| View | `vw_utility_profile_quality` | Required profile attribute | Present/total account counts and completeness percentage for name, meter ID, service address, service type, and status |
| View | `vw_utility_identity_distribution` | Customer identity state | Unique Gold account count in verified, under-review, or unverified state |

## Business metric definitions

| Metric | Formula / source | Caveat |
| --- | --- | --- |
| Utility accounts | Row count of `gold_customer_master` | Gold is intended one row per eligible current ERP account; check uniqueness reconciliation |
| Active accounts | Gold rows with `upper(golden_status) = 'ACTIVE'` | Synthetic ERP status, not an active service contract guarantee |
| Meter coverage | Gold account rows with non-empty `golden_meter_id_norm` ÷ utility-account count | Shows identity completeness, not meter connectivity or telemetry freshness |
| High-confidence link rate | Gold rows with `AUTO_MATCHED_HIGH_CONFIDENCE` ÷ utility-account count | A matching outcome, not proof that all source attributes are accurate |
| Pending account reviews | Gold rows with `PENDING_STEWARD_REVIEW` | Ambiguous candidate needing steward review |
| Trusted profiles | Verified or steward-approved identity with all five required profile attributes present | Presence is not proof that an attribute is correct |
| Customers needing attention | Unique Gold rows linked to a risk exception, with pending/unverified identity, a protected update, or a missing required attribute | Does not imply actual service disruption or customer harm |
| Protected accounts | Gold rows where `latest_source_version_rejected` is true | A newer bad version was guarded; authoritative previous version remains available |
| Linked exception exposure | Distinct Gold accounts whose ERP ID occurs in exception entity key | Matching by key string; unlinked Ops issues remain visible as source records with zero linked accounts |
| Total source rows | ERP Bronze row count + Operations Bronze row count | Includes retained duplicates and invalid rows; not unique customers |

## Synthetic batch inventory

| Batches | Purpose |
| --- | --- |
| `BATCH_001`–`BATCH_010` | Small representative progression, with updates, duplicate/replayed rows, schema evolution, late/malformed examples, and controlled `BATCH_008` fault |
| `BATCH_011` | Immutable scale batch with 10,000 synthetic ERP accounts and 10,000 matching Operations events |

The verified workflow reported 10,043 ERP Bronze rows, 10,043 Operations Bronze rows, and 10,021 Gold accounts. Re-run-specific results should be read from the manifests and reconciliation tables, not assumed from this example count.
