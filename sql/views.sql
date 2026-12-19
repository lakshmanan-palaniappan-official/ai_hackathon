-- Utility360 — Analytical & Traceability Views
-- Catalog: lakshmanan_palaniappan | Schema: mdm

USE CATALOG lakshmanan_palaniappan;
USE SCHEMA mdm;

-- 1. Executive KPI Summary View
CREATE OR REPLACE VIEW mdm.vw_executive_kpis AS
SELECT
    (SELECT COUNT(*) FROM mdm.bronze_erp_customers)                     AS bronze_erp_rows,
    (SELECT COUNT(*) FROM mdm.bronze_ops_events)                        AS bronze_ops_rows,
    (SELECT COUNT(*) FROM mdm.silver_erp_customers)                     AS silver_current_customers,
    (SELECT COUNT(*) FROM mdm.silver_quarantine)                        AS quarantined_records,
    (SELECT COUNT(*) FROM mdm.silver_duplicate_records)                 AS duplicate_deliveries,
    (SELECT COUNT(*) FROM mdm.silver_entity_matches
      WHERE match_status = 'HIGH_CONFIDENCE_CANDIDATE')                 AS high_confidence_matches,
    (SELECT COUNT(*) FROM mdm.silver_match_conflicts)                   AS match_conflicts,
    (SELECT COUNT(*) FROM mdm.gold_customer_master)                     AS golden_customers,
    (SELECT COUNT(*) FROM mdm.gold_batch_anomaly_scores
      WHERE is_anomalous = TRUE)                                        AS anomalous_batches;

-- 2. End-to-End Sample Record Traceability View (ERP -> Bronze -> Silver -> Match -> Gold)
CREATE OR REPLACE VIEW mdm.vw_record_lineage AS
SELECT
    g.golden_customer_id,
    g.erp_customer_id,
    g.golden_customer_name,
    g.golden_meter_id,
    g.golden_meter_id_norm,
    g.golden_address,
    g.golden_status,
    g.golden_service_type,
    g.resolution_status,
    g.match_score,
    g.meter_score,
    g.name_score,
    g.address_score,
    g.ops_source_account_name,
    g.pending_review_count,
    g.latest_ops_event_type,
    g.latest_ops_event_at,
    g.erp_updated_at,
    g.survivorship_rule,
    g.erp_source_record_id,
    g.erp_batch_id,
    b.source_file           AS erp_source_file,
    b.record_hash           AS erp_bronze_hash,
    b.ingestion_timestamp   AS erp_bronze_ingested_at,
    g.ops_event_id,
    g.ops_batch_id,
    o.source_file           AS ops_source_file,
    o.record_hash           AS ops_bronze_hash,
    g.latest_source_version_rejected
FROM mdm.gold_customer_master g
LEFT JOIN mdm.bronze_erp_customers b
    ON g.erp_source_record_id = b.source_record_id
   AND g.erp_batch_id = b.batch_id
LEFT JOIN mdm.bronze_ops_events o
    ON g.ops_event_id = o.event_id
   AND g.ops_batch_id = o.batch_id;

-- 3. Business Impact Summary View
CREATE OR REPLACE VIEW mdm.vw_business_impact AS
SELECT
    batch_id,
    COUNT(*)                                                AS total_exceptions,
    SUM(CASE WHEN quarantine_type = 'DQ_FAILURE' THEN 1 ELSE 0 END) AS dq_failures,
    SUM(CASE WHEN quarantine_type = 'SOURCE_ID_CONFLICT' THEN 1 ELSE 0 END) AS id_conflicts,
    COLLECT_SET(source_system)                              AS affected_sources
FROM mdm.silver_quarantine
GROUP BY batch_id;

-- Business-facing portfolio measures. These are operational account and meter
-- counts from synthetic records; no revenue or customer-service SLA is inferred.
CREATE OR REPLACE VIEW mdm.vw_utility_business_kpis AS
WITH exception_accounts AS (
    SELECT DISTINCT regexp_extract(entity_key, '(ERP[0-9]+)', 1) AS erp_customer_id
    FROM mdm.gold_exception_risk_scores
    WHERE regexp_extract(entity_key, '(ERP[0-9]+)', 1) <> ''
),
customer_profiles AS (
    SELECT g.*, e.erp_customer_id IS NOT NULL AS has_linked_exception
    FROM mdm.gold_customer_master g
    LEFT JOIN exception_accounts e ON e.erp_customer_id = g.erp_customer_id
)
SELECT
    COUNT(*) AS utility_accounts,
    SUM(CASE WHEN upper(golden_status) = 'ACTIVE' THEN 1 ELSE 0 END) AS active_accounts,
    SUM(CASE WHEN NULLIF(TRIM(golden_meter_id_norm), '') IS NOT NULL THEN 1 ELSE 0 END) AS accounts_with_meter,
    SUM(CASE WHEN resolution_status = 'AUTO_MATCHED_HIGH_CONFIDENCE' THEN 1 ELSE 0 END) AS auto_linked_accounts,
    SUM(CASE WHEN resolution_status = 'PENDING_STEWARD_REVIEW' THEN 1 ELSE 0 END) AS accounts_pending_review,
    SUM(CASE WHEN latest_source_version_rejected THEN 1 ELSE 0 END) AS protected_accounts,
    SUM(CASE WHEN ops_event_id IS NOT NULL THEN 1 ELSE 0 END) AS multi_source_accounts,
    SUM(CASE WHEN erp_updated_at >= current_timestamp() - INTERVAL 30 DAYS THEN 1 ELSE 0 END) AS recently_updated_accounts,
    SUM(CASE WHEN resolution_status IN ('PENDING_STEWARD_REVIEW', 'ERP_ONLY_UNMATCHED')
          OR latest_source_version_rejected
          OR NULLIF(TRIM(golden_customer_name), '') IS NULL
          OR NULLIF(TRIM(golden_meter_id_norm), '') IS NULL
          OR NULLIF(TRIM(golden_address), '') IS NULL
          OR NULLIF(TRIM(golden_service_type), '') IS NULL
          OR NULLIF(TRIM(golden_status), '') IS NULL
          OR has_linked_exception THEN 1 ELSE 0 END) AS customers_needing_attention,
    SUM(CASE WHEN resolution_status IN ('AUTO_MATCHED_HIGH_CONFIDENCE', 'STEWARD_APPROVED_MATCH')
          AND NULLIF(TRIM(golden_customer_name), '') IS NOT NULL
          AND NULLIF(TRIM(golden_meter_id_norm), '') IS NOT NULL
          AND NULLIF(TRIM(golden_address), '') IS NOT NULL
          AND NULLIF(TRIM(golden_service_type), '') IS NOT NULL
          AND NULLIF(TRIM(golden_status), '') IS NOT NULL THEN 1 ELSE 0 END) AS trusted_customer_profiles,
    ROUND(AVG((
          CASE WHEN NULLIF(TRIM(golden_customer_name), '') IS NOT NULL THEN 1 ELSE 0 END
        + CASE WHEN NULLIF(TRIM(golden_meter_id_norm), '') IS NOT NULL THEN 1 ELSE 0 END
        + CASE WHEN NULLIF(TRIM(golden_address), '') IS NOT NULL THEN 1 ELSE 0 END
        + CASE WHEN NULLIF(TRIM(golden_service_type), '') IS NOT NULL THEN 1 ELSE 0 END
        + CASE WHEN NULLIF(TRIM(golden_status), '') IS NOT NULL THEN 1 ELSE 0 END
    ) / 5.0) * 100, 1) AS average_profile_completeness_pct,
    ROUND(AVG(match_score), 4) AS average_match_confidence,
    MAX(gold_published_at) AS portfolio_as_of
FROM customer_profiles;

CREATE OR REPLACE VIEW mdm.vw_utility_profile_quality AS
WITH completeness AS (
    SELECT COUNT(*) AS total_accounts,
        SUM(CASE WHEN NULLIF(TRIM(golden_customer_name), '') IS NOT NULL THEN 1 ELSE 0 END) AS customer_name,
        SUM(CASE WHEN NULLIF(TRIM(golden_meter_id_norm), '') IS NOT NULL THEN 1 ELSE 0 END) AS meter_id,
        SUM(CASE WHEN NULLIF(TRIM(golden_address), '') IS NOT NULL THEN 1 ELSE 0 END) AS service_address,
        SUM(CASE WHEN NULLIF(TRIM(golden_service_type), '') IS NOT NULL THEN 1 ELSE 0 END) AS service_type,
        SUM(CASE WHEN NULLIF(TRIM(golden_status), '') IS NOT NULL THEN 1 ELSE 0 END) AS account_status
    FROM mdm.gold_customer_master
)
SELECT 'Customer name' AS profile_attribute, customer_name AS complete_accounts, total_accounts,
       ROUND(100.0 * customer_name / NULLIF(total_accounts, 0), 1) AS completeness_pct FROM completeness
UNION ALL SELECT 'Meter ID', meter_id, total_accounts, ROUND(100.0 * meter_id / NULLIF(total_accounts, 0), 1) FROM completeness
UNION ALL SELECT 'Service address', service_address, total_accounts, ROUND(100.0 * service_address / NULLIF(total_accounts, 0), 1) FROM completeness
UNION ALL SELECT 'Service type', service_type, total_accounts, ROUND(100.0 * service_type / NULLIF(total_accounts, 0), 1) FROM completeness
UNION ALL SELECT 'Account status', account_status, total_accounts, ROUND(100.0 * account_status / NULLIF(total_accounts, 0), 1) FROM completeness;

CREATE OR REPLACE VIEW mdm.vw_utility_identity_distribution AS
SELECT CASE
         WHEN resolution_status IN ('AUTO_MATCHED_HIGH_CONFIDENCE', 'STEWARD_APPROVED_MATCH') THEN 'VERIFIED'
         WHEN resolution_status = 'PENDING_STEWARD_REVIEW' THEN 'UNDER_REVIEW'
         ELSE 'UNVERIFIED'
       END AS identity_state,
       COUNT(*) AS utility_accounts
FROM mdm.gold_customer_master
GROUP BY CASE
         WHEN resolution_status IN ('AUTO_MATCHED_HIGH_CONFIDENCE', 'STEWARD_APPROVED_MATCH') THEN 'VERIFIED'
         WHEN resolution_status = 'PENDING_STEWARD_REVIEW' THEN 'UNDER_REVIEW'
         ELSE 'UNVERIFIED'
       END;

CREATE OR REPLACE VIEW mdm.vw_utility_service_mix AS
SELECT
    COALESCE(NULLIF(golden_service_type, ''), 'UNSPECIFIED') AS service_segment,
    COALESCE(NULLIF(upper(golden_status), ''), 'UNSPECIFIED') AS account_status,
    COUNT(*) AS utility_accounts,
    SUM(CASE WHEN NULLIF(TRIM(golden_meter_id_norm), '') IS NOT NULL THEN 1 ELSE 0 END) AS metered_accounts,
    SUM(CASE WHEN resolution_status = 'AUTO_MATCHED_HIGH_CONFIDENCE' THEN 1 ELSE 0 END) AS auto_linked_accounts,
    SUM(CASE WHEN resolution_status = 'PENDING_STEWARD_REVIEW' THEN 1 ELSE 0 END) AS accounts_pending_review
FROM mdm.gold_customer_master
GROUP BY COALESCE(NULLIF(golden_service_type, ''), 'UNSPECIFIED'), COALESCE(NULLIF(upper(golden_status), ''), 'UNSPECIFIED');

CREATE OR REPLACE VIEW mdm.vw_utility_exception_exposure AS
SELECT
    r.source_system,
    r.priority_tier,
    COUNT(*) AS affected_source_records,
    COUNT(DISTINCT g.golden_customer_id) AS linked_utility_accounts,
    ROUND(AVG(r.risk_score), 1) AS average_risk_score,
    MAX(r.risk_score) AS highest_risk_score
FROM mdm.gold_exception_risk_scores r
LEFT JOIN mdm.gold_customer_master g
    ON regexp_extract(r.entity_key, '(ERP[0-9]+)', 1) = g.erp_customer_id
GROUP BY r.source_system, r.priority_tier;
