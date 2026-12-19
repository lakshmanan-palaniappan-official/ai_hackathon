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
    g.resolution_status,
    g.match_score,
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
