-- Utility360 — Databricks AI/BI Dashboard Queries
-- Paste each query into a Databricks Lakeview (AI/BI) Dashboard dataset.

-- =========================================================================
-- Q1: Executive KPIs (Top Scorecard Row)
-- =========================================================================
SELECT * FROM lakshmanan_palaniappan.mdm.vw_executive_kpis;

-- =========================================================================
-- Q2: Batch-Level Ingestion Health & Reconciliation
-- =========================================================================
SELECT
    batch_id,
    source_system,
    expected_record_count,
    observed_record_count,
    (observed_record_count - expected_record_count) AS count_variance,
    status,
    message,
    run_timestamp
FROM lakshmanan_palaniappan.mdm.bronze_ingestion_audit
ORDER BY batch_id, source_system, run_timestamp DESC;

-- =========================================================================
-- Q3: Data Quality Metrics Breakdown (ERP vs Operations)
-- =========================================================================
SELECT
    source_system,
    metric_name,
    metric_value,
    run_timestamp
FROM lakshmanan_palaniappan.mdm.silver_dq_metrics
ORDER BY source_system, metric_name;

-- =========================================================================
-- Q4: Quarantine & Duplicate Breakdown by Batch (Affected Records)
-- =========================================================================
SELECT
    batch_id,
    source_system,
    'QUARANTINE' AS issue_type,
    dq_error_reason AS reason,
    COUNT(*) AS record_count
FROM lakshmanan_palaniappan.mdm.silver_quarantine
GROUP BY batch_id, source_system, dq_error_reason
UNION ALL
SELECT
    batch_id,
    source_system,
    'DUPLICATE' AS issue_type,
    duplicate_reason AS reason,
    COUNT(*) AS record_count
FROM lakshmanan_palaniappan.mdm.silver_duplicate_records
GROUP BY batch_id, source_system, duplicate_reason
ORDER BY batch_id, source_system, issue_type;

-- =========================================================================
-- Q5: Entity Matching Funnel & Resolution Quality
-- =========================================================================
SELECT
    metric_name,
    metric_value
FROM lakshmanan_palaniappan.mdm.silver_match_metrics
ORDER BY metric_value DESC;

-- =========================================================================
-- Q6: Golden Customer Master Status Distribution
-- =========================================================================
SELECT
    resolution_status,
    COUNT(*) AS customer_count,
    ROUND(AVG(COALESCE(match_score, 0)), 4) AS avg_match_score,
    SUM(CASE WHEN latest_source_version_rejected THEN 1 ELSE 0 END) AS protected_from_bad_update
FROM lakshmanan_palaniappan.mdm.gold_customer_master
GROUP BY resolution_status
ORDER BY customer_count DESC;

-- =========================================================================
-- Q7: Batch Anomaly Scores (Statistical + IsolationForest)
-- =========================================================================
SELECT
    batch_id,
    erp_record_count,
    ops_record_count,
    invalid_record_count,
    duplicate_record_count,
    late_arrival_count,
    statistical_z_score,
    isolation_forest_score,
    combined_anomaly_score,
    is_anomalous,
    anomaly_reason
FROM lakshmanan_palaniappan.mdm.gold_batch_anomaly_scores
ORDER BY batch_id;

-- =========================================================================
-- Q8: Exception Prioritisation Queue (Risk Score Descending)
-- =========================================================================
SELECT
    exception_id,
    exception_type,
    source_system,
    batch_id,
    entity_key,
    risk_score,
    priority_tier,
    risk_factors
FROM lakshmanan_palaniappan.mdm.gold_exception_risk_scores
ORDER BY risk_score DESC
LIMIT 50;

-- =========================================================================
-- Q9: Evidence-Grounded AI Incident Briefs
-- =========================================================================
SELECT
    batch_id,
    severity,
    root_cause_category,
    incident_summary,
    affected_datasets,
    recommended_next_action,
    requires_approval,
    model_name,
    generation_mode,
    generated_at
FROM lakshmanan_palaniappan.mdm.gold_ai_incident_briefs
ORDER BY generated_at DESC;

-- =========================================================================
-- Q10: End-to-End Record Lineage Trace (Sample Customer ERP001)
-- =========================================================================
SELECT *
FROM lakshmanan_palaniappan.mdm.vw_record_lineage
WHERE erp_customer_id IN ('ERP001', 'ERP003')
ORDER BY erp_customer_id;

-- =========================================================================
-- Q11: Cross-system batch volume (use as grouped bars by source system)
-- =========================================================================
SELECT batch_id, 'ERP' AS source_system, erp_record_count AS record_count
FROM lakshmanan_palaniappan.mdm.gold_batch_anomaly_scores
UNION ALL
SELECT batch_id, 'OPERATIONS' AS source_system, ops_record_count AS record_count
FROM lakshmanan_palaniappan.mdm.gold_batch_anomaly_scores
ORDER BY batch_id, source_system;

-- =========================================================================
-- Q12: Quality defects by batch and source, with issue class
-- =========================================================================
SELECT batch_id, source_system, 'QUARANTINE' AS issue_type, COUNT(*) AS record_count
FROM lakshmanan_palaniappan.mdm.silver_quarantine
GROUP BY batch_id, source_system
UNION ALL
SELECT batch_id, source_system, 'DUPLICATE' AS issue_type, COUNT(*) AS record_count
FROM lakshmanan_palaniappan.mdm.silver_duplicate_records
GROUP BY batch_id, source_system
ORDER BY batch_id, source_system, issue_type;

-- =========================================================================
-- Q13: Master-data resolution mix and match confidence
-- =========================================================================
SELECT resolution_status, COUNT(*) AS customer_count,
       ROUND(AVG(COALESCE(match_score, 0)), 4) AS average_match_score,
       SUM(CASE WHEN latest_source_version_rejected THEN 1 ELSE 0 END) AS protected_updates
FROM lakshmanan_palaniappan.mdm.gold_customer_master
GROUP BY resolution_status
ORDER BY customer_count DESC;

-- =========================================================================
-- Q14: Exception workload by steward priority
-- =========================================================================
SELECT priority_tier, COUNT(*) AS exception_count,
       ROUND(AVG(risk_score), 1) AS average_risk_score,
       MAX(risk_score) AS maximum_risk_score
FROM lakshmanan_palaniappan.mdm.gold_exception_risk_scores
GROUP BY priority_tier
ORDER BY CASE priority_tier WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2 WHEN 'MEDIUM' THEN 3 ELSE 4 END;

-- =========================================================================
-- Q15: Model evaluation against the controlled BATCH_008 fault
-- =========================================================================
SELECT model_name, metric_name, metric_value, notes
FROM lakshmanan_palaniappan.mdm.gold_model_evaluation
ORDER BY model_name, metric_name;

-- =========================================================================
-- Q16: Utility Business Pulse - single-row account portfolio measures
-- =========================================================================
SELECT *
FROM lakshmanan_palaniappan.mdm.vw_utility_business_kpis;

-- =========================================================================
-- Q17: Customer/service portfolio by service segment and lifecycle status
-- =========================================================================
SELECT service_segment, account_status, utility_accounts, metered_accounts,
       auto_linked_accounts, accounts_pending_review
FROM lakshmanan_palaniappan.mdm.vw_utility_service_mix
ORDER BY service_segment, account_status;

-- =========================================================================
-- Q18: Utility-account exposure linked to prioritized source exceptions
-- =========================================================================
SELECT source_system, priority_tier, affected_source_records,
       linked_utility_accounts, average_risk_score, highest_risk_score
FROM lakshmanan_palaniappan.mdm.vw_utility_exception_exposure
ORDER BY CASE priority_tier WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2
         WHEN 'MEDIUM' THEN 3 ELSE 4 END, source_system;

-- =========================================================================
-- Q19: Customer identity verification distribution
-- =========================================================================
SELECT identity_state, utility_accounts
FROM lakshmanan_palaniappan.mdm.vw_utility_identity_distribution
ORDER BY identity_state;

-- =========================================================================
-- Q20: Required attribute presence by customer profile
-- =========================================================================
SELECT profile_attribute, complete_accounts, total_accounts, completeness_pct
FROM lakshmanan_palaniappan.mdm.vw_utility_profile_quality
ORDER BY completeness_pct, profile_attribute;
