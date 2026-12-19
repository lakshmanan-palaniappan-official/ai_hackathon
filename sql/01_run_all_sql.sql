-- Utility360 — Combined One-Shot SQL Setup (Optional)
-- Note: 00_run_all_pipeline.py already creates all of these automatically!
-- Run this in Databricks SQL Editor only if you want to inspect/re-create DDL manually.

USE CATALOG lakshmanan_palaniappan;

CREATE SCHEMA IF NOT EXISTS mdm
COMMENT 'Utility360 - Master Data Harmonisation';

CREATE VOLUME IF NOT EXISTS mdm.raw_data
COMMENT 'Raw synthetic ERP and Operations source files';

USE SCHEMA mdm;

CREATE TABLE IF NOT EXISTS mdm.silver_review_audit (
    audit_id            STRING      NOT NULL,
    target_type         STRING      NOT NULL,
    target_key          STRING      NOT NULL,
    previous_status     STRING,
    proposed_action     STRING      NOT NULL,
    execution_mode      STRING      NOT NULL,
    reviewer            STRING      NOT NULL,
    reviewer_notes      STRING,
    reviewed_at         TIMESTAMP   NOT NULL
)
USING DELTA
COMMENT 'Append-only audit trail for controlled steward approvals and safe actions';
