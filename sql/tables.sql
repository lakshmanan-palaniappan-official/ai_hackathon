-- Utility360 — Core Governance & Gold Table DDL
-- Catalog: lakshmanan_palaniappan | Schema: mdm

USE CATALOG lakshmanan_palaniappan;
USE SCHEMA mdm;

-- Controlled steward review audit log (append-only; never silently deletes data)
CREATE TABLE IF NOT EXISTS mdm.silver_review_audit (
    audit_id            STRING      NOT NULL,
    target_type         STRING      NOT NULL,   -- MATCH_CONFLICT | QUARANTINE_RECORD | BATCH_REMEDIATION
    target_key          STRING      NOT NULL,   -- e.g. erp_customer_id|ops_meter_norm or batch_id
    previous_status     STRING,
    proposed_action     STRING      NOT NULL,   -- APPROVE_MATCH | REJECT_MATCH | DEFER_REVIEW | FLAG_REPROCESS_DRYRUN
    execution_mode      STRING      NOT NULL,   -- DRY_RUN | APPROVED_METADATA_ONLY
    reviewer            STRING      NOT NULL,
    reviewer_notes      STRING,
    reviewed_at         TIMESTAMP   NOT NULL
)
USING DELTA
COMMENT 'Append-only audit trail for controlled steward approvals and safe actions';

-- Gold AI Incident Briefs (grounded in actual pipeline evidence)
CREATE TABLE IF NOT EXISTS mdm.gold_ai_incident_briefs (
    brief_id                STRING      NOT NULL,
    batch_id                STRING      NOT NULL,
    severity                STRING      NOT NULL,   -- CRITICAL | HIGH | MEDIUM | LOW
    root_cause_category     STRING      NOT NULL,   -- SOURCE_DATA_ISSUE | TRANSIENT_TECHNICAL | DOWNSTREAM_DEPENDENCY | NORMAL
    incident_summary        STRING      NOT NULL,
    affected_datasets       STRING      NOT NULL,
    evidence_json           STRING      NOT NULL,
    recommended_next_action STRING      NOT NULL,
    requires_approval       BOOLEAN     NOT NULL,
    model_name              STRING      NOT NULL,
    generation_mode         STRING      NOT NULL,   -- LIVE_AI | DETERMINISTIC_FALLBACK
    generated_at            TIMESTAMP   NOT NULL
)
USING DELTA
COMMENT 'Evidence-grounded AI incident explanations and safe recommended actions';
