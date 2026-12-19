# Utility360 — Demo Video Walkthrough Script (~4 min)

1. **Problem & Business Context (30s):**
   - Utilities enterprise receives disconnected customer & meter feeds (ERP CSV + Operations JSONL).
   - Naming variations (`ABC Utilities` vs `ABC Utility Services`), duplicates, late arrivals, schema drift, and malformed rows erode trust.
2. **Happy Path + Architecture (60s):**
   - Show `docs/architecture.md` Mermaid diagram.
   - Run/show `01_source_simulator.py` (`BATCH_001`..`BATCH_010`, noting `service_type` schema evolution in `BATCH_002`).
   - Show `02_bronze_ingestion.py` idempotency (`SKIPPED` on rerun, SHA-256 hash, manifest reconciliation).
   - Show `01_silver_transformation.py` conservation check (`bronze == history + quarantine + duplicates`).
3. **Deliberately Injected Fault — `BATCH_008` (`MIXED_FAULT`) (60s):**
   - Show ERP invalid record (`ERP-ERP019-V001`: blank `meter_id`, `UNKNOWN` status).
   - Show Operations invalid + late record (`OPS-EVT-B008-ERP019-V001`: `INVALID-METER`, 30-day lag).
   - Show duplicate deliveries captured cleanly in `silver_duplicate_records` (zero silent loss).
4. **Entity Resolution & Gold Master (30s):**
   - Show `01_entity_matching.py` scoring `ERP001` as `HIGH_CONFIDENCE_CANDIDATE` and `ERP003` at `0.8412` (`REVIEW_REQUIRED` for steward approval!).
   - Show `02_golden_customer_master.py` producing `MDM-ERP001` with full lineage back to raw source files.
5. **Data Science + Responsible AI + Operations App (60s):**
   - Show `gold_batch_anomaly_scores` spiking on `BATCH_008` (z-score + `IsolationForest`) and Precision/Recall evaluation.
   - Open `app/app.py`:
     - Overview KPIs & Reconciliation assertions
     - AI Incident Brief (`SOURCE_DATA_ISSUE`, grounded evidence, `system.ai.claude-haiku-5-5`)
     - Trigger a **Safe Dry-Run** approval on `QUAR-BATCH_008-ERP-ERP019-V001` and verify it appears in the Audit Log
     - Trace `ERP001` end-to-end in the Lineage tab!
