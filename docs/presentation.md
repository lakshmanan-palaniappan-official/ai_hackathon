---
marp: true
paginate: true
theme: default
title: Utility360 — Entity Resolution & Operational Lakehouse MVP
---

# ⚡ Utility360
### AI-Assisted Entity Resolution & Operational Lakehouse for Utilities
**Primary Domain:** Data Engineering (55%) · Data Science (15%) · Analytics & BI (15%) · App Dev (15%)  
**Unity Catalog:** `lakshmanan_palaniappan.mdm`

---

## 1. The Business Problem
- Utilities customer and meter data is fragmented across **ERP CSV batches** and **Operations JSONL event streams**.
- Teams rely on manual spreadsheets and fragmented alerts, causing:
  - Duplicate customer records & naming mismatches (`ABC Utilities` vs `ABC Utility Services`)
  - Late-arriving events, malformed meter IDs, and schema drift (`service_type` added in `BATCH_002`)
  - No clear distinction between a **transient technical issue** vs a **source-data problem**
- **Goal:** A reliable, explainable, zero-silent-loss lakehouse MVP with safe human-in-the-loop approvals.

---

## 2. Approach & Effort Mix
- **Data Engineering (55%):** Immutable Bronze (`mergeSchema`, SHA-256 hash, manifest idempotency), validated Silver (DQ rules, dedup, quarantine, late-arrival flags, latest-source guard), weighted Levenshtein Entity Matching, and Gold Customer Master with survivorship & lineage.
- **Data Science (15%):** Explainable batch anomaly detection (**statistical z-score + `IsolationForest`**), record-level exception risk scoring (0–100), and Precision/Recall evaluation against the injected fault batch.
- **Analytics & BI (15%):** 10 ready-to-paste Databricks AI/BI Dashboard queries + `vw_executive_kpis`, `vw_record_lineage`, and `vw_business_impact`.
- **Application Dev (15%):** Streamlit Operational Console with Live Databricks + Offline Demo mode, Safe Dry-Run toggle, and append-only `silver_review_audit`.

---

## 3. Medallion Architecture
```
ERP CSV (v1->v2) ──┐
                   ├──▶ Bronze (Immutable Raw + SHA-256 + Manifest Audit)
Ops JSONL (v1->v2) ┘         │
                             ▼
                    Silver (DQ Rules · Dedup · Quarantine · Late Arrival)
                             │
                             ▼
                    Entity Matching (Meter 0.5 · Name 0.3 · Address 0.2)
                             │
                             ▼
        ┌────────────────────┴────────────────────┐
        ▼                                         ▼
Gold Customer Master & Lineage          DS Anomaly + Risk Scoring
(Survivorship · Conservation Checks)    (Z-Score + IsolationForest)
        │                                         │
        └────────────────────┬────────────────────┘
                             ▼
         AI Incident Assistant (system.ai.claude-haiku-5-5)
                             │
                             ▼
    Databricks AI/BI Dashboard  +  Streamlit Steward Console (Dry-Run Audit)
```

---

## 4. Controlled Fault Demo — `BATCH_008` (`MIXED_FAULT`)
- **Injected Defects:**
  - ERP: `ERP-ERP019-V001` — blank `meter_id` + `UNKNOWN` status
  - Operations: `OPS-EVT-B008-ERP019-V001` — `INVALID-METER` + **30-day late arrival**
  - Both sources: duplicate deliveries for `ERP018`
- **How Utility360 Responds:**
  - Bronze lands all rows cleanly (`COUNT` matches manifest → **not** a transient technical failure)
  - Silver quarantines invalid rows, separates duplicates, and enforces `bronze == clean + quarantine + duplicates`
  - Anomaly detector spikes `BATCH_008` (`z-score = 2.85`, `IsolationForest = 0.96`, combined `95.5/100`)
  - AI Incident Brief classifies **`SOURCE_DATA_ISSUE`**, cites exact keys/counts, and recommends safe non-destructive remediation requiring **steward approval**

---

## 5. Key Results & Live Verified Proof Points
- **Zero Silent Data Loss (`4/4` Reconciliation Checks PASSED):** `43` ERP + `43` Ops Bronze rows reconciled 100% into `21` golden customers, `9` quarantined records, and `16` duplicate deliveries.
- **True Incremental Processing:** Serverless **Lakeflow / DLT Auto Loader (`cloudFiles`)** pipeline completed all **6 streaming tables** in `1m 05s` with `addNewColumns` schema evolution (`service_type`).
- **Safe Idempotency:** Re-running Bronze ingestion marks already-landed batches as `SKIPPED`; mutated files fail loudly with `COUNT_MISMATCH`.
- **Explainable DS Anomaly Scoring:** Combined z-score + `IsolationForest` achieved **Recall = `1.00`** (0 missed faults; caught `BATCH_008` plus real `SOURCE_ID_CONFLICT` batches in `BATCH_003/004/007/009/010` and `BATCH_001` volume spike).
- **Live Responsible AI (`LIVE_AI` mode):** `system.ai.claude-haiku-5-5` generated evidence-grounded root-cause briefs citing exact record keys and counts, requiring human approval for any mutating action.
- **Live BI & App:** Published AI/BI Dashboard + native `utility360-console` Databricks App with Safe Dry-Run toggle and append-only `silver_review_audit`.

---

## 6. Assumptions, Limitations & Next Steps
- **Assumptions:** Synthetic data only; immutable batch IDs; ERP is authoritative for master attributes while Operations provides latest field telemetry.
- **Current Limitations:** Small synthetic dataset (10 batches); rule-based survivorship and exact-meter blocking rather than distributed LSH blocking / embedding similarity.
- **Next Steps:**
  - Plug `system.ai.bge-large-en` embeddings into matching for noisy free-text addresses
  - Move batch ingestion to Databricks Auto Loader / Lakeflow Declarative Pipelines (DLT)
  - Deploy `app/app.py` as a managed Databricks App with SSO identity propagation
