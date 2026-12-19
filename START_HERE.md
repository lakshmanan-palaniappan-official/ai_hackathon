# 🚀 START HERE — How to Put Utility360 in Databricks & Run It

You do **not** need to configure any job, pipeline, or incremental logic manually — everything is already built into this folder.

## Option A — Fastest Way (1 Click: `Run All`)

1. Open your Databricks workspace: `https://diggibyte.databricks.com/?o=7474644116043573`
2. In the left sidebar, click **Workspace** → your user folder → **⋮** → **Import** → select **`utility360_ai_hackathon_complete.zip`** (or upload this folder).
3. Open **`00_run_all_pipeline.py`**.
4. Select **Serverless** compute (top-right dropdown).
5. Click **`Run all`**.

That single click will automatically:
- Create `lakshmanan_palaniappan.mdm` schema, `raw_data` volume, and `silver_review_audit`
- Generate `BATCH_001`..`BATCH_010` (ERP CSV + Operations JSONL + schema evolution `service_type` in `BATCH_002` + fault injection in `BATCH_008`)
- Run Bronze ingestion **twice** (proving idempotency: Run 1 = `SUCCESS`, Run 2 = `SKIPPED`)
- Run Silver validation, late-arrival detection, deduplication, quarantine, and conservation checks
- Run Entity Matching (`ERP001` auto-matches; `ERP003` scores `0.8412` → `REVIEW_REQUIRED`)
- Build Gold Customer Master, end-to-end record lineage, and reconciliation assertions
- Run Data Science anomaly detection (z-score + `IsolationForest`), risk scoring & Precision/Recall evaluation
- Generate grounded AI incident briefs using **`system.ai.claude-haiku-5-5`** (with safe fallback)
- Create BI views (`vw_executive_kpis`, `vw_record_lineage`, `vw_business_impact`) and display KPIs!

---

## Option B — Run as a Databricks Workflow / Job (Optional, looks great for demo!)

1. Left sidebar → **Jobs & Pipelines** → **Create job**.
2. Click **⋮** → **Edit as YAML/JSON** (or use Databricks CLI) and paste **`databricks_job.json`** after replacing `REPLACE_WITH_YOUR_EMAIL` with your Databricks user email.
3. Click **Run now** — you get a full visual DAG showing Bronze → Silver → Matching → Gold + DS Anomaly + AI Assistant with automatic retries!

---

## Step 2 — Create the BI Dashboard (5 min)

1. Left sidebar → **Dashboards** → **Create dashboard**.
2. Select SQL warehouse: **`lakshmanan_palaniappan`**.
3. Open **`sql/dashboard_queries.sql`** and paste Q1–Q10 as datasets. Add:
   - KPI scorecards from `Q1`
   - Bar chart of `combined_anomaly_score` by `batch_id` from `Q7` (watch `BATCH_008` spike!)
   - Table of prioritized exceptions from `Q8`
   - Table of AI Incident Briefs from `Q9`
   - Lineage table from `Q10`

---

## Step 3 — Run the Operational App (2 min)

On your laptop (or deploy as a Databricks App):
```powershell
pip install -r app/requirements.txt
streamlit run app/app.py
```
- **Zero config needed** for Offline Demo Mode (exact mirror of `BATCH_001`..`BATCH_010` + `BATCH_008` fault).
- To connect live to your Databricks SQL warehouse, set:
  - `DATABRICKS_SERVER_HOSTNAME` = `diggibyte.databricks.com` (or `dbc-a1adf718-02a7.cloud.databricks.com`)
  - `DATABRICKS_HTTP_PATH` = your warehouse HTTP path from **SQL Warehouses → lakshmanan_palaniappan → Connection details**
  - `DATABRICKS_TOKEN` = your Personal Access Token

---

## Step 4 — Record Your Demo & Submit (Before 3:30 PM IST)

- Follow **`docs/demo_scenarios.md`** for a crisp 4-minute walkthrough.
- Use **`docs/presentation.md`** as your concise 6-slide deck.
- Export any finished notebooks/dashboard screenshots from Databricks before **3:30 PM IST**.
