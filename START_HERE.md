# Start here | Run Utility360 in Databricks

This guide reproduces the DE-065 synthetic utilities workflow. It uses the catalog in the brief, preserves existing immutable batches, and creates no real customer data.

## 1. Open the project

1. Sign in to the approved workspace from the brief.
2. Import this repository or open it from your Databricks Git folder.
3. Confirm the Unity Catalog is `lakshmanan_palaniappan` and use the assigned serverless SQL warehouse for the app/dashboard.
4. Run `00_run_all_pipeline.py` with serverless notebook compute.

The orchestrator creates/reuses schema objects and runs the ordered pipeline: synthetic source generation, the idempotent scale batch, Bronze, Silver, entity matching, Gold master and lineage, anomaly/risk scoring, AI incident briefs, and business views. It prints step status and stops on a failed dependency. The same batch IDs must not be edited in place.

## 2. Verify the run

Use these checks before presenting the app:

```sql
SELECT COUNT(*) AS erp_bronze_rows FROM lakshmanan_palaniappan.mdm.bronze_erp_customers;
SELECT COUNT(*) AS operations_bronze_rows FROM lakshmanan_palaniappan.mdm.bronze_ops_events;
SELECT COUNT(*) AS mastered_accounts FROM lakshmanan_palaniappan.mdm.gold_customer_master;
SELECT * FROM lakshmanan_palaniappan.mdm.gold_reconciliation_summary;
SELECT batch_id, combined_anomaly_score, is_anomalous, anomaly_reason
FROM lakshmanan_palaniappan.mdm.gold_batch_anomaly_scores
WHERE batch_id IN ('BATCH_008', 'BATCH_011');
```

The verified scale run yielded 10,043 ERP Bronze rows, 10,043 Operations Bronze rows, and 10,021 mastered accounts. The original batches contain the deliberately faulty `BATCH_008`; the synthetic volume batch is `BATCH_011`. Numbers can change if the source simulator is deliberately extended; compare against the manifest and reconciliation output for the run you are presenting.

## 3. Create or update the AI/BI dashboard

The source-controlled Lakeview definition is `dashboards/utility360.lvdash.json`; runnable dataset SQL is in `sql/dashboard_queries.sql`. The landing page is **Customer Intelligence Overview**. It leads with total/active customers, customers needing attention, trusted profiles, multi-source identity links, and recent source updates; then shows identity verification state, required-field completeness, service mix, and linked issue exposure. The other pages hold engineering quality, risk, incident queue, and source lineage.

Business metrics do not claim revenue, outage cost, or regulatory SLA impact; those fields are not present in the synthetic source. The dashboard keeps exception records separate from linked utility accounts so repeat issue rows are not mistaken for unique impacted accounts.

To publish through Databricks CLI, select the profile/workspace authorized for this repository and follow the installed CLI's `databricks lakeview --help` syntax. The dashboard must have access to the SQL warehouse and the listed curated datasets. Verify the published page loads after publishing.

## 4. Use the Utility360 app

The Streamlit app runs as a Databricks App with its attached SQL warehouse. Its work areas follow a customer-first journey:

1. **Customer Home** — account KPIs, identity distribution, field completeness, service context, customer attention, and data-health indicators.
2. **Customer Directory** — search by customer name, ERP customer ID, or meter ID and filter by service type/status. Live result sets are capped at 100 rows.
3. **Customer Issues** — prioritized customer/source exception queue, evidence, reasons, and controlled action path.
4. **Risk & Incidents** — AI-generated incident explanation, affected batches, score features, evidence, and safe next action.
5. **Customer 360** — customer profile, ERP/Operations identity comparison, match confidence, Operations events, ERP version history, issues, and source lineage.
6. **Data Operations** — reconciliation and steward audit evidence.

Every count describes the synthetic sample. Profile completeness tests required-field presence, not accuracy. Identity states reflect automated match confidence and steward metadata. A data exception indicates an issue to review; it is not proof of customer harm. Approve/reject actions record reviewer intent and do not automatically update Gold or source records.

For local demo mode:

```powershell
pip install -r app/requirements.txt
streamlit run app/app.py
```

For local live mode, configure `DATABRICKS_SERVER_HOSTNAME`, `DATABRICKS_HTTP_PATH`, and `DATABRICKS_TOKEN` in the local shell. Keep secrets outside Git. The Databricks App reads the attached warehouse resource and SDK credentials.

## 5. Demo the controlled fault

Open `docs/demo_scenarios.md`. Show a normal run, `BATCH_008` evidence, anomaly features, reconciliation, account trace, and dry-run audit entry. Explain the evaluation and score components. Show the actual generated incident evidence, not only the AI narrative.

## 6. Deploy and publish updates

For a bundle-based workflow, validate and deploy with an authenticated Databricks CLI profile, then deploy the existing app from the configured bundle path. Publish the dashboard only after confirming its datasets and warehouse. After either deployment, verify a fresh page load and the displayed data timestamp/counts. Do not claim a local change is live until that check passes.

The repository owner must push code from an authenticated Git environment. Never commit local credentials, tokens, workspace state files, or personal customer data.
