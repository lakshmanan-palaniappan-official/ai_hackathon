# Utility360 | Customer Intelligence and Experience Portal

Utility360 is a runnable Databricks lakehouse prototype for a utility business with customer and meter information split between ERP CSV and Operations JSON event feeds. The customer is the main unit of analysis. Business users can explore the customer book, identity state, profile completeness, service context, source history, and customer-level issues. Engineers and stewards retain pipeline, anomaly, AI incident, lineage, and controlled review evidence.

All included customer and operational records are synthetic. The account and meter counts describe this sample portfolio. The prototype does not contain billing amounts, revenue, outage impact, regulatory SLA performance, or real customer data, and it does not estimate those measures.

## Business outcomes in the prototype

- Establish one mastered utility account for matching ERP customer and Operations meter records.
- Show account volume, active status, normalized meter coverage, high-confidence links, review backlog, and protected updates.
- Search a customer directory by name, ERP customer ID, or meter ID; inspect a Customer 360 profile with identity comparison, service events, change history, issues, and source lineage.
- Score profile completeness transparently across customer name, meter ID, address, service type, and status.
- Break the account portfolio down by `RESIDENTIAL` and `COMMERCIAL` service type and lifecycle status.
- Connect source exceptions to account keys where possible; retain unlinked exceptions in the technical queue.
- Preserve source hashes and batch identifiers for account-level source-to-Gold traceability.
- Separate source-data defects from batch-volume changes, and make the evidence and recommended next action inspectable.

## Architecture

```mermaid
flowchart LR
  ERP[ERP CSV customer feed] --> B[Bronze immutable records + hashes + manifest audit]
  OPS[Operations JSON event feed] --> B
  B --> S[Silver validation, deduplication, late-arrival handling, quarantine]
  S --> M[Blocked entity matching + steward conflict queue]
  M --> G[Gold customer master + record lineage]
  S --> I[Anomaly + record risk scoring]
  G --> BI[Customer Intelligence Overview dashboard]
  I --> BI
  G --> APP[Utility360 customer and service operations app]
  I --> APP
  S --> APP
  AI[Evidence-grounded incident briefs] --> APP
  APP --> AUD[Append-only steward audit]
```

See [docs/architecture.md](docs/architecture.md) for layer responsibilities, control points, and Mermaid detail.

## Data size and sample design

The original `BATCH_001`–`BATCH_010` feed retains normal updates, duplicate deliveries, malformed values, late arrivals, schema evolution, and the controlled `BATCH_008` fault. `BATCH_011` adds 10,000 synthetic ERP rows and 10,000 matching Operations events. The verified Bronze total after the workflow was **20,086 rows** (10,043 per source); the verified Silver and Gold customer totals were **10,021**. The scale-up is deterministic and idempotent: existing batch files are validated and never overwritten.

## Repository map

| Path | Purpose |
| --- | --- |
| `00_run_all_pipeline.py` | Orchestrates setup, synthetic data, ingestion, quality, matching, Gold, ML, AI, and business views |
| `notebooks/01_ingestion/` | Synthetic ERP/Operations feeds, Bronze loading, and 20k-row scale batch |
| `notebooks/02_transformation/` | Silver validation, deduplication, quarantine, and late-arrival controls |
| `notebooks/03_master_data/` | Blocked cross-system matching and Gold account master/lineage |
| `notebooks/04_data_science/` | Explainable anomaly and exception-risk scoring with evaluation |
| `notebooks/06_ai/` | Evidence-grounded incident summaries with safe deterministic fallback |
| `sql/views.sql` | Business portfolio, segment, exception exposure, quality, and lineage views |
| `sql/dashboard_queries.sql` | Ready-to-use datasets for the managed AI/BI dashboard |
| `dashboards/utility360.lvdash.json` | Source-controlled Customer Intelligence Overview and technical investigation pages |
| `app/app.py` | Streamlit Customer Home, Directory, Customer 360, Issue Centre, risk/incident, and audit |
| `config/` | Source, quality, and matching configuration |
| `docs/` | Architecture, data definitions, walkthrough, and presentation source |

## Quick start

### Databricks workflow

1. Use the DE-065 workspace and Unity Catalog `lakshmanan_palaniappan`; keep all project tables under schema `mdm`.
2. Import or check out this repository in the workspace. Select serverless compute.
3. Run `00_run_all_pipeline.py` from top to bottom. The flow creates its catalog objects, uses immutable synthetic files, and runs the pipeline in dependency order. Re-running the scale batch validates `BATCH_011` and does not overwrite it.
4. Confirm the reconciliation rows pass, inspect the `BATCH_008` evidence and anomaly reasons, then inspect the `BATCH_011` counts.
5. Use the managed dashboard source `dashboards/utility360.lvdash.json` with the SQL datasets in `sql/dashboard_queries.sql`. The full Databricks dashboard publish workflow is documented in [START_HERE.md](START_HERE.md).
6. Open the Databricks App for the business portfolio and steward workflow, or run locally in synthetic demo mode:

   ```powershell
   pip install -r app/requirements.txt
   streamlit run app/app.py
   ```

   For local live mode, set `DATABRICKS_SERVER_HOSTNAME`, `DATABRICKS_HTTP_PATH`, and `DATABRICKS_TOKEN` in your local shell. Databricks Apps use the configured warehouse resource and SDK OAuth instead. Never commit credentials.

## Business metric definitions

| Measure | Definition |
| --- | --- |
| Utility accounts | Row count of `gold_customer_master` at its one-row-per-ERP-customer grain |
| Active service accounts | Gold rows where `golden_status` is `ACTIVE` |
| Meter coverage | Gold account rows with a non-empty normalized meter ID ÷ utility accounts |
| High-confidence link rate | Gold rows in `AUTO_MATCHED_HIGH_CONFIDENCE` ÷ utility accounts |
| Accounts pending review | Gold rows in `PENDING_STEWARD_REVIEW` |
| Trusted customer profiles | Verified or steward-approved Gold rows with all five required profile attributes present |
| Customers needing attention | Unique Gold profiles linked to risk exceptions, pending/unverified identity, protected update, or missing required profile attributes |
| Exception exposure | Source records and account IDs linked by source key; accounts can have multiple issue records |

Counts are snapshot values. The app and dashboard show source and publication freshness when available. No unsupported commercial KPI is inferred from this sample.

## Safety and controls

- Synthetic/sample data only; do not load production customer records into this hackathon prototype.
- Raw Bronze source evidence is preserved. Invalid and duplicate records are accounted for in Silver and reconciliation.
- Matching uses blocking keys before weighted comparison so the 10k-per-feed volume does not create a full Cartesian comparison.
- Steward choices are logged. Dry-run is the default; the sample action path does not alter or delete Bronze data.
- AI output is a proposed explanation and action grounded in saved evidence. A human verifies it before action.
- Approve/reject controls record steward intent in the audit log; they do not update Gold or rewrite source records automatically.

## Documentation

- [START_HERE.md](START_HERE.md) — setup, run, dashboard, and app steps
- [docs/architecture.md](docs/architecture.md) — system design and operational controls
- [docs/data_dictionary.md](docs/data_dictionary.md) — tables, views, grain, and business measures
- [docs/demo_scenarios.md](docs/demo_scenarios.md) — reproducible happy-path and controlled-fault walkthrough
- [docs/presentation.md](docs/presentation.md) — concise submission deck source
