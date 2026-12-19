# Utility360 — AI-Assisted Utilities Lakehouse & Entity Resolution MVP

End-to-end Databricks lakehouse prototype that standardises customer entities, resolves cross-system duplicates between ERP (CSV) and Operations (JSONL), detects anomalous batches with statistical + ML scoring, and generates evidence-grounded AI incident briefs with controlled steward approvals.

**Effort Mix:** Data Engineering (55%) | Data Science (15%) | Analytics & BI (15%) | Development (15%)  
**Unity Catalog:** `lakshmanan_palaniappan.mdm` | **Warehouse:** `lakshmanan_palaniappan` (serverless, 2X-Small)

## Project Structure

```text
utility360_ai_hackathon/
├── config/
│   ├── sources.yml               # Metadata-driven source definitions
│   ├── quality_rules.yml         # DQ rules & conservation assertions
│   └── matching_rules.yml        # Entity resolution weights & survivorship policy
├── sql/
│   ├── 00_setup.sql              # Catalog, schema & volume DDL
│   ├── tables.sql                # Governance & AI incident table DDL
│   ├── views.sql                 # Executive KPI & lineage views
│   └── dashboard_queries.sql     # Ready-to-paste Databricks AI/BI Dashboard queries
├── notebooks/
│   ├── 01_ingestion/
│   │   ├── 01_source_simulator.py          # Synthetic BATCH_001..010 + BATCH_008 fault
│   │   └── 02_bronze_ingestion.py          # Idempotent Bronze ingestion + audit
│   ├── 02_transformation/
│   │   └── 01_silver_transformation.py     # Validation, dedup, quarantine, late arrival
│   ├── 03_master_data/
│   │   ├── 01_entity_matching.py           # Weighted Levenshtein matching & conflict detection
│   │   └── 02_golden_customer_master.py    # Gold master, lineage & end-to-end reconciliation
│   ├── 04_data_science/
│   │   └── 01_anomaly_and_risk_scoring.py  # Z-score + IsolationForest + risk queue + eval
│   └── 06_ai/
│       └── 01_ai_incident_assistant.py     # system.ai.claude-haiku-5-5 incident briefs
├── app/
│   ├── app.py                    # Streamlit Operational Console (Live + Offline Demo Mode)
│   └── requirements.txt
├── tests/
│   ├── test_ingestion.py
│   ├── test_quality.py
│   └── test_matching.py
└── docs/
    ├── architecture.md           # Mermaid diagram & assumptions
    ├── data_dictionary.md
    └── demo_scenarios.md         # 4-minute demo recording script
```

## Quickstart (Databricks Reproduction Order)

1. Run `sql/00_setup.sql` (creates `mdm` schema and `raw_data` volume in `lakshmanan_palaniappan`).
2. Import this folder into your Databricks workspace.
3. Run notebooks in order:
   1. `notebooks/01_ingestion/01_source_simulator.py`
   2. `notebooks/01_ingestion/02_bronze_ingestion.py` *(re-run once to demonstrate idempotent `SKIPPED` behavior)*
   3. `notebooks/02_transformation/01_silver_transformation.py`
   4. `notebooks/03_master_data/01_entity_matching.py`
   5. `notebooks/03_master_data/02_golden_customer_master.py`
   6. `notebooks/04_data_science/01_anomaly_and_risk_scoring.py`
   7. `notebooks/06_ai/01_ai_incident_assistant.py`
4. Run `sql/views.sql` and paste queries from `sql/dashboard_queries.sql` into a Databricks AI/BI Dashboard.
5. Launch the operational console locally or as a Databricks App:
   ```bash
   pip install -r app/requirements.txt
   streamlit run app/app.py
   ```
   *(Set `DATABRICKS_SERVER_HOSTNAME`, `DATABRICKS_HTTP_PATH`, and `DATABRICKS_TOKEN` for live mode; omit them to run in offline schema-faithful demo mode.)*

## Local Unit Tests

```bash
pytest -v
```
