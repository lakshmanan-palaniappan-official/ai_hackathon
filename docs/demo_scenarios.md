# Utility360 | Customer Intelligence Journey (~5 minutes)

## Before recording

Run the workflow from `00_run_all_pipeline.py`. Confirm its final task status is successful. Check Bronze source counts, Gold account count, and all reconciliation checks. Confirm the app is in Live mode if connected, and that its displayed snapshot timestamp is after the latest Gold publication. The source-controlled dashboard should have refreshed datasets after publication. If the app shows Demo mode or a stale timestamp, label that clearly instead of presenting it as live data.

All examples below use synthetic records. No real account, customer harm, outage, SLA, or financial impact is implied.

## Walkthrough

### 1. Business context and value (30 seconds)

“This utility receives customer accounts in an ERP CSV feed and meter events in Operations JSON. Utility360 creates a trusted account view, identifies source issues before they are mistaken for customer impact, and shows account traceability and steward actions.”

### 2. Customer Intelligence Overview (60 seconds)

Open the dashboard's **Customer Intelligence Overview** page or the app's **Customer Home** tab.

- Explain total customers, active customers, customers needing attention, and trusted profiles from the current Gold snapshot.
- Show identity verification state and field completeness for name, meter, address, service type, and status.
- Explain that profile completeness tests presence, not accuracy; meter coverage does not mean network connectivity.
- Compare the `RESIDENTIAL` and `COMMERCIAL` service segments and available account status.
- Explain exception exposure as issue rows and separately linked account IDs; repeat issues do not equal unique customers.
- Point out that the sample has no billing or outage fields, so there is no revenue or customer-harm estimate.

### 3. Pipeline evidence and controlled fault (60 seconds)

Show Bronze counts and reconciliation; then filter to `BATCH_008`.

- ERP includes a malformed record with a blank meter and `UNKNOWN` status.
- Operations contains an invalid meter and a late event; duplicate deliveries are separately retained.
- Explain that the manifest and Bronze counts show whether it was a source-quality problem or a failed feed/dependency.
- Show quarantine, duplicate rows, feature counts, and `gold_reconciliation_summary`. Confirm raw source files and hashes remain traceable.

### 4. Scale and processing design (40 seconds)

Show `BATCH_011` manifest and count. It adds 10,000 synthetic records to each source format. The verified result was 10,043 rows per Bronze source and 10,021 current mastered accounts. Explain that exact meter/name/address candidate blocks bound the matching work before weighted score evaluation; the pipeline does not compare every ERP row with every Operations row.

### 5. Data-science and incident explanation (60 seconds)

Show `gold_batch_anomaly_scores` and `gold_model_evaluation`. Explain that the score combines statistical z-score with an IsolationForest feature and that record-risk prioritization combines visible source issue features. Show known-fault evaluation values, do not imply a general production accuracy guarantee. Open an AI incident brief and inspect its batch counts, affected datasets, evidence JSON, model/mode, and recommended safe next action. AI is advisory and does not resolve the issue automatically.

### 6. Customer 360 and controlled action (60 seconds)

- Search by customer name, ERP ID, or meter ID in **Customer Directory**; open the synthetic account in **Customer 360**.
- Compare ERP master attributes with Operations identity/event evidence. Inspect match components, source version history, and Bronze hashes.
- Open a related issue and inspect its source payload and reason code.
- Submit a dry-run steward action and show it in the session audit. Approval/rejection records reviewer intent; it does not change Gold until a separately authorized workflow is run.

## Evidence checklist for submission

- Successful Databricks workflow run and task status
- Bronze source counts and Gold mastered account count
- All reconciliation checks and uniqueness check
- `BATCH_008` invalid, duplicate, and late-arrival evidence
- `BATCH_011` manifest/count verification
- Anomaly features and model evaluation metrics
- AI brief with its cited evidence and safe next action
- Business dashboard and app showing the same post-run snapshot
- Account lineage and steward audit evidence

## Expected reviewer questions

**Why is the business dashboard not full of engineering layer names?** It leads with mastered utility accounts, active status, service segment, meter completeness, and linked exception exposure. A technical page still contains pipeline and quality evidence.

**Does meter coverage mean the meter is online?** No. The supplied data only confirms a normalized meter identifier on an account.

**Is this a real customer impact count?** No. These are synthetic sample accounts and source-record exceptions. The count of source records is separate from distinct linked account IDs.

**What makes matching scale?** Candidate blocking by stable meter/name/address keys precedes weighted similarity, avoiding an unrestricted cross join.

**Can the AI change customer records?** No. It generates a grounded incident summary and suggestion. The current app uses a dry-run default and audit log; source records remain unchanged.
