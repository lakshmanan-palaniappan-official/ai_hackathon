# Utility360 | Architecture and operating model

## Purpose and audience

Utility360 is a customer intelligence and experience portal for a synthetic utility customer book. The customer is the primary unit of analysis. Business users can find a customer, check identity and profile completeness, compare source attributes, view service evidence and history, investigate linked exceptions, and record a controlled review action. Engineers retain pipeline, quality, reconciliation, and source-provenance views.

The implementation follows the DE-065 scope: two source formats, explicit Bronze/Silver/Gold responsibilities, incremental and idempotent ingestion, data-quality reconciliation, statistical/ML risk signals, evidence-grounded AI incident summaries, and a human controlled action path. All provided customer, meter, and event details are synthetic.

## Logical architecture

```mermaid
flowchart LR
  subgraph Feed[Source feeds and manifests]
    ERP[ERP customer CSV<br/>BATCH_001–011]
    OPS[Operations meter events JSONL<br/>BATCH_001–011]
    MAN[Manifest: counts, scenario, schema version]
  end
  subgraph B[Bronze | immutable evidence]
    BE[bronze_erp_customers<br/>raw attributes + hash + source path]
    BO[bronze_ops_events<br/>raw events + hash + source path]
    BA[bronze_ingestion_audit<br/>expected vs observed]
  end
  subgraph S[Silver | trusted and reviewable]
    CE[Current and historical ERP accounts]
    OE[Validated, current Operations meter state]
    Q[Quarantine + duplicate delivery records]
    MT[Blocked match candidates + conflicts]
    AU[Append-only steward audit]
  end
  subgraph G[Gold | business-facing account product]
    GM[gold_customer_master<br/>one row per ERP account]
    LN[gold_record_lineage<br/>account → source evidence]
    RC[reconciliation checks]
    BI[utility portfolio, service mix,<br/>exception exposure views]
  end
  subgraph Intel[Intelligence and action support]
    AN[Statistical z-score + IsolationForest]
    RS[Record risk score + priority]
    AI[Evidence-grounded incident brief<br/>with deterministic fallback]
  end
  DASH[AI/BI dashboard<br/>Customer Intelligence Overview]
  APP[Streamlit Utility360 portal<br/>directory + Customer 360 + steward workbench]
  ERP --> BE
  OPS --> BO
  MAN --> BA
  BE --> CE
  BE --> Q
  BO --> OE
  BO --> Q
  CE --> MT
  OE --> MT
  MT --> GM
  CE --> GM
  OE --> GM
  GM --> LN
  GM --> RC
  GM --> BI
  Q --> AN
  MT --> RS
  Q --> RS
  AN --> AI
  RS --> AI
  GM --> DASH
  BI --> DASH
  RC --> DASH
  AN --> DASH
  BI --> APP
  LN --> APP
  Q --> APP
  RS --> APP
  AI --> APP
  APP --> AU
```

## Data contracts by layer

### Source and Bronze

- ERP arrives as CSV customer versions; Operations arrives as JSONL meter/account events. A JSON manifest records source file, batch, schema version, expected records, and scenario.
- `BATCH_001`–`BATCH_010` cover initial load, updates, duplicate deliveries, late events, malformed values, schema evolution, and `BATCH_008`'s controlled fault. `service_type` evolves into the feed after its initial version.
- `BATCH_011` adds an immutable, deterministic 10,000-row ERP CSV and 10,000-row Operations JSONL workload. It does not rewrite prior batch files.
- Bronze retains raw columns, source paths, batch IDs, ingest timestamps, and hashes. Manifest-count validation, repeat-safe ingestion, and audit statuses distinguish retry/replay from changed source input.

### Silver

- Normalize account IDs, names, meters, status, and timestamps before matching.
- Deduplicate by source business keys while preserving duplicate deliveries as evidence.
- Quarantine malformed/invalid rows with original payload and reason codes. Detect late events without silently discarding them.
- Generate entity candidates using exact meter, normalized name, and normalized address blocks; union and deduplicate candidates, then apply weighted scoring. This bounds comparisons at scale and keeps decisions explainable.
- Hold ambiguous and conflicting links for steward review. Survivorship favors ERP customer master attributes and Operations' latest event telemetry.

### Gold and intelligence

- `gold_customer_master` is the business-facing one-row-per-ERP-account master, with status, service segment, normalized meter, match score, decision state, source references, and publication timestamp.
- Gold lineage ties each mastered account to ERP and Operations batch/event/source paths and Bronze hashes.
- Reconciliation tests source conservation and Gold key uniqueness. Statistical z-score plus IsolationForest features flag suspicious batches; exception risk ranks individual source records. Known injected faults provide a small validation label for precision/recall/F1 reporting.
- AI incident briefs summarize stored batch/risk evidence and recommend non-destructive next steps. The saved evidence is inspectable. A deterministic fallback is used when a model call is unavailable.

## Consumer experience

### Customer intelligence dashboard

The first page is a stratified customer snapshot: total and active customers, customers needing attention, trusted profiles, multi-source identities, and recent source updates. The attention KPI counts each customer once when a linked risk exception or profile/identity issue exists. Customer identity state (verified/under-review/unverified) is separate from active/inactive service status. Attribute completeness charts expose their component fields. A compact customer-issue table distinguishes affected source-record count from linked Gold account count. The remaining dashboard pages expose pipeline quality/reconciliation, anomaly batches, incident queue, AI briefs, and lineage.

Measures have a defined grain and source. The model has no billing amounts, revenue, outages, or contracted response targets, so the dashboard deliberately does not invent financial impact, customer harm, or SLA attainment.

### Utility360 app

The Streamlit app uses the Databricks SQL warehouse for live mode and deterministic synthetic fixtures for offline demo mode. Navigation mirrors the customer journey: home, searchable directory, customer 360, issue centre, risk/incident intelligence, and data operations/audit. The directory supports name, ERP ID, and meter ID search and limits live results to 100 records. Customer 360 compares the Gold ERP-authoritative profile with Operations identity/event evidence, shows historical ERP versions, and exposes source-to-Gold lineage.

The app supports reviewing and logging proposed actions. Dry-run is the default and raw source data is not mutated. An approval/rejection choice in this prototype records steward intent only; it does not rebuild Gold or resolve source records. Persisted steward audit writes are append-only. Any future mutating remediation should require a separate authorized workflow and explicit approval.

## Reliability and operational controls

| Control | Implementation |
| --- | --- |
| Retry safety | Immutable batch IDs, manifest counts, repeat-safe ingestion, duplicate separation |
| Source integrity | Bronze hashes, source paths, batch/event IDs, raw payload retention |
| Schema evolution | `service_type` source evolution; Bronze schema merge and optional Silver handling |
| Data quality | Required IDs/meters/status/timestamps, uniqueness, late-arrival, conservation, Gold uniqueness |
| Matching scale | Candidate blocking before weighted string similarity; no unrestricted ERP × Operations join |
| Transparency | Score components, anomaly features, issue reasons, model-evaluation rows, AI evidence JSON |
| Human control | Review queue, default dry-run, append-only audit, no silent delete/update |
| Data safety | Synthetic records only, scoped to `lakshmanan_palaniappan.mdm` |

## Business definitions and assumptions

- A customer is one current ERP customer record represented in Gold.
- An active account is a Gold account with normalized status `ACTIVE`.
- Meter coverage is the count of mastered accounts with a normalized meter divided by all mastered accounts.
- A high-confidence link is a Gold row with `AUTO_MATCHED_HIGH_CONFIDENCE`. An exception record count and linked-account count are separate; the same account may have multiple source issues.
- A trusted profile is a Gold row with a high-confidence or steward-approved identity and all five required profile attributes present (customer name, meter ID, address, service type, status). Completeness only tests presence; it does not prove correctness.
- Customer identity distribution is `VERIFIED` for high-confidence or steward-approved rows, `UNDER_REVIEW` for pending review, and `UNVERIFIED` for remaining statuses.
- The provided generator creates synthetic service types (`RESIDENTIAL`, `COMMERCIAL`) and address sectors. These are sample segmentation labels, not real territories or customer locations.
- ERP is authoritative for customer name, account status, meter, and address. Operations supplies the latest meter/event evidence. Service type uses the first available ERP/Operations value.
- BATCH_008 is a controlled source-data fault, not a live incident. A dashboard risk alert alone does not establish customer harm.

## Scope boundaries

This is a hackathon minimum viable platform. It is not a billing/CRM replacement, a regulatory reporting system, a dispatch or outage-management platform, or a validated production customer-impact model. Integrating genuine utility systems would require approved data, identity/governance review, service-level definitions, and production-quality operational ownership.
