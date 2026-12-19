---
marp: true
paginate: true
theme: default
title: Utility360 | Customer Intelligence and Experience Portal
---

# Utility360
## Customer Intelligence and Experience Portal

**DE-065 · Data Engineering 55% · Data Science 15% · Analytics & BI 15% · Development 15%**<br>
Synthetic utility account and meter data · Unity Catalog `lakshmanan_palaniappan.mdm`

---

## The business problem

Utility customer accounts and meter evidence arrive through disconnected systems. Naming differences, duplicate deliveries, late events, malformed values, and schema changes make it difficult to tell whether the account book is reliable or which source records need attention.

**Business goal:** provide one traceable account view and show the operational data issues behind it, so teams can prioritize review with evidence.

---

## Customer Intelligence Overview

- Total and active customers, profiles needing attention, and trusted customer profiles
- Verified, under-review and unverified identity distribution
- Profile completeness by customer name, meter ID, address, service type, and status
- Residential/commercial service mix, multi-source identity links, and recent source updates
- Open issue rows and separately counted linked customer identities

The sample has no billing, revenue, outage, or SLA measures. Utility360 does not invent those impacts.

---

## Architecture and trust controls

```mermaid
flowchart LR
  ERP[ERP CSV] --> B[Immutable Bronze + hash + manifest]
  OPS[Operations JSONL] --> B
  B --> S[Silver: validation, dedup, quarantine, late arrivals]
  S --> M[Blocked matching + steward review]
  M --> G[Gold customer profile + source mapping and lineage]
  S --> DS[Anomaly and exception risk]
  G --> BI[Customer Intelligence Overview + Customer 360 app]
  DS --> AI[Evidence-grounded incident briefing]
  AI --> BI
  S --> AUD[Append-only audit]
```

---

## Scale and fault handling

- Original representative batches include schema evolution, duplicate/replayed records, late arrivals, and the controlled `BATCH_008` source fault.
- Idempotent `BATCH_011` adds 10,000 synthetic ERP CSV rows and 10,000 synthetic Operations JSON events.
- Verified run: 10,043 Bronze rows per source; 10,021 Gold accounts; conservation and key uniqueness checks pass.
- Candidate blocks by meter, normalized name, and address avoid an unrestricted all-pairs join.
- Invalid and duplicate records are retained with source evidence; actions default to dry-run.

---

## Risk and responsible AI

- Batch risk combines statistical z-score and IsolationForest features.
- Record risk ranks source exceptions and exposes its reason factors.
- Model evaluation uses the controlled fault labels; it is not a production accuracy claim.
- AI briefs summarize stored evidence, identify affected datasets, and propose a safe next action.
- Human stewards verify evidence. The AI does not rewrite or delete source data.

---

## Demo and next steps

1. Search a synthetic account in Customer Directory and open its Customer 360 profile.
2. Compare ERP and Operations attributes; inspect identity scores, event history, and lineage.
3. Review profile health, identity state, service segment, and linked issues.
4. Inspect `BATCH_008` fault evidence, anomaly reason, AI incident brief, and reconciliation.
5. Record a dry-run steward action and show its audit entry.

**Next for a production utility:** approved systems/data, real territory and service definitions, business-approved impact/SLA measures, role-governed access, and controlled remediation workflows.
