# Architecture Decision Records (ADRs) – AWS Databricks Lakehouse

This document captures the key architectural decisions made for the AWS Databricks
Lakehouse Platform, including the context, options considered, and rationale.

---

## ADR-001 – Medallion Architecture (Bronze / Silver / Gold)

**Date**: 2024-01-15  
**Status**: Accepted

### Context
We need a scalable, maintainable data organisation pattern that separates concerns
between raw ingestion, cleansing, and business-level aggregation of credit card
transaction data.

### Decision
Implement the **Medallion (multi-hop) architecture** with three layers:
- **Bronze**: Raw CSV as-is from S3 (immutable, with quarantine)
- **Silver**: Cleaned, PII-reduced, enriched data (SCD Type 1)
- **Gold**: Business-aggregated, query-optimised fraud analytics tables

### Alternatives Considered
| Alternative | Rejected Reason |
|---|---|
| Single flat layer | No separation of concerns; hard to debug quality issues |
| Two layers (Raw + Curated) | Loses the intermediate Silver which is valuable for ML feature stores and ad-hoc analysis |
| Lambda Architecture (batch + stream) | Over-engineered for the current batch-only use case |

### Consequences
- Clear audit trail: bad data stays in Bronze quarantine, never silently dropped
- Analysts can query Silver directly if they need un-aggregated data
- Gold tables rebuild on every run – acceptable latency given daily batch schedule

---

## ADR-002 – Delta Live Tables (DLT) over Manual Spark Jobs

**Date**: 2024-01-15  
**Status**: Accepted

### Context
Pipeline code needs to be maintainable, observable, and enforce data quality without
bespoke instrumentation across 1.3M rows of credit card transactions.

### Decision
Use **Delta Live Tables (DLT)** for all ETL pipelines.

### Alternatives Considered
| Alternative | Rejected Reason |
|---|---|
| Manual PySpark jobs (Databricks Workflows) | Requires custom DQ logic, error handling, and retry management |
| Apache Airflow + Spark | Additional infra overhead; Databricks-native tooling preferred |
| dbt + Spark | dbt is strong for SQL transformations but not native to DLT streaming |

### Consequences
- Built-in `@dlt.expect` eliminates the need for a custom DQ framework
- DLT event log provides automatic lineage and observability
- `APPLY CHANGES` simplifies CDC/SCD Type 1 merge logic keyed on `trans_num`
- Locked into Databricks Premium/Advanced tier (cost trade-off accepted)

---

## ADR-003 – Databricks Asset Bundles (DABs) for Deployment

**Date**: 2024-01-20  
**Status**: Accepted

### Context
All clusters, pipelines, and jobs must be defined as code and deployable via CI/CD
across dev, staging, and prod environments.

### Decision
Use **Databricks Asset Bundles (DABs)** with a single `bundle.yml` per target environment.

### Alternatives Considered
| Alternative | Rejected Reason |
|---|---|
| Databricks Terraform provider only | Does not natively handle DLT pipeline code deployment |
| Databricks REST API scripts | Brittle; hard to maintain across environments |
| dbx (legacy CLI tool) | Deprecated in favour of DABs |

### Consequences
- Single `databricks bundle deploy -t dev` command deploys everything
- Variables (`${var.*}`) enable environment-specific configuration without code duplication
- `bundle.yml` becomes the source of truth for all Databricks resources

---

## ADR-004 – Terraform for AWS Infrastructure

**Date**: 2024-01-20  
**Status**: Accepted

### Context
AWS resources (S3, IAM, VPC, MWS workspace) must be reproducible and version-controlled.

### Decision
Use **Terraform** with modular structure: one module per AWS concern (S3, IAM, Workspace,
Unity Catalog).

### Alternatives Considered
| Alternative | Rejected Reason |
|---|---|
| AWS CloudFormation | Less expressive; poorer Databricks provider ecosystem |
| AWS CDK | Good option but team expertise is in Terraform |
| Manual AWS Console | Not reproducible; error-prone |
| Pulumi | Valid but adds another language/runtime |

### Consequences
- Remote state in S3 + DynamoDB locking prevents concurrent apply conflicts
- Per-environment `envs/dev|staging|prod` directories enable isolated state
- Modules are reusable across environments with different variable inputs

---

## ADR-005 – Unity Catalog for Governance

**Date**: 2024-01-22  
**Status**: Accepted

### Context
Data access must be governed centrally with fine-grained RBAC, lineage, and audit
logging. Credit card PAN data (`cc_num`) requires PCI-DSS column masking.

### Decision
Use **Unity Catalog** as the single metastore for all data assets.

### Alternatives Considered
| Alternative | Rejected Reason |
|---|---|
| Hive Metastore (legacy) | Per-workspace; no cross-workspace sharing; no column/row security |
| Apache Ranger | External system; adds operational complexity |
| No governance layer | Unacceptable for a production platform handling PCI-DSS card data |

### Consequences
- All schemas and tables are discoverable from a single catalog
- Column masks on `cc_num` enforce PCI-DSS PAN display rules at query time
- Unity Catalog lineage tracks data movement from Bronze to Gold automatically

---

## ADR-006 – SCD Type 1 (Overwrite) for Silver Deduplication

**Date**: 2024-01-25  
**Status**: Accepted

### Context
Upstream source systems occasionally resend corrected versions of transactions. Silver
must reflect the latest state per `trans_num` (the transaction primary key from the CSV).

### Decision
Use **SCD Type 1** (latest value overwrites) via DLT `APPLY CHANGES`, keyed on
`trans_num`, sequenced by `transaction_ts` (parsed from `trans_date_trans_time`).

### Alternatives Considered
| Alternative | Rejected Reason |
|---|---|
| SCD Type 2 (history) | Would triple table size; historical corrections not a business requirement |
| Append-only with dedup at query time | Expensive for BI queries; poor performance |
| Manual merge logic | Error-prone; DLT's `APPLY CHANGES` is the correct abstraction |

### Consequences
- Silver always contains exactly one row per `trans_num`
- If the same `trans_num` appears in multiple CSV drops (correction scenario), the latest wins
- Historical "correction" records are lost (acceptable per business sign-off)
- If SCD Type 2 history is needed in future, change `stored_as_scd_type=1` to `stored_as_scd_type=2`

---

## ADR-007 – Batch (Non-Continuous) DLT Pipelines

**Date**: 2024-01-25  
**Status**: Accepted

### Context
Source CSV data arrives once per day. Continuous streaming would incur unnecessary
cluster-hours cost.

### Decision
Configure all DLT pipelines as **batch** (`continuous: false`).

### Alternatives Considered
| Alternative | Rejected Reason |
|---|---|
| Continuous DLT (triggered mode) | Higher cost; not justified by daily batch SLA |
| Structured Streaming (manual) | Loses DLT observability and expectations |
| Auto Loader continuous | Valid future state – noted as a future enhancement |

### Consequences
- Clusters spin up only during the scheduled run window (~02:00–04:00 UTC)
- Cost is significantly lower than always-on streaming
- Latency is acceptable: data is available by 04:00 UTC for morning business reporting

---

## ADR-008 – No FX Conversion in Silver (All Amounts are USD)

**Date**: 2024-01-28  
**Status**: Accepted

### Context
The `credit_card_transactions.csv` dataset contains only US-based transactions. All
`amt` values are already denominated in **USD**. The original toy-example design included
an FX conversion step (USD → base); this is no longer applicable.

### Decision
**Remove FX conversion from the Silver layer.** `amount_usd` is a direct passthrough
of `amt`. No `currency` column exists in the source.

### Consequences
- Silver is simpler: no currency column, no FX rate table dependency
- `amount_usd = amt` (rename only; retained for schema consistency)
- `is_high_value = (amt >= $500)` threshold reflects typical US credit card fraud patterns
- If the source is extended to international transactions, re-introduce FX conversion at Silver

---

## ADR-009 – Haversine Distance as Fraud Signal Feature

**Date**: 2024-01-28  
**Status**: Accepted

### Context
The dataset contains both cardholder geolocation (`lat`, `long`) and merchant
geolocation (`merch_lat`, `merch_long`). Geographic distance is a well-known fraud
proxy feature.

### Decision
Compute **`distance_km`** in the Silver layer using the Haversine formula implemented
natively in PySpark (`F.sin`, `F.cos`, `F.asin`, `F.sqrt`) – no UDF.

### Consequences
- `distance_km` is available in Silver for ML feature stores and BI dashboards
- Computation is vectorised via Catalyst – no Python serialisation overhead
- Cardholder raw coordinates are **retained in Silver** (RESTRICTED classification)

---

## ADR-010 – PII Reduction Strategy in Silver

**Date**: 2024-01-28  
**Status**: Accepted

### Context
The source CSV contains multiple high-risk PII fields: `first`, `last`, `street`, `zip`,
`dob`. These must not flow into Gold tables or be accessible to analysts without controls.

### Decision
Apply a **PII reduction** pattern in Silver:
1. Drop `first`, `last`, `street`, `zip` – replaced by `cardholder_name = first + last`
2. Drop `dob` – replaced by `age_years = floor(days_since_dob / 365.25)`
3. Retain `cc_num` as the cardholder key but apply a **Unity Catalog column mask** (`************XXXX`)
4. Apply a column mask on `cardholder_name` for non-analyst roles

### Consequences
- Gold tables contain no raw PII (no exact name, address, DOB, or full PAN)
- Analysts can query Silver with masked identifiers
- GDPR / CCPA right-to-erasure executed by deleting rows matching `cc_num` in Silver and re-triggering Gold
