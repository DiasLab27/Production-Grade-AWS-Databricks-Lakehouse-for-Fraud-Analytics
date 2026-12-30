# Data Classification & PII Policy – AWS Databricks Lakehouse

## Overview

This document defines data classification levels and PII handling policies for the
**credit card transaction** dataset processed by the AWS Databricks Lakehouse Platform.
All tags are enforced via **Unity Catalog column tags**, **AWS IAM**, and
**row/column-level security** (column masking functions).

Dataset: `credit_card_transactions.csv` — 1.3M rows, US transactions 2019–2020,
24 source columns, `is_fraud` binary label (0.58% fraud rate).

---

## Classification Levels

| Level | Label | Description | Example |
|---|---|---|---|
| 1 | `PUBLIC` | Non-sensitive, shareable | Daily fraud rate by category |
| 2 | `INTERNAL` | Internal use only | Transaction counts by state |
| 3 | `CONFIDENTIAL` | Business-sensitive | Merchant revenue, fraud volumes |
| 4 | `RESTRICTED` | PII / regulated data – explicit grant required | cc_num, cardholder name, DOB |

---

## Column-Level Classification

### Bronze – `bronze_transactions`

| Column | Classification | PII | Regulation | Notes |
|---|---|---|---|---|
| `trans_num` | RESTRICTED | Yes | PCI-DSS | Transaction reference – linkable to individual |
| `cc_num` | RESTRICTED | Yes | PCI-DSS / GDPR / CCPA | Primary Account Number (PAN) – must be masked |
| `merchant` | CONFIDENTIAL | No | – | Merchant name |
| `category` | INTERNAL | No | – | Spend category (14 distinct values) |
| `amt` | CONFIDENTIAL | No | PCI-DSS | Transaction amount (USD) |
| `first` | RESTRICTED | Yes | GDPR / CCPA | Cardholder first name |
| `last` | RESTRICTED | Yes | GDPR / CCPA | Cardholder last name |
| `gender` | CONFIDENTIAL | Indirect | – | Quasi-identifier |
| `street` | RESTRICTED | Yes | GDPR / CCPA | Home address |
| `city` | CONFIDENTIAL | Indirect | – | City-level location |
| `state` | INTERNAL | No | – | US state (2-letter code) |
| `zip` | RESTRICTED | Yes | GDPR / CCPA | ZIP code – highly identifying |
| `lat` / `long` | RESTRICTED | Yes | GDPR | Cardholder precise geolocation |
| `city_pop` | PUBLIC | No | – | City population |
| `job` | CONFIDENTIAL | Indirect | GDPR | Occupation |
| `dob` | RESTRICTED | Yes | GDPR / CCPA | Date of birth |
| `unix_time` | CONFIDENTIAL | Indirect | GDPR | Epoch timestamp |
| `merch_lat` / `merch_long` | CONFIDENTIAL | No | – | Merchant geolocation |
| `is_fraud` | CONFIDENTIAL | No | – | Fraud label (0/1) |
| `merch_zipcode` | CONFIDENTIAL | No | – | Merchant ZIP (nullable) |
| `_ingest_ts` | INTERNAL | No | – | Audit column |
| `_source_file` | INTERNAL | No | – | S3 path |
| `_rescued_data` | RESTRICTED | Potential | – | May contain unknown PII from Auto Loader schema evolution |

### Silver – `silver_transactions`

Raw PII columns (`first`, `last`, `street`, `zip`, `dob`) are **dropped** during
Silver transformation. Retained and derived columns:

| Column | Classification | PII | Notes |
|---|---|---|---|
| `trans_num` | RESTRICTED | Yes | Kept as SCD key; masked for non-DE |
| `cc_num` | RESTRICTED | Yes | **Column mask applied** – non-DE sees `************XXXX` |
| `cardholder_name` | RESTRICTED | Yes | Derived from `first + last`; **column mask applied** for non-analysts |
| `age_years` | CONFIDENTIAL | Indirect | Derived from DOB – less identifying than raw DOB |
| `gender` | CONFIDENTIAL | Indirect | |
| `city` | CONFIDENTIAL | Indirect | City-level only (ZIP/street removed) |
| `state` | INTERNAL | No | |
| `lat` / `long` | RESTRICTED | Yes | Original cardholder coordinates retained for `distance_km` derivation |
| `distance_km` | CONFIDENTIAL | No | Derived haversine distance – not directly identifying |
| `merch_lat` / `merch_long` | CONFIDENTIAL | No | |
| `amount_usd` | CONFIDENTIAL | No | Same as `amt`, renamed for clarity |
| `is_fraud` / `is_fraud_flag` | CONFIDENTIAL | No | |
| `is_high_value` | CONFIDENTIAL | No | Derived flag (amt ≥ $500) |
| `transaction_ts` | CONFIDENTIAL | Indirect | Parsed timestamp |
| `transaction_date` | CONFIDENTIAL | Indirect | Date-level, less granular |
| `transaction_hour` | INTERNAL | No | |
| `day_of_week` | PUBLIC | No | Fully anonymised |

### Gold – `daily_fraud_summary`

| Column | Classification | Notes |
|---|---|---|
| `report_date` | PUBLIC | |
| `total_transactions` | INTERNAL | Aggregate count |
| `fraud_transactions` | CONFIDENTIAL | |
| `fraud_rate_pct` | CONFIDENTIAL | Core KPI |
| `total_transaction_volume_usd` | CONFIDENTIAL | Aggregated – no PII |
| `legitimate_revenue_usd` | CONFIDENTIAL | |
| `unique_cardholders` | INTERNAL | Count only |
| `unique_merchants` | INTERNAL | Count only |

### Gold – `cardholder_360`

| Column | Classification | PII | Notes |
|---|---|---|---|
| `card_token` | CONFIDENTIAL | Indirect | Keyed hash of the card number. The key is in the secret scope, never in the code |
| `total_spend_usd` | CONFIDENTIAL | No | |
| `fraud_count` | CONFIDENTIAL | No | |
| `fraud_rate_pct` | CONFIDENTIAL | No | |
| `risk_segment` | INTERNAL | No | High / Medium / Low Risk |
| `customer_segment` | INTERNAL | No | VIP / Regular / Occasional |
| `favourite_category` | INTERNAL | No | Derived |
| `avg_distance_km` | CONFIDENTIAL | No | Derived |
| `days_since_last_transaction` | INTERNAL | No | |

### Gold – `merchant_performance`

| Column | Classification | Notes |
|---|---|---|
| `merchant` | CONFIDENTIAL | Merchant name |
| `gross_revenue_usd` | CONFIDENTIAL | |
| `net_revenue_usd` | CONFIDENTIAL | |
| `fraudulent_volume_usd` | CONFIDENTIAL | |
| `fraud_rate_pct` | CONFIDENTIAL | |
| `unique_customers` | INTERNAL | Count only |

---

## Access Control Matrix

| Databricks Group | Bronze | Silver | Gold | Audit |
|---|---|---|---|---|
| `data-engineering` | Read + Write | Read + Write (unmasked) | Read + Write | Read |
| `data-analysts` | No access | Read (cc_num masked, name masked) | Read | No access |
| `data-scientists` | No access | Read (cc_num masked) | Read | No access |
| `bi-team` | No access | No access | Read | No access |

---

## Auto Loader – `_rescued_data` Policy

Auto Loader places fields that don't match the declared schema into `_rescued_data`
(a JSON blob). This column **may contain PII** if the source adds new personal fields.

**Policy**:
- `_rescued_data` is classified **RESTRICTED** until schema evolution is reviewed by DE
- When new fields appear in `_rescued_data`, raise a schema review ticket
- After review, add safe fields to `RAW_SCHEMA` and PII fields to the masking list
- Monitor via `audit.autoloader_schema_evolution` table

---

## PII Handling Guidelines

### PCI-DSS Compliance for Credit Card Data
- `cc_num` (Primary Account Number) must **never** appear in logs, error messages, or dashboards
- Apply column masking showing only the last 4 digits (`************XXXX`)
- All storage uses **AES-256 encryption at rest** (S3 default)
- Enable **Customer-Managed Keys (CMK)** via AWS Secrets Manager / AWS KMS for strict PCI-DSS Level 1

### Data Retention
| Layer | Retention | Notes |
|---|---|---|
| Bronze (S3 raw CSV files) | 7 years | Cool tier after 90 days, Archive tier after 365 days (PCI-DSS requirement) |
| Silver tables | 5 years rolling | PCI-DSS financial transaction history |
| Gold tables | Indefinite | Aggregated – no raw PAN data |

### Right to Erasure (GDPR Article 17 / CCPA)
1. Identify `cc_num` in `silver_main.silver_transactions`
2. `DELETE FROM silver_main.silver_transactions WHERE cc_num = '<num>'`
3. Delete source CSV partitions from S3: `aws s3 rm ...`
4. Trigger full Gold pipeline refresh
5. Log deletion in `audit.gdpr_erasure_log`

### Column Masking (Unity Catalog)
Two masks protect Silver, `cc_num` and `cardholder_name`: see [grants.sql](grants.sql).
Gold needs none, because it holds no card number and no name.

### Card token
- `card_token = SHA-256(key : card number)`. Same card, same token, so indicators stay comparable
- Without the key, a hash of a card number can be guessed by trying every number. The pipeline stops if the key is missing or short
- Only the pipeline identity and engineers can read the key. Changing it changes every token

---

## Regulatory Scope

| Regulation | Applicable Tables | Key Requirements |
|---|---|---|
| **PCI-DSS** | Bronze, Silver | PAN masking, encryption at rest + transit, access logs, no PAN in Gold |
| **GDPR** | Bronze, Silver | Right to erasure, data minimisation, DPA consent, EU data residency |
| **CCPA** | Bronze, Silver | Opt-out rights, disclosure, consumer data request handling |
| **SOX** | Gold | Financial data integrity, audit trail for revenue and fraud figures |

### AWS Compliance Notes
- All resources deployed to `us-east-1` or `eu-west-1` depending on data residency requirements
- S3 uses **AES-256 encryption at rest** (AWS-managed key (SSE-S3) by default)
- Enable **Customer-Managed Keys (CMK)** via AWS Secrets Manager / AWS KMS for PCI-DSS Level 1 compliance
- Enable **AWS CloudTrail + S3 Access Logs** on S3 and Databricks for full audit trail
- Use **AWS VPC Endpoints** to restrict S3 access to the Databricks VPC only
