# Data Flow Documentation – AWS Databricks Lakehouse

## Overview

End-to-end data flow from a **credit card transaction CSV** landing in **S3** through
the Medallion layers to business-ready Gold tables in **Unity Catalog**, processed by
**Delta Live Tables (batch spark.read.csv)**.

---

## Source Data

**Dataset**: `credit_card_transactions.csv` – 1,296,675 rows, 23 analytics columns  
**Format**: CSV (header row, comma-delimited)  
**Location**: `s3://lakehouse-bronze-{env}/raw/credit_card_transactions/`  
**Arrival frequency**: Batch (daily drop at ~01:00 UTC)  
**Naming convention**: `credit_card_transactions_YYYYMMDD.csv`

| Field | Type | Description | PII |
|---|---|---|---|
| `trans_date_trans_time` | STRING | Transaction datetime (`yyyy-MM-dd HH:mm:ss`) | Indirect |
| `cc_num` | STRING | Primary Account Number (cardholder PK) | **YES – PCI-DSS** |
| `merchant` | STRING | Merchant name | No |
| `category` | STRING | Spend category (14 distinct values) | No |
| `amt` | DOUBLE | Transaction amount (USD) | No |
| `first` / `last` | STRING | Cardholder first/last name | **YES – GDPR** |
| `gender` | STRING | Cardholder gender (`M` / `F`) | Indirect |
| `street` / `city` / `state` / `zip` | STRING | Cardholder address | **YES – GDPR** |
| `lat` / `long` | DOUBLE | Cardholder precise geolocation | **YES – GDPR** |
| `city_pop` | LONG | Cardholder city population | No |
| `job` | STRING | Cardholder occupation | Indirect |
| `dob` | STRING | Date of birth (`yyyy-MM-dd`) | **YES – GDPR** |
| `trans_num` | STRING | Transaction UUID (transaction PK) | **YES – PCI-DSS** |
| `unix_time` | LONG | Epoch timestamp | Indirect |
| `merch_lat` / `merch_long` | DOUBLE | Merchant geolocation | No |
| `is_fraud` | INT | Fraud label: `0` = legitimate, `1` = fraud | No |
| `merch_zipcode` | STRING | Merchant ZIP code (nullable) | No |

**Dataset statistics**: 1,289,169 legitimate (99.42%) / 7,506 fraudulent (0.58%)  
**Categories**: entertainment, food_dining, gas_transport, grocery_net, grocery_pos,
health_fitness, home, kids_pets, misc_net, misc_pos, personal_care, shopping_net,
shopping_pos, travel

---

## Layer 1 – Bronze (Raw Ingestion)

**Pipeline**: `bronze_pipeline` → `databricks/src/bronze/ingest.py`  
**Target table**: `{catalog}.bronze_main.bronze_transactions`  
**Mode**: Batch (`spark.read.csv` with explicit schema)  
**Partitioning**: `year`, `month`

```
S3 Raw CSV Files  s3://lakehouse-bronze-{env}/raw/credit_card_transactions/
        │
        ▼  spark.read.csv (explicit schema)
┌─────────────────────────────────────────────┐
│  raw_transactions  (DLT batch table)        │
│                                              │
│  Read options:                               │
│    header     = true                         │
│    mode       = PERMISSIVE                   │
│    badRecordsPath = .../  _bad_records/      │
│                                              │
│  Added columns:                              │
│    _ingest_ts   (TIMESTAMP – audit)          │
│    _source_file (STRING – S3 file path)      │
│    year / month (partition columns)          │
│                                              │
│  Dropped:                                    │
│    "Unnamed: 0" (pandas row-index)           │
└─────────────────────────────────────────────┘
        │
        ▼  DLT Expectations (circuit breakers)
┌─────────────────────────────────────────────┐
│  bronze_transactions  (managed Delta table) │
│  Partitioned by: year, month                │
│                                              │
│  expect_or_drop: trans_num IS NOT NULL       │
│  expect_or_drop: cc_num IS NOT NULL          │
│  expect (warn):  amt >= 0                    │
│  expect (warn):  is_fraud IN (0, 1)          │
│  expect (warn):  gender IN ('M', 'F')        │
│  expect (warn):  category in valid set (14)  │
│                                              │
│  Normalisation applied:                      │
│    category  → LOWER + TRIM                  │
│    state     → UPPER + TRIM                  │
│    gender    → UPPER + TRIM                  │
└─────────────────────────────────────────────┘
        │
        ▼  Rows where trans_num IS NULL OR cc_num IS NULL
┌─────────────────────────────────────────────┐
│  bronze_transactions_quarantine             │
│  + _quarantine_reason = "missing_primary_key"│
│  + _quarantine_ts                            │
└─────────────────────────────────────────────┘
```

### Data Quality rules (Bronze)

| Expectation | Severity | Action |
|---|---|---|
| `trans_num IS NOT NULL` | Critical | Drop + quarantine |
| `cc_num IS NOT NULL` | Critical | Drop + quarantine |
| `amt >= 0` | Warning | Track in DLT event log |
| `is_fraud IN (0, 1)` | Warning | Track in DLT event log |
| `gender IN ('M', 'F')` | Warning | Track in DLT event log |
| `category IN (14 valid values)` | Warning | Track in DLT event log |

---

## Layer 2 – Silver (Cleanse & Transform)

**Pipeline**: `silver_pipeline` → `databricks/src/silver/transform.py`  
**Target table**: `{catalog}.silver_main.silver_transactions`  
**Partitioning**: `transaction_date`  
**CDC strategy**: SCD Type 1 via `APPLY CHANGES` (latest record wins per `trans_num`)

```
bronze_transactions (streaming via Delta read)
        │
        ▼  Enrichment view (all transforms before SCD merge)
┌──────────────────────────────────────────────────┐
│  silver_transactions_enriched_view               │
│                                                  │
│  Timestamp parsing:                              │
│    trans_date_trans_time → transaction_ts (TS)   │
│      format: "yyyy-MM-dd HH:mm:ss"               │
│    transaction_ts → transaction_date (DATE)      │
│    transaction_ts → transaction_hour (INT)       │
│    transaction_ts → day_of_week (INT)            │
│                                                  │
│  PII enrichment / reduction:                     │
│    first + last → cardholder_name (concat)       │
│    dob → age_years (floor(days/365.25))          │
│    first, last, street, zip, dob  → DROPPED      │
│                                                  │
│  Fraud flag:                                     │
│    is_fraud (INT) → is_fraud_flag (BOOLEAN)      │
│                                                  │
│  Amount (all USD – no FX conversion):            │
│    amount_usd = amt (passthrough)                │
│    is_high_value = (amt >= 500)                  │
│                                                  │
│  Geo distance (Haversine formula):               │
│    distance_km = great-circle km between         │
│      (lat, long) and (merch_lat, merch_long)     │
│                                                  │
│  Normalisation:                                  │
│    category → LOWER + TRIM                       │
│    state    → UPPER + TRIM                       │
│    gender   → UPPER + TRIM                       │
│                                                  │
│  expect_or_drop: trans_num IS NOT NULL           │
│  expect_or_drop: amt > 0                         │
└──────────────────────────────────────────────────┘
        │
        ▼  APPLY CHANGES (SCD Type 1)
┌─────────────────────────────────────────────┐
│  silver_transactions                        │
│  Partitioned by: transaction_date           │
│  Key: trans_num                             │
│  Sequence: transaction_ts (latest wins)     │
│                                             │
│  Column mask applied at query time:         │
│    cc_num          → ************XXXX (non-DE)
│    cardholder_name → *** ***        (non-DE)│
└─────────────────────────────────────────────┘
```

---

## Layer 3 – Gold (Business Aggregations)

**Pipeline**: `gold_pipeline` → `databricks/src/gold/aggregate.py`  
**Target tables**: `{catalog}.gold_main.*`  
**Mode**: Batch (full recompute on each run – safe for SCD Type 1 upstream)

### Gold Table 1 – `daily_fraud_summary`

**Granularity**: per `report_date` × `category` × `state`

```
silver_transactions (all rows)
        │
        ▼  GROUP BY transaction_date, category, state
┌──────────────────────────────────────┐
│  daily_fraud_summary                 │
│  report_date         (partition col) │
│  total_transactions                  │
│  fraud_transactions                  │
│  fraud_rate_pct  = fraud/total × 100 │
│  total_transaction_volume_usd        │
│  legitimate_revenue_usd              │
│  avg_ticket_usd                      │
│  max_transaction_usd                 │
│  unique_cardholders                  │
│  unique_merchants                    │
│  high_value_count                    │
│  _gold_ts                            │
└──────────────────────────────────────┘
```

### Gold Table 2 – `cardholder_360`

**Granularity**: per `cc_num`

```
silver_transactions (all rows)
        │
        ▼  GROUP BY cc_num
┌──────────────────────────────────────┐
│  cardholder_360                      │
│  cc_num          (masked non-DE)     │
│  total_transactions                  │
│  total_spend_usd                     │
│  avg_spend_usd                       │
│  fraud_count                         │
│  fraud_rate_pct                      │
│  last / first transaction_date       │
│  unique_merchants_visited            │
│  avg_distance_km                     │
│  gender / home_state                 │
│  favourite_category  (window rank)   │
│  days_since_last_transaction         │
│  risk_segment   (High/Medium/Low)    │  ← based on fraud_count
│  customer_segment (VIP/Regular/Occ.) │  ← based on total_spend_usd
│  _gold_ts                            │
└──────────────────────────────────────┘
```

**Segment thresholds**:

| Segment | Condition |
|---|---|
| risk: High Risk | `fraud_count >= 3` |
| risk: Medium Risk | `fraud_count >= 1` |
| risk: Low Risk | `fraud_count = 0` |
| value: VIP | `total_spend_usd >= $10,000` |
| value: Regular | `total_spend_usd >= $2,000` |
| value: Occasional | `total_spend_usd < $2,000` |

### Gold Table 3 – `merchant_performance`

**Granularity**: per `merchant` × `category`

```
silver_transactions (all rows)
        │
        ▼  GROUP BY merchant, category
┌──────────────────────────────────────┐
│  merchant_performance                │
│  merchant                            │
│  category                            │
│  total_transactions                  │
│  gross_revenue_usd                   │
│  fraudulent_volume_usd               │
│  net_revenue_usd = gross - fraud     │
│  unique_customers                    │
│  avg_transaction_usd                 │
│  max_transaction_usd                 │
│  fraud_transactions                  │
│  fraud_rate_pct                      │
│  _gold_ts                            │
└──────────────────────────────────────┘
```

---

## Pipeline Orchestration

```
main_lakehouse_workflow (Databricks Job)
│
├── Task: run_bronze  ──▶  Bronze DLT Pipeline (spark.read.csv from S3)
│         (no dependency)
│
├── Task: run_silver  ──▶  Silver DLT Pipeline (reads Bronze stream, SCD Type 1 on trans_num)
│         depends_on: run_bronze
│
└── Task: run_gold    ──▶  Gold DLT Pipeline (batch aggregations)
          depends_on: run_silver
```

**Schedule**: Daily at 02:00 UTC  
**Max concurrent runs**: 1  
**Failure alert**: `data-engineering-alerts@company.com`

---

## Data Lineage Summary

```
S3 s3://lakehouse-bronze-{env}/raw/credit_card_transactions/
  └─▶ raw_transactions                    (Bronze batch view – 24 cols)
        └─▶ bronze_transactions            (Bronze managed table – DQ enforced, partitioned year/month)
              └─▶ bronze_transactions_quarantine  (dead-letter – null trans_num or cc_num)
              └─▶ silver_transactions             (SCD Type 1 on trans_num, PII reduced)
                    └─▶ daily_fraud_summary        (Gold – daily fraud KPIs by category/state)
                    └─▶ cardholder_360             (Gold – per-PAN lifetime value + risk segment)
                    └─▶ merchant_performance       (Gold – per-merchant fraud rate + revenue)
```
