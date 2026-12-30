# AWS Databricks Lakehouse for Fraud Analytics

**How can a raw file of card transactions become fraud indicators that a business team can trust, without exposing personal data?**

A daily file goes through three controlled layers, **Bronze**, **Silver** and **Gold**, built with Amazon S3, Databricks, Unity Catalog and Terraform.

> Portfolio project on a public dataset. The code can be read and reviewed. The repository holds no evidence of a deployed run.

## Architecture

![Platform architecture: a daily card transaction file lands in Amazon S3, flows through Bronze, Silver and Gold pipelines on Databricks, and serves four user groups under Unity Catalog](docs/diagrams/platform-architecture.png)

**[Architecture on one page](ARCHITECTURE.md)**: context, both diagrams, why each choice was made for scalability, robustness, cost and optimisation, possible extensions and known limits.

![One transaction followed from the raw file to the fraud indicators, with who can read what](docs/diagrams/transaction-journey.png)

The same business problem is also built on Azure: [Azure version](https://github.com/DiasLab27/Enterprise-Azure-Databricks-Lakehouse-with-Auto-Loader-and-Medallion-Architecture).

## Dataset Source

The raw dataset is **not included in this repository**.

To keep the repo lightweight and avoid redistributing third-party data, download the source CSV from Kaggle:

- [Credit Card Transactions Fraud Detection Dataset](https://www.kaggle.com/datasets/kartik2112/fraud-detection/data)

Use the Kaggle download as the raw input source.

## What These Pipelines Do

At a high level, both implementations ingest raw transaction files, apply data quality controls, standardize and enrich the data, then publish analytics-ready fraud and performance datasets.

- **Bronze** captures raw credit card transaction records with schema enforcement, audit columns, and quarantine handling for bad primary keys.
- **Silver** applies business-ready transformation logic such as timestamp parsing, PII reduction, deduplication with **SCD Type 1**, fraud labeling, cardholder enrichment, and geographic distance calculation between customer and merchant.
- **Gold** produces curated analytical outputs including:
  - `daily_fraud_summary`
  - `cardholder_360`
  - `merchant_performance`

These Gold datasets are designed for downstream BI, fraud analytics, risk monitoring, and stakeholder reporting.

## AWS vs Azure

The two repositories implement the same lakehouse pattern with cloud-native differences:

- **AWS** uses **S3**, **IAM**, **Terraform**, **Unity Catalog**, and Databricks workflows with batch CSV ingestion.
- **Azure** uses **ADLS Gen2**, **Azure RBAC**, **Azure DevOps**, **Terraform**, **Unity Catalog**, and **Auto Loader** for incremental CSV ingestion.

This shows the ability to design consistent data platforms across clouds while adapting to each provider's identity model, storage primitives, CI/CD tooling, and security patterns.

## Engineering Scope Demonstrated

This repo is intentionally broader than ETL code. It demonstrates:

- **Databricks platform engineering** with **Delta Live Tables**, **Databricks Asset Bundles**, workflow orchestration, and environment-aware configuration
- **Data modeling and pipeline design** using Bronze/Silver/Gold separation, business rules, and analytical serving layers
- **Data quality engineering** with DLT expectations, quarantine patterns, and test coverage
- **Governance and security** with **Unity Catalog**, RBAC, column masking, and data classification for PCI-DSS / GDPR / CCPA-sensitive fields
- **Infrastructure as Code** with reusable **Terraform** modules for cloud resources and workspace provisioning
- **Software engineering discipline** through versioned deployment definitions, tests, documentation, and architecture decisions
- **PII-aware transformation design** by reducing exposure of raw cardholder fields while preserving analytical utility

## Core Databricks Concepts Used

- **Delta Live Tables (DLT)** for declarative pipelines and built-in quality enforcement
- **APPLY CHANGES** for **SCD Type 1** handling in Silver
- **Unity Catalog** for centralized governance and access control
- **Databricks Asset Bundles** for code-first deployment of jobs, clusters, and pipelines
- **Databricks Workflows** for orchestration across Bronze, Silver, and Gold
- **Auto Loader** in the Azure implementation for scalable incremental ingestion

## Stack

**Languages and frameworks**

- Python
- PySpark
- SQL
- PyTest

**Databricks**

- Delta Live Tables
- Delta Lake
- Unity Catalog
- Databricks Workflows
- Databricks Asset Bundles

**Cloud and infrastructure**

- AWS: S3, IAM, Terraform
- Azure: ADLS Gen2, Azure RBAC, Azure DevOps, Terraform

**Engineering practices**

- Scripted validation and deployment (Makefile)
- Infrastructure as Code
- Data quality testing
- Architecture Decision Records
- Governance documentation


