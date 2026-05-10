<div align="center">

# Azure Retail Lakehouse Platform

<p align="center">
  <img src="https://img.shields.io/badge/Azure-Cloud-blue?style=for-the-badge&logo=microsoftazure" />
  <img src="https://img.shields.io/badge/Databricks-Data%20Engineering-red?style=for-the-badge&logo=databricks" />
  <img src="https://img.shields.io/badge/ADF-Orchestration-0078D4?style=for-the-badge&logo=microsoftazure" />
  <img src="https://img.shields.io/badge/Delta%20Lake-Lakehouse-0A84FF?style=for-the-badge&logo=databricks" />
  <img src="https://img.shields.io/badge/PySpark-Processing-orange?style=for-the-badge&logo=apachespark" />
  <img src="https://img.shields.io/badge/Power%20BI-Reporting-F2C811?style=for-the-badge&logo=powerbi" />
  <img src="https://img.shields.io/badge/GitHub%20Actions-CI%2FCD-2088FF?style=for-the-badge&logo=githubactions" />
  <img src="https://img.shields.io/badge/Unity%20Catalog-Governance-6C63FF?style=for-the-badge" />
  <img src="https://img.shields.io/badge/Python-3.x-3776AB?style=for-the-badge&logo=python" />
  <img src="https://img.shields.io/badge/License-MIT-green?style=for-the-badge" />
</p>

Production-style Azure retail lakehouse platform implementing Medallion Architecture, Delta Lake processing, data quality validation, orchestration, monitoring, and BI reporting.

</div>

---

## 🚀 Project Highlights

- End-to-end Azure Lakehouse platform
- Bronze / Silver / Gold Medallion architecture
- Delta Lake incremental processing
- Azure Data Factory orchestration
- Databricks workflow execution
- Data quality validation framework
- Monitoring and alerting integration
- Power BI reporting layer
- GitHub Actions CI/CD foundation
- Unity Catalog governance design

---

## 📚 Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Data Model](#data-model)
- [Data Lake Layers](#data-lake-layers)
- [Repository Structure](#repository-structure)
- [Local Development](#local-development)
- [Cloud Pipeline](#cloud-pipeline)
- [Azure Resources](#azure-resources)
- [Security](#security)
- [Orchestration](#orchestration)
- [Monitoring](#monitoring)
- [Power BI](#power-bi)
- [CI/CD](#cicd)
- [Unity Catalog](#unity-catalog)
- [Key Features](#key-features)
- [Business Metrics](#business-metrics)
- [Future Improvements](#future-improvements)
- [License](#license)

---

<p align="center">
  <img src="docs/images/architecture.png" alt="Azure Retail Lakehouse Architecture" width="100%" />
</p>

---

End-to-end retail data platform built on Azure using Azure Data Factory, Azure Databricks, ADLS Gen2, Delta Lake, Medallion Architecture, Data Quality checks, Monitoring, Power BI, CI/CD, and Unity Catalog concepts.

---

# Project Overview

This project demonstrates a production-style data engineering platform for a retail business scenario.

The platform ingests raw retail data, processes it through Bronze, Silver, and Gold layers, applies data quality checks, orchestrates the pipeline using Azure Data Factory and Databricks Workflows, monitors executions through Log Analytics, and exposes curated Gold data for Power BI reporting.

---

# Architecture

## End-to-End Pipeline Flow

```text
1. Generate synthetic retail data
2. Upload raw CSV files to ADLS Gen2
3. Bronze notebooks ingest raw data into Delta Lake
4. Silver layer applies transformations and data quality checks
5. Gold layer generates KPIs and star schema tables
6. Azure Data Factory orchestrates the workflow
7. Power BI consumes curated Gold tables
```

---

# Architecture

```text
Synthetic Retail Data
        ↓
ADLS Gen2 - Raw Layer
        ↓
Azure Databricks - Bronze Ingestion
        ↓
Delta Lake - Bronze Layer
        ↓
Azure Databricks - Silver Transformation + Data Quality
        ↓
Delta Lake - Silver Layer
        ↓
Azure Databricks - Gold KPI + Star Schema
        ↓
Delta Lake - Gold Layer
        ↓
Power BI
```

---

# Data Model

## Source Tables

- customers
- products
- orders
- order_items
- payments

## Relationships

```text
customers 1 ─── * orders
orders    1 ─── * order_items
products 1 ─── * order_items
orders    1 ─── 1 payments
```

---

# Data Lake Layers

## Raw Layer

Stores source CSV files.

```text
raw/
├── customers.csv
├── products.csv
├── orders.csv
├── order_items.csv
└── payments.csv
```

---

## Bronze Layer

Stores ingested raw data as Delta tables with metadata columns.

### Metadata Columns

- source_table
- ingestion_timestamp
- pipeline_run_id
- run_started_at
- year
- month
- day

---

## Silver Layer

Stores cleaned and standardized Delta tables.

### Includes

- Type casting
- Duplicate removal
- Null checks
- Positive value checks
- Primary key validation
- Delta merge / upsert logic

---

## Gold Layer

Stores business-ready analytics tables.

### KPI Tables

- daily_revenue
- revenue_by_category
- revenue_by_country
- payment_method_summary

### Star Schema Tables

- dim_customers
- dim_products
- fact_orders
- fact_order_items
- fact_payments

### Operational Table

- pipeline_run_log

---

# Repository Structure

```text
azure-retail-lakehouse-platform/
│
├── adf/
│   ├── datasets/
│   ├── linked_services/
│   └── pipelines/
│
├── data/
│   ├── raw/
│   ├── sample/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── docs/
│   ├── architecture.md
│   ├── data_model.md
│   ├── azure_setup.md
│   ├── databricks_setup.md
│   └── adf_pipeline_design.md
│
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   ├── 03_gold_aggregations.py
│   ├── 04_gold_star_schema.py
│   ├── 01_bronze_ingestion_cloud.py
│   ├── 02_silver_transformation_cloud.py
│   └── 03_gold_cloud.py
│
├── src/
│   ├── config.py
│   ├── data_generator.py
│   ├── quality_checks.py
│   ├── spark_quality_checks.py
│   ├── delta_utils.py
│   ├── logger.py
│   └── utils.py
│
├── tests/
│   └── test_data_quality.py
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── .env.example
├── .gitignore
├── requirements.txt
├── LICENSE
└── README.md
```

---

# Local Development

## 1. Create Virtual Environment

```bash
python -m venv .venv
source .venv/bin/activate
```

## 2. Install Dependencies

```bash
pip install -r requirements.txt
```

## 3. Generate Synthetic Data

```bash
python src/data_generator.py
```

## 4. Run Tests

```bash
pytest tests/
```

## 5. Run Local Pipeline

```bash
python notebooks/01_bronze_ingestion.py
python notebooks/02_silver_transformation.py
python notebooks/03_gold_aggregations.py
python notebooks/04_gold_star_schema.py
```

---

# Cloud Pipeline

The cloud version runs on Azure Databricks and writes Delta tables to ADLS Gen2.

## Cloud Notebooks

- 01_bronze_ingestion_cloud.py
- 02_silver_transformation_cloud.py
- 03_gold_cloud.py

## Execution Flow

```text
Bronze Ingestion
    ↓
Silver Transformation + Data Quality
    ↓
Gold KPI + Star Schema
```

---

# Azure Resources

| Resource Type           | Resource Name                |
| ----------------------- | ---------------------------- |
| Resource Group          | rg-retail-data-platform-dev  |
| Storage Account         | stretaildataplatformdev      |
| ADLS Container          | retail                       |
| Databricks Workspace    | dbw-retail-data-platform-dev |
| Databricks Cluster      | dbc-retail-dev               |
| Azure Key Vault         | kv-retail-data-platform-dev  |
| Azure Data Factory      | adf-retail-data-platform-dev |
| Log Analytics Workspace | law-retail-data-platform-dev |

---

# Security

Secrets are stored in Azure Key Vault and accessed by Databricks through a Key Vault-backed Secret Scope.

## Secret Scope

```text
kv-retail-scope
```

## Secrets

- azure-client-id
- azure-client-secret
- azure-tenant-id

The project avoids hardcoding credentials in code.

---

# Orchestration

## Services Used

- Databricks Workflows
- Azure Data Factory

## Databricks Job

```text
job-retail-data-platform-dev
```

## ADF Pipeline

```text
pl_retail_data_platform_cloud
```

## ADF Schedule Trigger

```text
trg_retail_daily
```

## Schedule

Daily at 06:00 Europe/Stockholm

## Pipeline Parameter

```text
processing_date
```

---

# Data Quality Rules

The Silver layer enforces multiple validation rules before data is promoted to Gold.

## Validation Checks

- No null customer IDs
- No duplicate order IDs
- Positive quantity validation
- Positive payment amount validation
- Referential integrity validation
- Schema consistency checks
- Delta merge validation

---

# Monitoring

Monitoring is implemented using:

- ADF Monitor
- Azure Log Analytics
- Failure alerts
- Databricks job notifications
- Pipeline run metadata

## Sample KQL Query

```sql
ADFPipelineRun
| where TimeGenerated > ago(24h)
| project TimeGenerated, PipelineName, Status, RunId, Start, End
| order by TimeGenerated desc
```

## Failure Alert

```text
adf-pipeline-failure-alert
```

---

# Power BI

Power BI connects to the Gold layer in ADLS Gen2.

## Gold Path

```text
https://stretaildataplatformdev.dfs.core.windows.net/retail/gold
```

## Main Reporting Tables

- daily_revenue
- revenue_by_category
- revenue_by_country

## Suggested Visuals

- Daily revenue line chart
- Revenue by category bar chart
- Revenue by country chart
- Total revenue KPI card
- Date slicer

---

# CI/CD

GitHub Actions is used for basic CI validation.

## Workflow

```text
.github/workflows/ci.yml
```

## Current CI Steps

- Checkout repository
- Set up Python
- Install dependencies
- Run basic linting
- Generate sample data

---

# Unity Catalog

Unity Catalog is planned/documented for centralized governance.

## Target Structure

```text
retail.bronze
retail.silver
retail.gold
```

## Example Table Registration

```sql
CREATE TABLE retail.gold.daily_revenue
USING DELTA
LOCATION 'abfss://retail@stretaildataplatformdev.dfs.core.windows.net/gold/daily_revenue';
```

---

# Key Features

- End-to-end Azure data platform
- Local and cloud execution modes
- Medallion architecture
- Delta Lake tables
- Incremental processing design
- Partitioned Bronze and Gold layers
- Silver Delta merge / upsert
- Data quality checks
- Pipeline run metadata
- Azure Key Vault integration
- ADF orchestration
- Scheduled execution
- Monitoring and alerting
- Power BI reporting
- CI/CD foundation
- Unity Catalog governance design

---

# Business Metrics

The Gold layer supports:

- Daily revenue
- Revenue by product category
- Revenue by country
- Payment method analysis
- Order-level reporting
- Customer/product dimensional analysis

---

# Skills Demonstrated

- Azure Data Engineering
- Medallion Architecture
- Delta Lake Engineering
- PySpark Transformations
- Data Quality Engineering
- ETL / ELT Pipeline Design
- Data Modeling
- Orchestration & Scheduling
- Monitoring & Observability
- Power BI Reporting
- CI/CD Automation
- Cloud Data Platform Design

---

# Future Improvements

- Terraform infrastructure deployment
- Streaming ingestion with Azure Event Hub
- Delta Live Tables integration
- Full Unity Catalog implementation
- Azure Monitor dashboards
- Data lineage tracking
- Automated deployment pipelines
- Cost optimization dashboards
- Data retention policies
- Row-level security implementation
- Synapse Serverless

---

# Project Status

## Completed

- Local data pipeline
- Cloud data pipeline
- ADLS integration
- Databricks execution
- Delta Lake layers
- Data quality checks
- ADF orchestration
- Scheduled trigger
- Monitoring and alerting
- Power BI integration
- GitHub Actions CI
- Unity Catalog documentation

---

# License

This project is licensed under the MIT License.
