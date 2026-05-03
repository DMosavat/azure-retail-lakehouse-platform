# Azure Retail Data Platform - Architecture

## Overview

This project implements a production-oriented retail data platform using Azure services, Databricks, PySpark, Delta Lake, and layered data lake design.

## High-Level Architecture

```text
Synthetic Retail Data
        ↓
Raw CSV Files
        ↓
Azure Data Factory
        ↓
Azure Data Lake Storage Gen2 - Raw Layer
        ↓
Azure Databricks
        ↓
Bronze Delta Tables
        ↓
Silver Delta Tables
        ↓
Gold Aggregation Tables
        ↓
Power BI / Synapse-ready Analytics Layer
```

## Data Lake Layers

### Raw Layer

The raw layer stores source data in its original format.

### Bronze Layer

The bronze layer stores ingested data as Delta tables with minimal transformation.

### Silver Layer

The silver layer contains cleaned, validated, and enriched datasets.

### Gold Layer

The gold layer contains business-level aggregated datasets for analytics and reporting.

## Core Azure Services

- Azure Data Lake Storage Gen2
- Azure Data Factory
- Azure Databricks
- Azure Key Vault
- Azure Monitor
- Optional: Azure Synapse Analytics
